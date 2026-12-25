// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests on a kernel mount against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR):
// where an append lands after another client changed the file.

import (
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eachKindOfFile runs fn with a file of 4 KB, which HopsFS keeps in its database, and one in blocks,
// each with the mount's local copies and without.
func eachKindOfFile(t *testing.T, fn func(t *testing.T, e *wbEnv, size int)) {
	for _, size := range []int{4096, inBlocks} {
		run := func(t *testing.T, e *wbEnv) { fn(t, e, size) }
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) { withoutStagingCopies(t, false, run) })
		t.Run(fmt.Sprintf("staging copies size=%d", size), func(t *testing.T) { withStagingCopies(t, false, run) })
	}
}

// Another client makes the file longer after the kernel asked for its size, and a program appends to
// it as `echo row >> f` does: with no fstat between its open and its write.
func TestAnAppendGoesBehindWhatAnotherClientWrote(t *testing.T) {
	for _, change := range []string{"appended", "saved"} {
		t.Run(change, func(t *testing.T) {
			eachKindOfFile(t, func(t *testing.T, e *wbEnv, size int) {
				want := strings.Repeat("o", size)
				e.writeRemote("log", want)
				for i := 0; i < 2; i++ {
					fi, err := os.Stat(e.local("log"))
					require.NoError(t, err)
					require.EqualValues(t, len(want), fi.Size())

					theirs := fmt.Sprintf("their row %d\n", i)
					want += theirs
					if change == "appended" {
						e.appendExternal("log", theirs)
					} else {
						e.writeRemote("log.new", want)
						require.NoError(t, e.ext.Rename(e.remote("log.new"), e.remote("log")))
					}

					fd, err := syscall.Open(e.local("log"), syscall.O_WRONLY|syscall.O_APPEND, 0)
					require.NoError(t, err)
					for _, row := range []string{"our row\n", "and one more\n"} {
						n, err := syscall.Write(fd, []byte(row))
						require.NoError(t, err)
						require.Equal(t, len(row), n)
						want += row
					}
					require.NoError(t, syscall.Close(fd))
					e.landed()
					same(t, want, e.readRemote("log"), fmt.Sprintf("the log after round %d", i))
					assert.Empty(t, e.conflictFiles("log"))
				}
			})
		})
	}
}

// The program reads its own append back through the same handle, behind the other client's bytes.
func TestAnAppendIsReadBackWhereItIs(t *testing.T) {
	eachKindOfFile(t, func(t *testing.T, e *wbEnv, size int) {
		theirs, ours := strings.Repeat("o", size)+"their row\n", strings.Repeat("n", 70000)
		e.writeRemote("f", theirs[:size])
		_, err := os.Stat(e.local("f"))
		require.NoError(t, err)
		e.appendExternal("f", theirs[size:])
		fd, err := syscall.Open(e.local("f"), syscall.O_RDWR|syscall.O_APPEND, 0)
		require.NoError(t, err)
		defer syscall.Close(fd)
		_, err = syscall.Write(fd, []byte(ours))
		require.NoError(t, err)
		b, n := make([]byte, 400000), 0
		for {
			m, err := syscall.Pread(fd, b[n:], int64(n))
			require.NoError(t, err)
			if m == 0 {
				break
			}
			n += m
		}
		same(t, theirs+ours, string(b[:n]), "the program reads")
	})
}

// A program that took O_APPEND off its handle writes where it seeks to.
func TestAWriteWithoutTheAppendFlagGoesWhereItSeeks(t *testing.T) {
	withStagingCopies(t, false, func(t *testing.T, e *wbEnv) {
		e.writeRemote("f", "0123456789")
		fd, err := syscall.Open(e.local("f"), syscall.O_RDWR|syscall.O_APPEND, 0)
		require.NoError(t, err)
		_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_SETFL, 0)
		require.Zero(t, errno)
		_, err = syscall.Seek(fd, 0, io.SeekStart)
		require.NoError(t, err)
		_, err = syscall.Write(fd, []byte("HEAD"))
		require.NoError(t, err)
		require.NoError(t, syscall.Close(fd))
		e.landed()
		assert.Equal(t, "HEAD456789", e.readRemote("f"))
	})
}
