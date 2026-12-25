// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a change of mode or time through an open file on a kernel mount against a real
// HopsFS (NAMENODE_ADDRESS).

import (
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func futimens(f *os.File, t time.Time) error {
	return syscall.Futimes(int(f.Fd()), []syscall.Timeval{{Sec: t.Unix()}, {Sec: t.Unix()}})
}

// Another client saves over a file that a program has open. HopsFS changes a mode and a time by the
// file's name, so the program's fchmod and futimens are refused, and the other client's file keeps both.
// A change by name is for the file that has the name now.
func TestAnFchmodLeavesAnotherClientsFileAlone(t *testing.T) {
	eachKindOfFile(t, func(t *testing.T, e *openEnv, size int) {
		e.writeRemote("f", strings.Repeat("o", size))
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		_, err = f.Read(make([]byte, 10))
		require.NoError(t, err)
		e.writeRemote("g", strings.Repeat("s", size))
		require.NoError(t, e.ext.Chmod(e.remote("g"), 0640))
		require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
		theirs, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)

		then := time.Unix(1_600_000_000, 0)
		assert.ErrorIs(t, futimens(f, then), syscall.ESTALE)
		assert.ErrorIs(t, f.Chmod(0600), syscall.ESTALE)
		now, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0640), now.Mode().Perm(), "after the fchmod")
		assert.Equal(t, theirs.ModTime(), now.ModTime(), "after the futimens")

		require.NoError(t, os.Chmod(e.local("f"), 0600))
		require.NoError(t, os.Chtimes(e.local("f"), then, then))
		now, err = e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0600), now.Mode().Perm(), "after the chmod")
		assert.Equal(t, then.Unix(), now.ModTime().Unix(), "after the utimes")
	})
}

// A save of the program itself gives the file a new id on HopsFS, and the file is still its own.
func TestAnFchmodOfTheProgramsOwnFileLands(t *testing.T) {
	eachKindOfFile(t, func(t *testing.T, e *openEnv, size int) {
		e.writeRemote("f", strings.Repeat("o", size))
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		for i, mode := range []os.FileMode{0600, 0640, 0604} {
			if i > 0 {
				_, err = f.WriteString("new")
				require.NoError(t, err)
				second, err := syscall.Dup(int(f.Fd())) // its close uploads, and f stays open
				require.NoError(t, err)
				require.NoError(t, syscall.Close(second))
			}
			then := time.Unix(1_600_000_000+int64(i), 0)
			require.NoError(t, f.Chmod(mode))
			require.NoError(t, futimens(f, then))
			now, err := e.ext.Stat(e.remote("f"))
			require.NoError(t, err)
			assert.Equal(t, mode, now.Mode().Perm(), "change %d", i)
			assert.Equal(t, then.Unix(), now.ModTime().Unix(), "change %d", i)
		}
	})
}

// A program has the file open twice. While the upload of the one descriptor's close runs, the name has a
// new id already, and the change through the other one is still for the program's own file.
func TestAnFchmodDuringTheFilesOwnUploadLands(t *testing.T) {
	withoutStagingCopies(t, true, func(t *testing.T, e *openEnv) {
		content := strings.Repeat("o", 24<<20)
		e.writeRemote("f", content)
		before := e.fileID("f")
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		second, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = second.WriteAt([]byte("new"), 0)
		require.NoError(t, err)
		closed := make(chan error, 1)
		go func() { closed <- second.Close() }()
		require.Eventually(t, func() bool {
			fi, err := e.ext.Stat(e.remote("f"))
			return err == nil && fi.(*hdfs.FileInfo).FileId() != before
		}, 20*time.Second, 5*time.Millisecond)
		assert.NoError(t, f.Chmod(0600))
		require.NoError(t, <-closed)
		fi, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0600), fi.Mode().Perm())
		assert.True(t, "new"+content[3:] == e.readRemote("f"))
	})
}
