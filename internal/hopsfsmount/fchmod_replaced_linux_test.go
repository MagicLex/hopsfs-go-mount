// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a change of mode or time through an open file on a kernel mount against a real
// HopsFS (NAMENODE_ADDRESS).

import (
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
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

// A program has the file open twice, and one descriptor's close saves it. At the end of that save the name
// has a new id, and the mount does not know it yet. A change of mode through the other descriptor is for
// the program's own file then too.
func TestAnFchmodDuringTheFilesOwnUploadLands(t *testing.T) {
	for _, call := range []string{"close", "rename"} {
		t.Run("before the end of the "+call, func(t *testing.T) {
			withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
				old := strings.Repeat("o", size)
				e.writeRemote("f", old)
				f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
				require.NoError(t, err)
				defer f.Close()
				second, whole := begin(t, e.local("f"), old)
				changed := make(chan error, 1)
				var calls atomic.Int32
				change := func(at string) error {
					if at == call && calls.Add(1) == 1 {
						go func() { changed <- f.Chmod(0600) }()
						time.Sleep(time.Second)
					}
					return nil
				}
				saves.cut.Store(&change)
				require.NoError(t, second.Close())
				assert.NoError(t, <-changed)
				fi, err := e.ext.Stat(e.remote("f"))
				require.NoError(t, err)
				assert.Equal(t, os.FileMode(0600), fi.Mode().Perm())
				assertBytes(t, whole, e.readRemote("f"), "after the save")
			})
		})
	}
}

// A change of mode has asked whose file the name is, and a save of the file begins before HopsFS gets the
// change. The saved file has the new mode, whichever is first.
func TestAnFchmodAtTheStartOfASaveStays(t *testing.T) {
	for _, first := range []string{"chmod", "hidden file"} {
		t.Run(first+" first", func(t *testing.T) {
			withNodes(t, true, func(e *nodeEnv, size int) {
				hooks := e.uploadHooks()
				e.put("key", strings.Repeat("o", size))
				file := e.lookup("key")
				h, err := e.open(file, fuse.OpenReadWrite)
				require.NoError(e.t, err)
				require.NoError(e.t, e.write(h, "NEW"))
				saved, changed := make(chan error, 1), make(chan error, 1)
				save := func() { // returns once the hidden file is there, or waits for the change
					creates := hooks.creates.Load()
					go func() { saved <- h.Flush(ctx, &fuse.FlushRequest{}) }()
					for end := time.Now().Add(2 * time.Second); hooks.creates.Load() == creates && time.Now().Before(end); {
						time.Sleep(5 * time.Millisecond)
					}
				}
				change := func() {
					changed <- file.Setattr(ctx, &fuse.SetattrRequest{Valid: fuse.SetattrMode, Mode: 0600}, &fuse.SetattrResponse{})
				}
				if first == "chmod" {
					hooks.beforeChmod.Store(&save)
					change()
				} else {
					file.lockFile() // the change waits here, behind its question
					asked := e.acc.stats.Load()
					go change()
					require.Eventually(e.t, func() bool { return e.acc.stats.Load() > asked }, 10*time.Second, time.Millisecond)
					file.lockData() // the question has its answer
					file.unlockData()
					end := func() { // the change reaches the name's old file while the save runs
						file.unlockFile()
						assert.Eventually(e.t, func() bool {
							fi, err := e.ext.Stat(path.Join(e.dir, "key"))
							return err == nil && fi.Mode().Perm() == 0600
						}, 10*time.Second, 5*time.Millisecond)
					}
					hooks.beforeComplete.Store(&end)
					save()
				}
				require.NoError(e.t, <-changed)
				require.NoError(e.t, <-saved)
				fi, err := e.ext.Stat(path.Join(e.dir, "key"))
				require.NoError(e.t, err)
				assert.Equal(e.t, os.FileMode(0600), fi.Mode().Perm())
				same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("key"), "key on HopsFS")
				require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
			})
		})
	}
}
