// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that is deleted, or replaced by a rename, while a program holds it
// open, against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR), with write-behind and without.
// Results are read back through a second client.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openChanged opens name and changes it: a new file, or one HopsFS has. The caller closes it in any
// case, before the unmount, which waits for it.
func (e *wbEnv) openChanged(name string, onHopsFS bool) *os.File {
	if onHopsFS {
		e.writeLocal(name, "old")
		e.landed()
	}
	f, err := os.OpenFile(e.local(name), os.O_RDWR|os.O_CREATE, 0644)
	require.NoError(e.t, err)
	_, err = f.WriteString("OLD BYTES")
	require.NoError(e.t, err)
	return f
}

// onHopsFS is what the second client reads in the test's directory.
func (e *wbEnv) onHopsFS() map[string]string {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	out := map[string]string{}
	for _, fi := range infos {
		out[fi.Name()] = e.readRemote(fi.Name())
	}
	return out
}

func newAndLanded(t *testing.T, fn func(t *testing.T, e *wbEnv, onHopsFS bool)) {
	for _, onHopsFS := range []bool{false, true} {
		t.Run(fmt.Sprintf("onHopsFS=%v", onHopsFS), func(t *testing.T) {
			withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) { fn(t, e, onHopsFS) })
		})
	}
}

func TestAFileDeletedWhileOpenStaysDeleted(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *wbEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		// The program goes on with its file, as with a temporary file it deleted after the open.
		_, err := f.WriteString(" AND MORE")
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		_, err = f.Seek(0, io.SeekStart)
		require.NoError(t, err)
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, "OLD BYTES AND MORE", string(b))
		require.NoError(t, f.Close())
		e.landed()
		assert.Empty(t, e.onHopsFS())
		_, err = os.Stat(e.local("f"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
}

func TestAFileMadeAgainWhileTheOldOneIsOpenKeepsItsBytes(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *wbEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		e.writeLocal("f", "new")
		e.landed()
		require.NoError(t, f.Chmod(0600)) // of the deleted file, not of the new one
		require.NoError(t, f.Close())
		e.landed()
		assert.Equal(t, map[string]string{"f": "new"}, e.onHopsFS())
		fi, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0644), fi.Mode().Perm())
		e.savesTenTimes("f")
	})
}

func (e *wbEnv) savesTenTimes(name string) {
	for i := 0; i < 10; i++ {
		require.NoError(e.t, os.WriteFile(e.local(name), []byte(fmt.Sprintf("save %d", i)), 0644), "save %d", i)
	}
	e.landed()
	assert.Equal(e.t, map[string]string{name: "save 9"}, e.onHopsFS())
}

func TestAnAtomicSaveOverAnOpenFileKeepsItsBytes(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *wbEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		e.writeLocal("f.tmp", "new")
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
		require.NoError(t, f.Close())
		e.landed()
		assert.Equal(t, map[string]string{"f": "new"}, e.onHopsFS())
		e.savesTenTimes("f")
	})
}

func TestAnAtomicSaveOverAFileOpenForReading(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeLocal("f", "old")
		e.landed()
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		e.writeLocal("f.tmp", "new")
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, "old", string(b), "the reader keeps the file it opened")
		require.NoError(t, f.Close())
		assert.Equal(t, "new", e.readRemote("f"))
		e.savesTenTimes("f")
	})
}

func (e *wbEnv) fileID(name string) uint64 {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	return fi.(*hdfs.FileInfo).FileId()
}

// A keeps the deleted file open while B still writes the new one: A's close leaves B's file alone.
// HopsFS would complete B's file by its path, and B's close would have to make it once more.
func TestACloseOfADeletedFileLeavesTheNewOneOpen(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		a := e.openChanged("f", false)
		defer a.Close()
		require.NoError(t, os.Remove(e.local("f")))
		b := e.openChanged("f", false)
		defer b.Close()
		var made uint64
		if e.fs.WB == nil { // with write-behind HopsFS has the file at its first upload
			made = e.fileID("f")
		}
		require.NoError(t, a.Close())
		require.NoError(t, b.Close())
		e.landed()
		assert.Equal(t, map[string]string{"f": "OLD BYTES"}, e.onHopsFS())
		if e.fs.WB == nil {
			assert.Equal(t, made, e.fileID("f"), "the file B made, not made once more")
		}
	})
}

// HopsFS refuses the delete: the file is as before, and its close uploads it.
func TestARefusedDeleteOfAnOpenFileLosesNothing(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("ro"), 0755))
		f := e.openChanged("ro/f", true)
		defer f.Close()
		require.NoError(t, e.ext.Chmod(e.remote("ro"), 0555))
		t.Cleanup(func() { e.ext.Chmod(e.remote("ro"), 0755) })
		require.Error(t, os.Remove(e.local("ro/f")))
		require.NoError(t, e.ext.Chmod(e.remote("ro"), 0755))
		require.NoError(t, f.Close())
		e.landed()
		assert.Equal(t, "OLD BYTES", e.readRemote("ro/f"))
	})
}

func TestADeleteDuringTheUploadWaitsForItAndWins(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		reached, release := e.hold("before-publish", "f")
		e.writeLocal("f", "old")
		release = sync.OnceFunc(release)
		defer release() // a held upload blocks the unmount of a failed test
		waitFor(t, reached)
		removed := make(chan error, 1)
		go func() { removed <- os.Remove(e.local("f")) }()
		select {
		case err := <-removed:
			t.Fatalf("the delete ended during the upload: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		release()
		require.NoError(t, <-removed)
		assert.Empty(t, e.drain())
		assert.Empty(t, e.onHopsFS())
	})
}

func TestADeleteOfAQueuedChangeUploadsNothing(t *testing.T) {
	workers := WriteBehindWorkers
	WriteBehindWorkers = 1
	t.Cleanup(func() { WriteBehindWorkers = workers })
	withWriteBehind(t, func(e *wbEnv) {
		e.writeLocal("f", "old")
		e.landed()
		reached, release := e.hold("before-publish", "busy")
		e.writeLocal("busy", "b")
		release = sync.OnceFunc(release)
		defer release() // a held upload blocks the unmount of a failed test
		waitFor(t, reached)
		e.writeLocal("f", "changed") // queued behind busy
		require.NoError(t, os.Remove(e.local("f")))
		_, err := e.ext.Stat(e.remote("f"))
		assert.True(t, errors.Is(err, os.ErrNotExist), "gone from HopsFS at once: %v", err)
		release()
		assert.Empty(t, e.drain())
		assert.Equal(t, map[string]string{"busy": "b"}, e.onHopsFS())
	})
}
