// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of writes the user may not make, against a real HopsFS (NAMENODE_ADDRESS,
// HOPSFS_TEST_DIR), with write-behind and without. Results are read back through a second client.

import (
	"os"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openAndWrite(p string, flags int, content string) error {
	f, err := os.OpenFile(p, flags, 0644)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(content); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func TestAWriteWithoutPermissionIsRefusedAtTheOpen(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		refused := func(what string, err error) { assert.ErrorIs(t, err, syscall.EACCES, what) }
		ways := func(name string) {
			refused("overwrite "+name, openAndWrite(e.local(name), os.O_WRONLY|os.O_TRUNC, "new"))
			refused("append to "+name, openAndWrite(e.local(name), os.O_WRONLY|os.O_APPEND, "new"))
			refused("read and write "+name, openAndWrite(e.local(name), os.O_RDWR, "new"))
			refused("truncate "+name, os.Truncate(e.local(name), 0))
		}
		e.writeLocal("own.txt", "original")
		e.landed()
		require.NoError(t, os.Chmod(e.local("own.txt"), 0444)) // the pass of the write before ends here
		ways("own.txt")

		require.NoError(t, os.Mkdir(e.local("folder"), 0755))
		e.writeLocal("folder/in.txt", "original")
		e.landed()
		require.NoError(t, os.Chmod(e.local("folder"), 0555))
		ways("folder/in.txt")
		assert.ErrorIs(t, openAndWrite(e.local("folder/new.txt"), os.O_WRONLY|os.O_CREATE, "new"), os.ErrPermission)

		e.landed()
		assert.Equal(t, "original", e.readRemote("own.txt"))
		assert.Equal(t, "original", e.readRemote("folder/in.txt"))
		infos, err := e.ext.ReadDir(e.remote("folder"))
		require.NoError(t, err)
		assert.Len(t, infos, 1)

		require.NoError(t, os.Chmod(e.local("folder"), 0755))
		require.NoError(t, os.Chmod(e.local("own.txt"), 0644))
		for _, name := range []string{"own.txt", "folder/in.txt", "folder/new.txt"} {
			e.writeLocal(name, "allowed again")
			e.landed()
			assert.Equal(t, "allowed again", e.readRemote(name))
		}
	})
}

// A mode counts at the open: the handle that made a file, or had it before a chmod, goes on writing.
func TestAHandleWritesOnAfterItsFileBecameReadOnly(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		f, err := os.OpenFile(e.local("made.txt"), os.O_CREATE|os.O_WRONLY, 0444)
		require.NoError(t, err)
		_, err = f.WriteString("made")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		e.writeLocal("held.txt", "one")
		e.landed()
		f, err = os.OpenFile(e.local("held.txt"), os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		require.NoError(t, os.Chmod(e.local("held.txt"), 0444))
		_, err = f.WriteString(" two")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		e.landed()
		assert.Equal(t, "made", e.readRemote("made.txt"))
		assert.Equal(t, "one two", e.readRemote("held.txt"))
	})
}

func TestAReadOnlyFileThatHasNotLandedIsNotOpenedForWriting(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		reached, release := e.hold("temp-complete", "k.txt")
		f, err := os.OpenFile(e.local("k.txt"), os.O_CREATE|os.O_WRONLY, 0444)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		within(t, reached, "the upload")
		again, err := os.OpenFile(e.local("k.txt"), os.O_WRONLY, 0)
		release()
		assert.ErrorIs(t, err, syscall.EACCES)
		if err == nil {
			again.Close()
		}
		e.landed()
	})
}

func TestNewFilesInAFolderShareOneAccessCheck(t *testing.T) {
	setForTest(t, &CacheAttrsTimeDuration, 10*time.Minute) // the 50 files take one answer's time on a loaded box too
	withWriteBehind(t, func(e *wbEnv) {
		require.NoError(t, e.ext.Mkdir(e.remote("theirs"), 0755))
		_, err := os.Stat(e.local("theirs"))
		require.NoError(t, err)
		c := counted(e)
		for i := 0; i < 50; i++ {
			e.writeLocal("theirs/"+strconv.Itoa(i), "x")
		}
		assert.Equal(t, 1, c.checks(), "access checks for 50 new files")
		require.NoError(t, os.Mkdir(e.local("ours"), 0755))
		before := c.checks()
		e.writeLocal("ours/a", "x")
		assert.Equal(t, before, c.checks(), "a check in a folder this mount just made")
		e.landed()
	})
}

// onceOnAccess runs fn at the first check of p, before HopsFS is asked or once it has answered.
func onceOnAccess(c *countingAccessor, p string, answered bool, fn func()) *atomic.Bool {
	ran := &atomic.Bool{}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onAccess = func(path string, after bool) {
		if path == p && after == answered && ran.CompareAndSwap(false, true) {
			fn()
		}
	}
	return ran
}

// A chmod while HopsFS answers the check of an open: the answer from before it is not kept.
func TestAChmodEndsAnAccessCheckThatRuns(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		require.NoError(t, e.ext.Mkdir(e.remote("folder"), 0755))
		e.writeExternal("folder/f.txt", "x")
		_, err := os.Stat(e.local("folder/f.txt"))
		require.NoError(t, err)
		chmod := make(chan error, 1)
		ran := onceOnAccess(counted(e), e.remote("folder"), true, func() {
			go func() { chmod <- os.Chmod(e.local("folder"), 0555) }()
			time.Sleep(time.Second) // HopsFS has the new mode, and the chmod still waits to end the pass
		})
		addConnector(e, nil)
		require.NoError(t, openAndWrite(e.local("folder/f.txt"), os.O_WRONLY, "y"))
		require.NoError(t, <-chmod)
		require.True(t, ran.Load())
		assert.ErrorIs(t, openAndWrite(e.local("folder/new.txt"), os.O_WRONLY|os.O_CREATE, "x"), syscall.EACCES)
		require.NoError(t, e.ext.Chmod(e.remote("folder"), 0755))
	})
}

func TestAnOpenThatCreatesOutlivesADeleteDuringItsCheck(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("f.txt", "old")
		_, err := os.Stat(e.local("f.txt"))
		require.NoError(t, err)
		ran := onceOnAccess(counted(e), e.remote("f.txt"), false, func() { assert.NoError(t, os.Remove(e.local("f.txt"))) })
		addConnector(e, nil)
		require.NoError(t, openAndWrite(e.local("f.txt"), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, "new"))
		require.True(t, ran.Load())
		e.landed()
		assert.Equal(t, "new", e.readRemote("f.txt"))
	})
}

// A file with a change that has not landed, whose copy on HopsFS another client deletes, still opens.
func TestAStagedFileOpensAfterAnotherClientDeletedIt(t *testing.T) {
	ttl := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = time.Second
	defer func() { CacheAttrsTimeDuration = ttl }()
	withWriteBehind(t, func(e *wbEnv) {
		e.writeLocal("f.txt", "one")
		e.landed()
		held, err := os.OpenFile(e.local("f.txt"), os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		defer held.Close()
		_, err = held.WriteString(" two")
		require.NoError(t, err)
		require.NoError(t, e.ext.Remove(e.remote("f.txt")))
		time.Sleep(2 * time.Second) // past the pass of the open above
		assert.NoError(t, openAndWrite(e.local("f.txt"), os.O_WRONLY|os.O_APPEND, " three"))
	})
}
