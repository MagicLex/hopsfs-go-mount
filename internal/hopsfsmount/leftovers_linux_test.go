// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Integration tests of the hidden upload files that a dead mount leaves, against a real HopsFS
// (NAMENODE_ADDRESS, HOPSFS_TEST_DIR). A second client plays the other mounts.

const (
	ownTag   = "0b6c2f1e-1111-4222-8333-944455556666"
	otherTag = "a1b2c3d4e5f6"
	someHash = "0123456789abcdef01234567"
)

func withOwnTag(t *testing.T, fn func(e *wbEnv)) {
	setForTest(t, &WriteBehindTempTag, ownTag)
	withWriteBehind(t, fn)
}

func (e *wbEnv) gone(name string) bool {
	_, err := e.ext.Stat(e.remote(name))
	return errors.Is(err, os.ErrNotExist)
}

// closedFor sets the file's time on HopsFS, as if its writer had closed it that long ago.
func (e *wbEnv) closedFor(name string, d time.Duration) {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	old := fi.ModTime().Add(-d)
	require.NoError(e.t, e.ext.Chtimes(e.remote(name), old, old))
}

func (e *wbEnv) refusesDelete(dir string) {
	e.t.Helper()
	assert.ErrorIs(e.t, os.Remove(e.local(dir)), syscall.ENOTEMPTY, dir)
}

// swapConnector puts wrap(connector) in place of the mount's connector.
func (e *wbEnv) swapConnector(wrap func(HdfsAccessor) HdfsAccessor) {
	e.fs.hdfsAccessorsLock.Lock()
	defer e.fs.hdfsAccessorsLock.Unlock()
	require.Len(e.t, e.fs.HdfsAccessors, 1)
	e.fs.HdfsAccessors[0] = wrap(e.fs.HdfsAccessors[0])
}

func TestAFolderGoesWithTheLeftoversOfItsOwnMount(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		e.writeExternal("d/.hopsfs-"+someHash+"-"+ownTag, "a whole save")
		// HopsFS holds a dead mount's file open for an hour.
		w, err := e.ext.Create(e.remote("d/.old form.txt.hopsfs-" + ownTag))
		require.NoError(t, err)
		defer w.Close()
		assert.NoError(t, os.Remove(e.local("d")))
		assert.True(t, e.gone("d"))
	})
}

func TestAFolderWithAnUploadOfThisMountStays(t *testing.T) {
	setForTest(t, &WriteBehindWait, time.Second)
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		reached, release := e.hold("temp-complete", "d/f.txt")
		e.writeLocal("d/f.txt", "kept")
		waitFor(t, reached)
		assert.Error(t, os.Remove(e.local("d")))
		release()
		assert.Empty(t, e.drain())
		assert.Equal(t, "kept", e.readRemote("d/f.txt"))

		// A failed upload keeps its bytes here, so the own files below its folder stay too.
		hook := func(stage, p string) {
			if stage == "before-publish" && p == e.remote("d2/f.txt") {
				e.ext.Remove(path.Join(path.Dir(p), wbTempName(path.Base(p))))
			}
		}
		wbStageHook.Store(&hook)
		require.NoError(t, os.Mkdir(e.local("d2"), 0755))
		e.writeLocal("d2/f.txt", "failed")
		require.Len(t, e.drain(), 1)
		leftover := "d2/.hopsfs-" + someHash + "-" + ownTag
		e.writeExternal(leftover, "x")
		e.refusesDelete("d2")
		assert.False(t, e.gone(leftover))
	})
}

func TestLeftoversOfAnotherMountGoOnceClosedAndOld(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		leftover := "d/.hopsfs-" + someHash + "-" + otherTag
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		w, err := e.ext.Create(e.remote(leftover))
		require.NoError(t, err)
		e.closedFor(leftover, 2*wbLeftoverAge)
		e.refusesDelete("d") // open, whatever its time
		require.NoError(t, w.Close())
		e.refusesDelete("d") // closed, and fresh
		e.closedFor(leftover, wbLeftoverAge-2*time.Minute)
		e.refusesDelete("d")
		infos, err := e.ext.ReadDir(e.remote("d"))
		require.NoError(t, err)
		assert.Len(t, infos, 1, "the file that gives HopsFS' time is gone")
		e.closedFor(leftover, 5*time.Minute)
		assert.NoError(t, os.Remove(e.local("d")))
		assert.True(t, e.gone("d"))
	})
}

type clockAhead struct{ Clock }

func (c clockAhead) Now() time.Time { return c.Clock.Now().Add(20 * time.Minute) }

func TestTheAgeOfALeftoverIsByTheClockOfHopsFS(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		e.writeExternal("d/.hopsfs-"+someHash+"-"+otherTag, "just closed")
		wb := &WriteBehind{fs: &FileSystem{HdfsAccessors: e.fs.HdfsAccessors, Clock: clockAhead{WallClock{}}, RetryPolicy: e.fs.RetryPolicy}, ownTag: ownTag}
		assert.False(t, wb.removeLeftovers(e.remote("d")))
		assert.False(t, e.gone("d/.hopsfs-"+someHash+"-"+otherTag))
	})
}

func TestAUsersOwnFileIsNoLeftover(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		for i, name := range []string{".hopsfs-notes", ".env.hopsfs-backup", ".hopsfs-" + someHash + "-" + ownTag + "/", ".x.hopsfs-" + ownTag + ".bak"} {
			dir := fmt.Sprint("d", i)
			require.NoError(t, e.ext.Mkdir(e.remote(dir), 0755))
			file := dir + "/" + strings.TrimSuffix(name, "/")
			if strings.HasSuffix(name, "/") {
				require.NoError(t, e.ext.Mkdir(e.remote(file), 0755))
			} else {
				e.writeExternal(file, "the user's")
				e.closedFor(file, 2*wbLeftoverAge)
			}
			leftover := dir + "/.hopsfs-" + someHash[1:] + "f-" + ownTag
			e.writeExternal(leftover, "x")
			e.refusesDelete(dir)
			assert.False(t, e.gone(file), name)
			assert.False(t, e.gone(leftover), "nothing is deleted beside %s", name)
			names, err := os.ReadDir(e.local(dir))
			require.NoError(t, err)
			require.Len(t, names, 1)
			assert.Equal(t, path.Base(file), names[0].Name())
		}
	})
}

// savedAgain writes a file anew right after the mount has asked whether it is open.
type savedAgain struct {
	HdfsAccessor
	save func(path string)
}

func (s savedAgain) UnderConstruction(p string) (bool, error) {
	open, err := s.HdfsAccessor.UnderConstruction(p)
	s.save(p)
	return open, err
}

func TestAHiddenNameUsedAgainDuringTheDeleteStays(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		leftover := "d/.hopsfs-" + someHash + "-" + otherTag
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		e.writeExternal(leftover, "old one")
		e.closedFor(leftover, 2*wbLeftoverAge)
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor {
			return savedAgain{real, func(string) { e.writeExternal(leftover, "a new save") }}
		})
		e.refusesDelete("d")
		assert.Equal(t, "a new save", e.readRemote(leftover))
	})
}

// atPublish runs fn before the first times publishes of the upload of name, with the temp's path.
func (e *wbEnv) atPublish(name string, times int32, fn func(temp, p string)) *atomic.Int32 {
	var ran atomic.Int32
	hook := func(stage, p string) {
		if stage == "before-publish" && p == e.remote(name) && ran.Add(1) <= times {
			fn(path.Join(path.Dir(p), wbTempName(path.Base(p))), p)
		}
	}
	wbStageHook.Store(&hook)
	return &ran
}

func TestAnUploadWhoseHiddenFileIsGoneIsWrittenAgain(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		remove := func(temp, _ string) { assert.NoError(t, e.ext.Remove(temp)) }
		e.writeExternal("there.txt", "v1")
		for _, name := range []string{"new.txt", "there.txt"} {
			e.atPublish(name, 1, remove)
			e.writeLocal(name, "ours")
			assert.Empty(t, e.drain())
			assert.Equal(t, "ours", e.readRemote(name))
		}
		e.atPublish("lost.txt", wbTempWrites, remove)
		e.writeLocal("lost.txt", "ours")
		out := e.drain()
		require.Len(t, out, 1)
		assert.Equal(t, e.remote("lost.txt"), out[0].Path)
		assert.True(t, e.gone("lost.txt"))
	})
}

func TestAHiddenFileThatHasItsNameAlreadyCountsAsLanded(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeExternal("there.txt", "v1")
		for _, name := range []string{"new.txt", "there.txt"} {
			ran := e.atPublish(name, 1, func(temp, p string) {
				assert.NoError(t, e.ext.Rename2(temp, p, hdfs.RENAME_OPTION_NONE))
			})
			e.writeLocal(name, "ours")
			assert.Empty(t, e.drain())
			assert.Equal(t, "ours", e.readRemote(name))
			assert.Empty(t, e.conflictFiles(name))
			assert.EqualValues(t, 1, ran.Load(), "%s is written once", name)
		}
	})
}

func TestAHiddenFileGoneAtTheMoveToAConflictCopyIsWrittenAgain(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeExternal("c.txt", "v1")
		_, err := os.ReadFile(e.local("c.txt"))
		require.NoError(t, err)
		e.atPublish("c.txt", 1, func(temp, _ string) {
			e.writeExternal("c.txt", "theirs")
			assert.NoError(t, e.ext.Remove(temp))
		})
		e.writeLocal("c.txt", "ours")
		require.Len(t, e.drain(), 1)
		assert.Equal(t, "theirs", e.readRemote("c.txt"))
		conflicts := e.conflictFiles("c.txt")
		require.Len(t, conflicts, 1)
		assert.Equal(t, "ours", e.readRemote(conflicts[0]))
	})
}

func TestWithoutATagNoLeftoverIsTheMountsOwn(t *testing.T) {
	setForTest(t, &WriteBehindTempTag, "")
	withWriteBehind(t, func(e *wbEnv) {
		assert.Empty(t, e.fs.WB.ownTag)
		for i, tag := range []string{WriteBehindTempTag, ownTag} { // the host name, and a fresh file of a mount with a tag
			dir := fmt.Sprint("d", i)
			require.NoError(t, os.Mkdir(e.local(dir), 0755))
			leftover := dir + "/.hopsfs-" + someHash + "-" + tag
			e.writeExternal(leftover, "x")
			e.refusesDelete(dir)
			assert.False(t, e.gone(leftover))
		}
	})
}

func TestTheBoundOnLeftoversCountsOtherMountsOnly(t *testing.T) {
	setForTest(t, &wbMaxOtherLeftovers, 2)
	withOwnTag(t, func(e *wbEnv) {
		for dir, tag := range map[string]string{"own": ownTag, "other": otherTag} {
			require.NoError(t, os.Mkdir(e.local(dir), 0755))
			for i := 0; i < 3; i++ {
				name := fmt.Sprintf("%s/.hopsfs-%s%d-%s", dir, someHash[1:], i, tag)
				e.writeExternal(name, "x")
				e.closedFor(name, 2*wbLeftoverAge)
			}
		}
		assert.NoError(t, os.Remove(e.local("own")))
		e.refusesDelete("other")
		infos, err := e.ext.ReadDir(e.remote("other"))
		require.NoError(t, err)
		assert.Len(t, infos, 3, "nothing is deleted")
	})
}
