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
		assert.False(t, e.fs.WB.removeLeftovers(e.remote("d")), "without the wait for uploads before it")
		release()
		assert.Empty(t, e.drain())
		assert.Equal(t, "kept", e.readRemote("d/f.txt"))

		// A failed upload keeps its bytes here, so its folder stays, whoever left a hidden file there.
		hook := func(stage, p string) {
			if stage == "before-publish" && p == e.remote("d2/f.txt") {
				e.ext.Remove(e.tempOf(p))
			}
		}
		wbStageHook.Store(&hook)
		require.NoError(t, os.Mkdir(e.local("d2"), 0755))
		e.writeLocal("d2/f.txt", "failed")
		require.Len(t, e.drain(), 1)
		for _, tag := range []string{ownTag, otherTag} {
			leftover := "d2/.hopsfs-" + someHash + "-" + tag
			e.writeExternal(leftover, "x")
			e.closedFor(leftover, 2*wbLeftoverAge)
			e.refusesDelete("d2")
			assert.False(t, e.gone(leftover), tag)
			require.NoError(t, e.ext.Remove(e.remote(leftover)))
		}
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
		for i, name := range []string{".hopsfs-notes", ".env.hopsfs-backup", ".hopsfs-" + someHash + "-" + ownTag + "/", ".x.hopsfs-" + ownTag + ".bak", ".env.hopsfs-202612231200"} {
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

// tempOf is the hidden file of the upload of p that runs: they begin with a hash of the name.
func (e *wbEnv) tempOf(p string) string {
	infos, err := e.ext.ReadDir(path.Dir(p))
	require.NoError(e.t, err)
	var found []string
	for _, fi := range infos {
		if begin := len(".hopsfs-") + 16; strings.HasPrefix(fi.Name(), wbTempName(path.Base(p), 0)[:begin]) && strings.HasSuffix(fi.Name(), "-"+WriteBehindTempTag) {
			found = append(found, path.Join(path.Dir(p), fi.Name()))
		}
	}
	require.Len(e.t, found, 1)
	return found[0]
}

// atPublish runs fn before the first times publishes of the upload of name, with the temp's path.
func (e *wbEnv) atPublish(name string, times int32, fn func(temp, p string)) *atomic.Int32 {
	var ran atomic.Int32
	hook := func(stage, p string) {
		if stage == "before-publish" && p == e.remote(name) && ran.Add(1) <= times {
			fn(e.tempOf(p), p)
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

// The hidden file and its folder go before the rename: the bytes stay here, and the drain names the file.
func TestAnUploadWhoseFolderIsGoneFailsAndIsNamed(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		e.atPublish("d/f.txt", 1, func(temp, p string) {
			assert.NoError(t, e.ext.Remove(temp))
			assert.NoError(t, e.ext.Remove(path.Dir(p)))
		})
		e.writeLocal("d/f.txt", "ours")
		out := e.drain()
		require.Len(t, out, 1)
		assert.Equal(t, e.remote("d/f.txt"), out[0].Path)
	})
}

// movedConnector runs beforeMove before a rename of from, and around the create of a file below it.
type movedConnector struct {
	HdfsAccessor
	from                      string
	beforeMove                func()
	beforeCreate, afterCreate func()
}

func (m movedConnector) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	if oldPath == m.from {
		m.beforeMove()
	}
	return m.HdfsAccessor.Rename2(oldPath, newPath, options)
}

func (m movedConnector) CreateFileWithGroup(p string, mode os.FileMode, overwrite bool, group string) (HdfsWriter, error) {
	if path.Dir(p) != m.from {
		return m.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
	}
	m.beforeCreate()
	w, err := m.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
	m.afterCreate()
	return w, err
}

// A program closes D/f.txt after "mv D E" has passed its wait for uploads, and "mkdir D" follows. The
// upload is held until both are done, at each point where they can meet it.
func TestAnUploadFollowsItsFolderToItsNewName(t *testing.T) {
	for _, at := range []string{"before the hidden file is made", "while it is open", "once it is complete"} {
		t.Run(at, func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				require.NoError(t, os.Mkdir(e.local("D"), 0755))
				f, err := os.Create(e.local("D/f.txt"))
				require.NoError(t, err)
				_, err = f.WriteString("kept")
				require.NoError(t, err)

				uploading, moved := make(chan struct{}), make(chan struct{})
				var met atomic.Bool
				meet := func(here string) func() {
					return func() {
						if here == at && met.CompareAndSwap(false, true) {
							close(uploading)
							<-moved
						}
					}
				}
				hook := func(stage, p string) {
					if stage == "before-publish" && p == e.remote("D/f.txt") {
						meet("once it is complete")()
					}
				}
				wbStageHook.Store(&hook)
				e.fs.hdfsAccessorsLock.Lock()
				real := []HdfsAccessor{e.fs.HdfsAccessors[0], newTestConnector(t), newTestConnector(t)}
				e.fs.HdfsAccessors = nil
				for _, acc := range real {
					e.fs.HdfsAccessors = append(e.fs.HdfsAccessors, movedConnector{acc, e.remote("D"), func() {
						assert.NoError(t, f.Close())
						<-uploading
					}, meet("before the hidden file is made"), meet("while it is open")})
				}
				e.fs.hdfsAccessorsLock.Unlock()

				require.NoError(t, os.Rename(e.local("D"), e.local("E")))
				require.NoError(t, os.Mkdir(e.local("D"), 0755))
				close(moved)
				assert.Empty(t, e.drain())
				assert.Equal(t, "kept", e.readRemote("E/f.txt"))
				for dir, want := range map[string]int{"D": 0, "E": 1} {
					infos, err := e.ext.ReadDir(e.remote(dir))
					require.NoError(t, err)
					assert.Len(t, infos, want, dir)
				}
			})
		})
	}
}

// lostAnswer makes the first rename of a hidden file and loses the namenode's answer.
type lostAnswer struct {
	HdfsAccessor
	lost *atomic.Int32
}

func (l lostAnswer) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	err := l.HdfsAccessor.Rename2(oldPath, newPath, options)
	if err == nil && wbTempTag(path.Base(oldPath)) != "" && l.lost.Add(1) == 1 {
		return &connectionFailure{sent: true, err: errors.New("the connection ended before the answer")}
	}
	return err
}

func TestAnUploadWhoseRenameAnswerIsLostHasLanded(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeExternal("there.txt", "v1")
		var lost atomic.Int32
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor { return lostAnswer{real, &lost} })
		for _, name := range []string{"new.txt", "there.txt"} {
			lost.Store(0)
			for _, content := range []string{"ours", "ours again"} {
				e.writeLocal(name, content)
				assert.Empty(t, e.drain())
				assert.Equal(t, content, e.readRemote(name))
			}
			assert.EqualValues(t, 2, lost.Load(), name)
			assert.Empty(t, e.conflictFiles(name))
		}
	})
}

func TestARefusedDeleteOfAFolderListsItOnlyWhenNothingIsKnown(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		for _, name := range []string{"d/a", "d/b"} {
			e.writeLocal(name, "x")
		}
		require.Empty(t, e.drain())
		c := counted(e)
		lists := func() int { _, n := c.in(e.remote("d")); return n }
		e.refusesDelete("d")
		assert.Equal(t, 0, lists(), "a file in it is known")

		// Another client deletes both files, and a leftover is all that is there.
		for _, name := range []string{"d/a", "d/b"} {
			require.NoError(t, e.ext.Remove(e.remote(name)))
		}
		e.writeExternal("d/.hopsfs-"+someHash+"-"+ownTag, "x")
		assert.Eventually(t, func() bool { return os.Remove(e.local("d")) == nil }, 4*CacheAttrsTimeDuration, time.Second)
		assert.True(t, e.gone("d"))
	})
}
