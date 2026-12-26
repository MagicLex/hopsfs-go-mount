// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of two saves of one file at the same moment (mark.go), on a kernel mount with write-behind against a
// real HopsFS (NAMENODE_ADDRESS). The other mount is a process of its own, with write-behind. When HOPSFS_POD_MOUNT_BIN names
// the binary that pods have, that one is the other mount too: it is of another branch, so it cannot be built here.

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// steps runs a function of the test right before a call of the save of one name, and counts the calls.
type steps struct {
	HdfsAccessor
	name   string
	mutex  *sync.Mutex
	calls  map[string]int
	before map[string]func(hidden string) error
	owner  *atomic.Pointer[owned]
}

// owned is a hidden file whose status names another owner, since the test has one user. owner "": the true one.
type owned struct{ hidden, owner string }

func (s steps) at(call, hidden string) error {
	s.mutex.Lock()
	s.calls[call]++
	fn := s.before[call]
	delete(s.before, call)
	s.mutex.Unlock()
	if fn == nil {
		return nil
	}
	return fn(hidden)
}

// then has fn run before the next call of that kind.
func (s steps) then(call string, fn func(hidden string) error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.before[call] = fn
}

func (s steps) count(call string) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.calls[call]
}

func (s steps) SetMark(p string, j int, value string) error {
	if err := s.at("mark", parseMark(value).hidden); err != nil {
		return err
	}
	return s.HdfsAccessor.SetMark(p, j, value)
}

func (s steps) Mark(p string, j int) (string, error) {
	if p != s.name {
		s.at("read more", p)
	}
	return s.HdfsAccessor.Mark(p, j)
}

func (s steps) Stat(p string) (Attrs, error) {
	if p == s.name {
		if err := s.at("stat", ""); err != nil {
			return Attrs{}, err
		}
	}
	a, err := s.HdfsAccessor.Stat(p)
	if o := s.owner.Load(); o != nil && o.hidden == p && o.owner != "" {
		a.DFSUserName = o.owner
	}
	return a, err
}

func (s steps) Chtimes(p string, mtime time.Time) error {
	err := s.HdfsAccessor.Chtimes(p, mtime)
	s.at("touch", p)
	return err
}

func (s steps) Remove(p string) error {
	if wbTempTag(path.Base(p)) != "" {
		if err := s.at("remove", p); err != nil {
			return err
		}
	}
	return s.HdfsAccessor.Remove(p)
}

func (s steps) OpenRead(p string) (ReadSeekCloser, error) {
	if err := s.at("open", p); err != nil {
		return nil, err
	}
	return s.HdfsAccessor.OpenRead(p)
}

func (s steps) CreateFileWithGroup(p string, mode os.FileMode, overwrite bool, group string) (HdfsWriter, error) {
	s.at("create", p)
	w, err := s.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
	if err != nil {
		return nil, err
	}
	return stepsWriter{w, s, p}, nil
}

func (s steps) Rename2(from, to string, options hdfs.RenameOptions) error {
	call := ""
	switch to {
	case s.name:
		call = "rename"
	case tombOf(from):
		call = "tomb"
	}
	if call != "" {
		if err := s.at(call, from); err != nil {
			return err
		}
	}
	return s.HdfsAccessor.Rename2(from, to, options)
}

type stepsWriter struct {
	HdfsWriter
	steps  steps
	hidden string
}

func (w stepsWriter) Write(b []byte) (int, error) {
	if err := w.steps.at("write", w.hidden); err != nil {
		return 0, err
	}
	return w.HdfsWriter.Write(b)
}

func (e *wbEnv) steps(name string) steps {
	s := steps{name: e.remote(name), mutex: &sync.Mutex{}, calls: map[string]int{}, before: map[string]func(string) error{}, owner: &atomic.Pointer[owned]{}}
	e.swapConnector(func(real HdfsAccessor) HdfsAccessor { s.HdfsAccessor = real; return s })
	return s
}

// addRow is a program that opens a log, adds a row, has it saved and ends.
func addRow(name, row string) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(row); err == nil {
		err = f.Sync()
	}
	if closed := f.Close(); err == nil {
		err = closed
	}
	return err
}

func (e *wbEnv) rows(name string) []string {
	return strings.Split(strings.TrimSuffix(e.readRemote(name), "\n"), "\n")
}

// anotherMount starts a mount of the test's directory: with write-behind, or as a pod has it.
func (e *wbEnv) anotherMount(asPod bool, n int) string {
	if asPod {
		return startMountProcess(e.t, podBinary(), e.dir, nil, "-enablePageCache").dir
	}
	return startMountProcess(e.t, buildMountBinary(e.t), e.dir, nil, "-writeBehind", fmt.Sprintf("-writeBehindTempTag=%012x", 0xa00000000000+n)).dir
}

func podBinary() string { return os.Getenv("HOPSFS_POD_MOUNT_BIN") }

// besideAnother runs fn with a log of one old row that this mount and another one have.
func besideAnother(t *testing.T, fn func(t *testing.T, e *wbEnv, s steps, theirs string)) {
	kinds := []bool{false}
	if podBinary() != "" {
		kinds = append(kinds, true)
	}
	for _, size := range []int{4096, inBlocks} {
		for _, asPod := range kinds {
			t.Run(fmt.Sprintf("size=%d, a pod=%v", size, asPod), func(t *testing.T) {
				withOwnTag(t, func(e *wbEnv) {
					e.t = t
					e.writeRemote("log", strings.Repeat("o", size)+"\n")
					theirs := path.Join(e.anotherMount(asPod, 1), "log")
					fn(t, e, e.steps("log"), theirs)
				})
			})
		}
	}
}

// Another mount saves the log between this one's look and its rename. It waits for this one's save.
func TestASaveBetweenTheLookAndTheRenameStays(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *wbEnv, s steps, theirs string) {
		done := make(chan error, 1)
		s.then("rename", func(string) error {
			go func() { done <- addRow(theirs, "theirs\n") }()
			select {
			case err := <-done: // a mount without the mark is through by now
				done <- err
			case <-time.After(3 * time.Second):
			}
			return nil
		})
		require.NoError(t, addRow(e.local("log"), "ours\n"))
		require.NoError(t, <-done)
		assert.ElementsMatch(t, []string{"ours", "theirs"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// This mount stands still between its look and its rename until the other one has taken over and saved. The same row
// from both stands twice.
func TestASaveThatWasTakenOverStartsAgain(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *wbEnv, s steps, theirs string) {
		var hidden atomic.Value
		s.then("rename", func(h string) error { hidden.Store(h); return addRow(theirs, "ok\n") })
		require.NoError(t, addRow(e.local("log"), "ok\n"))
		assert.Equal(t, []string{"ok", "ok"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
		_, err := e.ext.Stat(tombOf(hidden.Load().(string)))
		assert.ErrorIs(t, err, os.ErrNotExist, "the tomb goes")
		assert.Empty(t, e.drain())
	})
}

// The rename has no answer. What became of it is found out, the row stands once, and a rename that arrives late finds
// nothing.
func TestARenameWithoutAnAnswer(t *testing.T) {
	landed := func(e *wbEnv, h string) { require.NoError(e.t, e.ext.Rename(h, e.remote("log"))) }
	for what, c := range map[string]struct {
		then func(e *wbEnv, theirs, h string)
		rows []string // nil: a conflict file
	}{
		"it ran":         {func(e *wbEnv, _, h string) { landed(e, h) }, []string{"ours"}},
		"it did not run": {func(*wbEnv, string, string) {}, []string{"ours"}},
		"it did not run, and a client without the mark saves": {func(e *wbEnv, _, _ string) { e.replaceRemote("log", e.readRemote("log")+"theirs\n") }, []string{"theirs", "ours"}},
		"another mount took over":                             {func(e *wbEnv, theirs, _ string) { require.NoError(e.t, addRow(theirs, "theirs\n")) }, []string{"theirs", "ours"}},
		"it ran, and another save after": {func(e *wbEnv, theirs, h string) {
			landed(e, h)
			require.NoError(e.t, addRow(theirs, "theirs\n"))
		}, nil},
	} {
		t.Run(what, func(t *testing.T) {
			besideAnother(t, func(t *testing.T, e *wbEnv, s steps, theirs string) {
				var hidden atomic.Value
				s.then("rename", func(h string) error {
					hidden.Store(h)
					c.then(e, theirs, h)
					return &connectionFailure{sent: true, err: errors.New("the connection ended before the answer")}
				})
				err := addRow(e.local("log"), "ours\n")
				assert.Error(t, e.ext.Rename(hidden.Load().(string), e.remote("log")), "the rename arrives late")
				if c.rows == nil {
					assert.Error(t, err)
					assert.Equal(t, []string{"ours", "theirs"}, e.rows("log")[1:])
					made := e.conflictFiles("log")
					require.Len(t, made, 1)
					assert.Equal(t, []string{"ours"}, e.rows(made[0])[1:])
					return
				}
				require.NoError(t, err)
				assert.Equal(t, c.rows, e.rows("log")[1:])
				assert.Empty(t, e.conflictFiles("log"))
			})
		})
	}
}

func (e *wbEnv) id(name string) uint64 {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	return fi.Sys().(*hdfs.FileStatus).GetFileId()
}

func (e *wbEnv) setMark(name string, j int, id uint64, hidden string) {
	require.NoError(e.t, e.ext.CreateXAttr(e.remote(name), fmt.Sprintf("%s%d", markKey, j), mark{id, hidden}.String()))
}

// fillMarks takes every place of the log with marks of saves that failed.
func (e *wbEnv) fillMarks(on string, id uint64) {
	for j := range maxMarks {
		e.setMark(on, j, id, hiddenBeside(e.remote("log"), fmt.Sprint("gone ", j)))
	}
}

// hidden is the hidden files in the test's folder.
func (e *wbEnv) hidden() (names []string) {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	for _, fi := range infos {
		if wbTempTag(fi.Name()) != "" {
			names = append(names, fi.Name())
		}
	}
	return names
}

// Somebody who may write the log has set an attribute that names other files of the user who saves it. None of them
// moves, and nobody waits.
func TestAMarkThatNamesAnotherFileMovesNothing(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		hidden := path.Base(hiddenBeside(e.remote("log"), "of another folder"))
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		for _, name := range []string{"d/table.csv", "table.csv", "d/" + hidden} {
			e.writeRemote(name, name)
		}
		for i, named := range []string{e.remote("d/table.csv"), e.remote("table.csv"), e.remote("d"), e.remote("d/" + hidden),
			e.dir + "/d/../table.csv", "table.csv", ""} {
			log := fmt.Sprintf("log-%d", i)
			e.writeRemote(log, "old\n")
			e.setMark(log, 0, e.id(log), named)
			start := time.Now()
			require.NoError(t, addRow(e.local(log), "ours\n"), named)
			assert.Less(t, time.Since(start), markWait, named)
			assert.Equal(t, "old\nours\n", e.readRemote(log), named)
		}
		for _, name := range []string{"d/table.csv", "table.csv", "d/" + hidden} {
			assert.Equal(t, name, e.readRemote(name))
		}
	})
}

// All places of the log are taken, and the file with the further ones is older than what a pod's listing deletes. The
// mark of a save gives it a new time. When it goes all the same, before the save asks for its mark once more, and
// another mount saves, both rows are there.
func TestAListingBesideAMarkInTheHiddenFile(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *wbEnv, s steps, theirs string) {
		e.fillMarks("log", e.id("log"))
		more := path.Base(moreMarks(e.remote("log"), e.id("log")))
		e.writeRemote(more, "")
		e.closedFor(more, time.Hour)
		var came atomic.Bool
		s.then("read more", func(string) error {
			came.Store(true)
			fi, err := e.ext.Stat(e.remote(more))
			if assert.NoError(t, err) {
				assert.Less(t, time.Since(fi.ModTime()), time.Minute, "the time of the hidden file")
			}
			assert.NoError(t, e.ext.Remove(e.remote(more)))
			assert.NoError(t, addRow(theirs, "theirs\n"))
			return nil
		})
		require.NoError(t, addRow(e.local("log"), "ours\n"))
		require.True(t, came.Load())
		assert.ElementsMatch(t, []string{"ours", "theirs"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// anotherSaver makes the hidden file with the further places anew, with the mark of a save that has looked already and
// is about to rename. late is that rename.
func (e *wbEnv) anotherSaver(more string, id uint64) (late func() error) {
	h := hiddenBeside(e.remote("log"), "another save")
	e.ext.Remove(more)
	e.writeRemote(path.Base(more), "")
	e.writeRemote(path.Base(h), "old\ntheirs\n")
	e.setMark(path.Base(more), 0, id, h)
	return func() error { return e.ext.Rename(h, e.remote("log")) }
}

// A listing deletes the hidden file with the further places while a save reads them, and another mount makes it anew
// and marks its first place: while this save waits for a holder there, between two places, and after its mark. This
// save finds the other one's mark, and takes over from it.
func TestTheHiddenFileIsMadeAnew(t *testing.T) {
	setForTest(t, &markWait, time.Second)
	for _, when := range []string{"in the wait", "between two places", "after the mark"} {
		t.Run(when, func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				e.t = t
				e.writeRemote("log", "old\n")
				id, more := e.id("log"), moreMarks(e.remote("log"), e.id("log"))
				e.fillMarks("log", id)
				e.writeRemote(path.Base(more), "")
				first := hiddenBeside(e.remote("log"), "the first one there")
				if when != "after the mark" {
					e.setMark(path.Base(more), 0, id, first)
				}
				s := e.steps("log")
				var late atomic.Pointer[func() error]
				anew := func(string) error { fn := e.anotherSaver(more, id); late.Store(&fn); return nil }
				switch when {
				case "in the wait": // the first one is a mount that hangs
					e.writeRemote(path.Base(first), "old\nnever\n")
					s.then("tomb", anew)
				case "between two places": // the first one's hidden file is gone
					s.then("read more", func(string) error { s.then("mark", anew); return nil })
				case "after the mark":
					s.then("touch", func(string) error { s.then("stat", anew); return nil })
				}
				require.NoError(t, addRow(e.local("log"), "ours\n"))
				require.NotNil(t, late.Load())
				assert.Error(t, (*late.Load())(), "the other save was taken over")
				assert.Equal(t, "old\nours\n", e.readRemote("log"))
				assert.Empty(t, e.conflictFiles("log"))
			})
		})
	}
}

// A mark names the running upload of another file in the folder. That one is moved away once, and lands all the same.
func TestAMarkThatNamesAnotherFilesUpload(t *testing.T) {
	setForTest(t, &markWait, time.Second)
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		e.writeRemote("table.csv", "a\n")
		s := e.steps("table.csv")
		var once atomic.Bool
		s.then("rename", func(h string) error {
			once.Store(true)
			e.setMark("log", 0, e.id("log"), h)
			return addRow(e.local("log"), "ours\n")
		})
		require.NoError(t, addRow(e.local("table.csv"), "b\n"))
		assert.True(t, once.Load())
		assert.Equal(t, "a\nb\n", e.readRemote("table.csv"))
		assert.Equal(t, "old\nours\n", e.readRemote("log"))
	})
}

// Neither the log nor the hidden file has a place left. The save goes to a conflict file and says so.
func TestASaveWithNoPlaceForItsMark(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		e.fillMarks("log", e.id("log"))
		more := path.Base(moreMarks(e.remote("log"), e.id("log")))
		e.writeRemote(more, "")
		e.fillMarks(more, e.id("log"))
		assert.Error(t, addRow(e.local("log"), "ours\n"))
		assert.Equal(t, "old\n", e.readRemote("log"))
		made := e.conflictFiles("log")
		require.Len(t, made, 1)
		assert.Equal(t, "old\nours\n", e.readRemote(made[0]))
	})
}

// A save has lost its turn, so it marks first. Another mount takes it over while it uploads: its upload ends all the
// same, or fails and is tried again. The next one uploads first, and lands.
func TestASaveWithSlowUploadsLands(t *testing.T) {
	setForTest(t, &mountAttempts, 3)
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("the upload fails=%v", fails), func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				e.writeRemote("log", "old\n")
				s := e.steps("log")
				var taken atomic.Int32
				var take func(h string) error
				take = func(h string) error {
					if taken.Load() < 4 {
						s.then("write", take)
					}
					for j := range maxMarks {
						there, err := s.HdfsAccessor.Mark(s.name, j)
						if assert.NoError(t, err); there == "" {
							return nil
						}
						if parseMark(there).hidden == h {
							taken.Add(1)
							assert.NoError(t, e.ext.Rename(h, tombOf(h)))
							if fails {
								return errors.New("the datanode is gone")
							}
							return nil
						}
					}
					return nil
				}
				s.then("mark", func(string) error {
					e.replaceRemote("log", "old\ntheirs\n")
					s.then("write", take)
					return nil
				})
				require.NoError(t, addRow(e.local("log"), "ours\n"))
				assert.EqualValues(t, 1, taken.Load())
				assert.Equal(t, "old\ntheirs\nours\n", e.readRemote("log"))
				assert.Empty(t, e.conflictFiles("log"))
				assert.Empty(t, e.hidden())
			})
		})
	}
}

// A save has lost its turn, and the log has a new version once more before it marks: it leaves no mark there. HopsFS
// goes away while that version is joined, and then the next save joins it.
func TestASaveThatMarksFirstLooksBefore(t *testing.T) {
	for _, outage := range []bool{false, true} {
		t.Run(fmt.Sprintf("outage=%v", outage), func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				e.writeRemote("log", "old\n")
				s := e.steps("log")
				s.then("mark", func(string) error {
					e.replaceRemote("log", "old\n1\n")
					s.then("create", func(string) error {
						e.replaceRemote("log", "old\n1\n2\n")
						if outage {
							s.then("open", func(string) error { return errAway })
						}
						return nil
					})
					return nil
				})
				f := e.appender("log")
				defer f.Close()
				e.add(f, "ours\n")
				err := f.Sync()
				if outage {
					assert.Error(t, err)
					assert.Empty(t, e.conflictFiles("log"))
					err = f.Sync()
				}
				require.NoError(t, err)
				assert.Equal(t, "old\n1\n2\nours\n", e.readRemote("log"))
				assert.Empty(t, e.conflictFiles("log"))
				assert.Equal(t, 2, s.count("mark"), "none on the version that came between")
			})
		})
	}
}

// The look after the mark has no answer. The next upload knows its own mark and does not wait for it.
func TestASaveDoesNotWaitForItself(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		s := e.steps("log")
		var hidden atomic.Value
		s.then("mark", func(h string) error {
			hidden.Store(h)
			s.then("stat", func(string) error { return errAway })
			return nil
		})
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours\n")
		start := time.Now()
		assert.Error(t, f.Sync())
		require.NoError(t, f.Sync())
		assert.Less(t, time.Since(start), markWait)
		assert.Equal(t, "old\nours\n", e.readRemote("log"))
		assert.GreaterOrEqual(t, s.count("mark"), 2)
		_, err := e.ext.Stat(hidden.Load().(string))
		assert.ErrorIs(t, err, os.ErrNotExist, "the first upload's file")
	})
}

// A save fails after its upload. Its hidden file is as large as the log, and no later upload writes over it: it goes at
// once, or with the next save when HopsFS does not delete it now.
func TestAFailedSaveLeavesNoHiddenFile(t *testing.T) {
	for _, at := range []string{"mark", "stat", "rename"} {
		for _, then := range []string{"the delete runs", "the delete fails", "HopsFS is away"} {
			t.Run("at the "+at+", "+then, func(t *testing.T) {
				withOwnTag(t, func(e *wbEnv) {
					e.writeRemote("log", "old\n")
					s := e.steps("log")
					fail := func(string) error {
						switch {
						case then == "HopsFS is away":
							return &connectionFailure{err: errors.New("no namenode answers")}
						case then == "the delete fails":
							s.then("remove", func(string) error { return errAway })
						}
						if at == "rename" {
							return syscall.EPERM
						}
						return errAway
					}
					if at == "stat" { // the look after the mark
						s.then("mark", func(string) error { s.then("stat", fail); return nil })
					} else {
						s.then(at, fail)
					}
					f := e.appender("log")
					defer f.Close()
					e.add(f, "ours\n")
					assert.Error(t, f.Sync())
					if then == "the delete runs" {
						assert.Empty(t, e.hidden())
					} else {
						assert.Len(t, e.hidden(), 1)
					}
					if then == "HopsFS is away" {
						assert.Zero(t, s.count("remove"), "the save would wait for HopsFS once more")
					}
					require.NoError(t, f.Sync())
					assert.Equal(t, "old\nours\n", e.readRemote("log"))
					assert.Empty(t, e.hidden())
				})
			})
		}
	}
}

// The folder of the log is renamed here right before the rename of a save, and takes the hidden file along.
func TestAFolderRenamedBesideAMarkKeepsNoHiddenFile(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		e.writeRemote("d/log", "old\n")
		s, wb := e.steps("d/log"), e.fs.WB
		s.then("rename", func(string) error {
			defer wb.moving(e.remote("d"))()
			assert.NoError(t, e.ext.Rename(e.remote("d"), e.remote("d2")))
			wb.renamed(e.remote("d"), e.remote("d2"))
			return nil
		})
		require.NoError(t, addRow(e.local("d/log"), "ours\n"))
		assert.Equal(t, "old\nours\n", e.readRemote("d2/log"))
		infos, err := e.ext.ReadDir(e.remote("d2"))
		require.NoError(t, err)
		assert.Len(t, infos, 1)
	})
}

// A sandbox is killed between its mark and its rename, and its mount starts again with the same tag. Meanwhile another
// mount has moved the hidden file away, has the next mark, and is about to rename. The new mount must not take the first
// mark for its own: it waits for that save, and one of the two lands.
func TestAMountThatStartsAgainHasNoMarkYet(t *testing.T) {
	setForTest(t, &markWait, time.Second)
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		s, id := e.steps("log"), e.id("log")
		// The new one is made as this one is, so its first save has the number that the first save here has.
		withMountFS(t, "/", false, func(again string, _ HdfsAccessor, _ *FileSystem) {
			s.then("rename", func(h string) error { // this mount stands for the killed one, and stops here
				assert.NoError(t, e.ext.Rename(h, tombOf(h)))
				theirs := hiddenBeside(s.name, "the save of another mount")
				e.writeRemote(path.Base(theirs), "old\ntheirs\n")
				e.setMark("log", 1, id, theirs)
				assert.NoError(t, addRow(path.Join(again, s.name), "ours\n"))
				assert.Error(t, e.ext.Rename(theirs, s.name), "both saves replaced one version")
				assert.Equal(t, "old\nours\n", e.readRemote("log"))
				return nil
			})
			require.NoError(t, addRow(e.local("log"), "first\n"))
			assert.Equal(t, []string{"old", "ours", "first"}, e.rows("log"))
		})
	})
}

// A sandbox is killed after its upload, or after its mark too, and its mount starts again with the same tag. The next save
// in the folder deletes what the dead run left, and waits for nobody.
func TestAMountThatStartsAgainDeletesWhatItLeft(t *testing.T) {
	setForTest(t, &markWait, 3*time.Second)
	for killed, call := range map[string]string{"after its upload": "mark", "after its mark": "rename"} {
		t.Run(killed, func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				e.t = t
				e.writeRemote("log", "old\n")
				s := e.steps("log")
				withMountFS(t, "/", false, func(again string, _ HdfsAccessor, _ *FileSystem) {
					s.then(call, func(h string) error { // this mount stands for the killed one, and stops here
						assert.Equal(t, []string{path.Base(h)}, e.hidden())
						start := time.Now()
						assert.NoError(t, addRow(path.Join(again, s.name), "ours\n"))
						assert.Less(t, time.Since(start), markWait)
						assert.Empty(t, e.hidden())
						assert.Equal(t, "old\nours\n", e.readRemote("log"))
						return nil
					})
					require.NoError(t, addRow(e.local("log"), "first\n"))
					assert.Equal(t, []string{"old", "ours", "first"}, e.rows("log"))
					assert.Empty(t, e.hidden())
				})
			})
		})
	}
}

// The same for another file of the folder: its save deletes the hidden file of the log.
func TestASaveBesideWhatADeadRunLeft(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		dead := []string{wbTempName("log", e.fs.WB.begin-7), ".log.hopsfs-" + ownTag}
		stay := []string{path.Base(tombOf(e.remote(dead[0]))), path.Base(moreMarks(e.remote("log"), 7)), ".hopsfs-" + someHash + "-" + otherTag, ".hopsfs-notes"}
		for _, name := range append(append([]string{}, dead...), stay...) {
			e.writeExternal(name, "a whole save")
		}
		e.writeLocal("table.csv", "ours")
		require.Empty(t, e.drain())
		for _, name := range dead {
			assert.True(t, e.gone(name), name)
		}
		for _, name := range stay {
			assert.False(t, e.gone(name), name)
		}
	})
}

// The look costs one listing for a folder, and none for one that this mount has made: a program that unpacks an archive
// makes thousands.
func TestTheLookForDeadUploadsListsAFolderOnce(t *testing.T) {
	setForTest(t, &WriteBehindTempTag, ownTag)
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		require.NoError(t, e.ext.Mkdir(e.remote("theirs"), 0755))
		require.NoError(t, os.Mkdir(e.local("ours"), 0755))
		for dir, lists := range map[string]int{"theirs": 1, "ours": 0} {
			_, before := c.in(e.remote(dir))
			for i := range 5 { // one name: a second absent one lets the mount list the folder for its own record
				e.writeLocal(dir+"/table.csv", fmt.Sprint(i))
				require.Empty(t, e.drain())
			}
			_, after := c.in(e.remote(dir))
			assert.Equal(t, lists, after-before, dir)
		}
	})
}

// The look for the files of a dead run meets an upload of this run in the same folder, and leaves it alone. The numbers
// go on after the largest one.
func TestTheLookForDeadUploadsKeepsThoseOfThisRun(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		wb := e.fs.WB
		wb.begin = 1<<32 - 1
		wb.uploads.Store(wb.begin)
		reached, release := e.hold("temp-complete", "log")
		e.writeLocal("log", "ours")
		waitFor(t, reached)
		hidden := path.Base(e.tempOf(e.remote("log")))
		assert.Equal(t, wbTempName("log", 1), hidden, "0 means none")
		wb.mu.Lock()
		assert.True(t, wb.looked[e.dir])
		delete(wb.looked, e.dir)
		wb.mu.Unlock()
		e.writeLocal("table.csv", "ours")
		require.Eventually(t, func() bool { return !e.gone("table.csv") }, 20*time.Second, 20*time.Millisecond)
		assert.False(t, e.gone(hidden))
		release()
		require.Empty(t, e.drain())
		assert.Equal(t, "ours", e.readRemote("log"))
		assert.Empty(t, e.hidden())
	})
}

// A save failed and left its hidden file, and no other save of the file comes: the file is deleted, replaced or given up.
func TestAFileThatEndsAfterAFailedSaveLeavesNoHiddenFile(t *testing.T) {
	ends := map[string]func(e *wbEnv) error{
		"deleted": func(e *wbEnv) error { return os.Remove(e.local("log")) },
		"replaced": func(e *wbEnv) error {
			e.writeRemote("log.new", "new\n")
			return os.Rename(e.local("log.new"), e.local("log"))
		},
		"given up": func(e *wbEnv) error {
			file, err := e.fs.fileNode(e.remote("log"))
			require.NoError(e.t, err)
			require.Eventually(e.t, func() bool { return e.fs.WB.Discard(file) == nil }, 10*time.Second, 50*time.Millisecond)
			return nil
		},
	}
	fails := map[string]struct {
		call string
		err  error
	}{
		"in the upload": {"write", syscall.EPERM},
		"at the look":   {"stat", &connectionFailure{err: errors.New("no namenode answers")}},
		"at the rename": {"rename", errAway},
	}
	for end, ended := range ends {
		for at, fail := range fails {
			t.Run(end+", failed "+at, func(t *testing.T) {
				withOwnTag(t, func(e *wbEnv) {
					e.t = t
					e.writeRemote("log", "old\n")
					s := e.steps("log")
					err := func(string) error { return fail.err }
					switch fail.call {
					case "stat": // the look after the mark
						s.then("mark", func(string) error { s.then("stat", err); return nil })
					case "rename": // nobody finds out whether it ran
						s.then("rename", func(string) error {
							s.then("tomb", func(string) error { return errAway })
							return fail.err
						})
					default:
						s.then(fail.call, err)
					}
					f := e.appender("log")
					e.add(f, "ours\n")
					assert.Error(t, f.Sync())
					f.Close()
					assert.Len(t, e.hidden(), 1)
					require.NoError(t, ended(e))
					assert.Empty(t, e.hidden())
				})
			})
		}
	}
}

// A save is taken over, and the delete of its hidden file fails. Its second round lands and deletes it.
func TestASaveThatLandsDeletesTheFilesOfItsRounds(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		s := e.steps("log")
		s.then("rename", func(h string) error {
			s.then("remove", func(string) error { return errAway })
			return e.ext.Rename(h, tombOf(h))
		})
		require.NoError(t, addRow(e.local("log"), "ours\n"))
		assert.Equal(t, "old\nours\n", e.readRemote("log"))
		assert.Empty(t, e.hidden())
		assert.Equal(t, 2, s.count("rename"))
	})
}

// The folder of the log is renamed, and the answer comes after the save has given up. The hidden file is in a folder that
// the save does not know yet, and the next save finds it.
func TestAFolderRenameThatAnswersLateKeepsNoHiddenFile(t *testing.T) {
	setForTest(t, &WriteBehindWait, time.Second)
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		e.writeRemote("d/log", "old\n")
		s, wb := e.steps("d/log"), e.fs.WB
		var ended func()
		s.then("rename", func(string) error {
			ended = wb.moving(e.remote("d"))
			return e.ext.Rename(e.remote("d"), e.remote("d2"))
		})
		f := e.appender("d/log")
		defer f.Close()
		e.add(f, "ours\n")
		assert.Error(t, f.Sync())
		wb.renamed(e.remote("d"), e.remote("d2"))
		ended()
		wb.mu.Lock()
		entry := wb.entries[e.remote("d2/log")]
		wb.mu.Unlock()
		require.NotNil(t, entry)
		entry.file.lockData()
		wb.dropMarked(entry)
		entry.file.unlockData()
		infos, err := e.ext.ReadDir(e.remote("d2"))
		require.NoError(t, err)
		assert.Len(t, infos, 1)
	})
}

// A rename here is on its way when the save of new rows begins, and it reaches HopsFS after the save's last look at the
// path, or after its mark. The save goes along, and takes the missing name for no other client's delete.
func TestARenameThatLandsBesideAMark(t *testing.T) {
	for _, step := range []string{"mark", "stat"} {
		t.Run("before the "+step, func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				e.t = t
				e.writeRemote("log", "old\n")
				s, wb := e.steps("log"), e.fs.WB
				renamed := make(chan struct{})
				land := func(string) error {
					ended := wb.moving(s.name)
					assert.NoError(t, e.ext.Rename(s.name, e.remote("log.1")))
					go func() {
						time.Sleep(500 * time.Millisecond)
						wb.renamed(s.name, e.remote("log.1"))
						ended()
						close(renamed)
					}()
					return nil
				}
				if step == "mark" {
					s.then("mark", land)
				} else {
					s.then("mark", func(string) error { s.then("stat", land); return nil })
				}
				f := e.appender("log")
				defer f.Close()
				e.add(f, "ours\n")
				require.NoError(t, f.Sync())
				<-renamed
				assert.Equal(t, "old\nours\n", e.readRemote("log.1"))
				assert.True(t, e.gone("log"))
				assert.Empty(t, e.conflictFiles("log"))
				assert.Empty(t, e.hidden())
			})
		})
	}
}

// A rename ends between the moment when an fsync queues its upload and the one when it begins to wait: the wait gets the
// path from before, and still ends with the upload.
func TestAnFsyncFindsItsUploadAfterARename(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		s, wb := e.steps("log"), e.fs.WB
		held, begun := make(chan struct{}), make(chan struct{})
		s.then("mark", func(string) error { close(begun); <-held; return nil })
		f := e.appender("log")
		e.add(f, "ours\n")
		require.NoError(t, f.Close())
		<-begun
		wb.mu.Lock()
		file, gen := wb.entries[s.name].file, wb.entries[s.name].staged
		wb.mu.Unlock()
		require.NoError(t, e.ext.Rename(s.name, e.remote("log.1")))
		wb.renamed(s.name, e.remote("log.1"))
		done := make(chan error, 1)
		go func() { done <- wb.await(file, s.name, gen) }()
		select {
		case err := <-done:
			close(held)
			t.Errorf("the fsync did not wait: %v", err)
			return
		case <-time.After(300 * time.Millisecond):
		}
		close(held)
		require.NoError(t, <-done)
		assert.Equal(t, "old\nours\n", e.readRemote("log.1"))
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// HopsFS refuses to move the hidden file of a save that hangs, as in a sticky folder. Whoever owns that file can still
// rename it over the log, since HopsFS asks for the sticky bit at the source alone. So the save fails for each owner.
func TestAHolderThatMayNotBeMoved(t *testing.T) {
	setForTest(t, &markWait, time.Second)
	for _, owner := range []string{"", "somebody else"} {
		t.Run(fmt.Sprintf("owned by %q", owner), func(t *testing.T) {
			withOwnTag(t, func(e *wbEnv) {
				e.t = t
				e.writeRemote("log", "old\n")
				s := e.steps("log")
				h := hiddenBeside(s.name, "a save that hangs")
				e.writeRemote(path.Base(h), "new\n")
				e.setMark("log", 0, e.id("log"), h)
				s.owner.Store(&owned{h, owner})
				s.then("tomb", func(string) error { return syscall.EPERM })
				f := e.appender("log")
				e.add(f, "ours\n")
				assert.Error(t, f.Sync())
				assert.Equal(t, "old\n", e.readRemote("log"))
				assert.Equal(t, []string{path.Base(h)}, e.hidden(), "a copy of ours")
				require.NoError(t, e.ext.Remove(h))
				require.NoError(t, f.Sync())
				require.NoError(t, f.Close())
				assert.Equal(t, 1, s.count("tomb"))
				assert.Equal(t, "old\nours\n", e.readRemote("log"))
			})
		})
	}
}

// HopsFS lets nobody set an attribute on a file of mode 0444. Its writer saves it as before, with no mark.
func TestAFileThatTakesNoMarkIsSaved(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("f", "old\n")
		f := e.appender("f")
		defer f.Close()
		require.NoError(t, e.ext.Chmod(e.remote("f"), 0444))
		e.add(f, "ours\n")
		require.NoError(t, f.Sync())
		assert.Equal(t, "old\nours\n", e.readRemote("f"))
	})
}

// Sandboxes and pods add rows to one log as fast as they can. Every row that was saved stands there once.
func TestMountsSaveOneLog(t *testing.T) {
	const mounts, each = 4, 20
	withOwnTag(t, func(e *wbEnv) {
		e.writeRemote("log", "old\n")
		var wg sync.WaitGroup
		var told atomic.Int32
		for m := range mounts {
			log := path.Join(e.anotherMount(m%2 == 1 && podBinary() != "", m+1), "log")
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range each {
					if err := addRow(log, fmt.Sprintf("%d.%d\n", m, i)); err != nil {
						told.Add(1)
						t.Logf("row %d.%d: %v", m, i, err)
						if errors.Is(err, syscall.ENOENT) {
							return
						}
					}
				}
			}()
		}
		wg.Wait()
		assert.Empty(t, e.hidden(), "a save that lost its turn leaves nothing")
		n := map[string]int{}
		for _, row := range e.rows("log") {
			n[row]++
		}
		for m := range mounts {
			for i := range each {
				row := fmt.Sprintf("%d.%d", m, i)
				if told.Load() == 0 {
					assert.Equal(t, 1, n[row], "row %s", row)
				} else {
					assert.LessOrEqual(t, n[row], 1, "row %s", row)
				}
			}
		}
		assert.Zero(t, told.Load(), "saves that were told of a conflict")
	})
}
