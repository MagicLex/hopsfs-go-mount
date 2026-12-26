// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of two saves of one file at the same moment (mark.go), on a kernel mount against a real
// HopsFS (NAMENODE_ADDRESS). The other mount is a process of its own.

import (
	"fmt"
	"io"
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

// steps runs a function of the test right before a call of the save, and counts the calls.
type steps struct {
	HdfsAccessor
	mutex  *sync.Mutex
	calls  map[string]int
	hidden *[]string // that were renamed over the name
	before map[string]func(hidden, name string) error
	owner  *atomic.Pointer[owned]
}

// owned is a hidden file whose status names another owner, since the test has one user. owner "": the true one.
type owned struct{ hidden, owner string }

func (s steps) at(call, hidden, name string) error {
	s.mutex.Lock()
	s.calls[call]++
	fn := s.before[call]
	delete(s.before, call)
	s.mutex.Unlock()
	if fn == nil {
		return nil
	}
	return fn(hidden, name)
}

func (s steps) SetMark(p string, j int, value string) error {
	if err := s.at("mark", parseMark(value).hidden, p); err != nil {
		return err
	}
	return s.HdfsAccessor.SetMark(p, j, value)
}

func (s steps) Mark(p string, j int) (string, error) {
	if hiddenUploadName.MatchString(path.Base(p)) {
		s.at("read more", "", p)
	} else {
		s.at("read", "", p)
	}
	return s.HdfsAccessor.Mark(p, j)
}

func (s steps) Stat(p string) (Attrs, error) {
	if err := s.at("stat", "", p); err != nil {
		return Attrs{}, err
	}
	a, err := s.HdfsAccessor.Stat(p)
	if o := s.owner.Load(); o != nil && o.hidden == p && o.owner != "" {
		a.DFSUserName = o.owner
	}
	return a, err
}

func (s steps) Chtimes(p string, mtime time.Time) error {
	err := s.HdfsAccessor.Chtimes(p, mtime)
	s.at("touch", "", p)
	return err
}

func (s steps) Rename2(from, to string, options hdfs.RenameOptions) error {
	if to == tombOf(from) {
		if err := s.at("tomb", from, to); err != nil {
			return err
		}
	}
	return s.HdfsAccessor.Rename2(from, to, options)
}

func (s steps) CreateFileWithGroup(p string, mode os.FileMode, overwrite bool, group string) (HdfsWriter, error) {
	s.at("create", p, "")
	return s.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
}

// then has fn run before the next call of that name.
func (s steps) then(call string, fn func(hidden, name string) error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.before[call] = fn
}

func (s steps) RenameOnce(hidden, name string) error {
	if err := s.at("rename", hidden, name); err != nil {
		return err
	}
	s.mutex.Lock()
	*s.hidden = append(*s.hidden, path.Base(hidden))
	s.mutex.Unlock()
	return s.HdfsAccessor.RenameOnce(hidden, name)
}

func (s steps) count(call string) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.calls[call]
}

func (e *openEnv) steps() steps {
	s := steps{mutex: &sync.Mutex{}, calls: map[string]int{}, hidden: &[]string{}, before: map[string]func(string, string) error{}, owner: &atomic.Pointer[owned]{}}
	e.swapConnector(func(real HdfsAccessor) HdfsAccessor { s.HdfsAccessor = real; return s })
	return s
}

// addRow is a program that opens a log, adds a row and ends.
func addRow(name, row string) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(row); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (e *openEnv) rows(name string) []string {
	return strings.Split(strings.TrimSuffix(e.readRemote(name), "\n"), "\n")
}

// besideAnother runs fn with a log of one old row that this mount and another one have.
func besideAnother(t *testing.T, fn func(t *testing.T, e *openEnv, s steps, theirs string)) {
	bin := buildMountBinary(t)
	twoSizes(t, func(t *testing.T, e *openEnv, size int) {
		e.writeRemote("log", strings.Repeat("o", size)+"\n")
		pod := startMountProcess(t, bin, e.dir, nil, "-enablePageCache")
		fn(t, e, e.steps(), path.Join(pod.dir, "log"))
	})
}

// Another mount saves the log between this one's look and its rename. It waits for this one's save, and both rows
// are there.
func TestASaveBetweenTheLookAndTheRenameStays(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
		done := make(chan error, 1)
		s.then("rename", func(string, string) error {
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

// The same row from both, as two programs that write "ok" each time: two are there.
func TestTheSameRowFromTwoMountsStandsTwice(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
		s.then("mark", func(string, string) error { return addRow(theirs, "ok\n") })
		require.NoError(t, addRow(e.local("log"), "ok\n"))
		assert.Equal(t, []string{"ok", "ok"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// This mount stands still between its look and its rename until the other one has taken over and saved. Its rename
// finds nothing, and its row comes behind theirs.
func TestASaveThatWasTakenOverStartsAgain(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
		var hidden atomic.Value
		s.then("rename", func(h, _ string) error { hidden.Store(h); return addRow(theirs, "theirs\n") })
		require.NoError(t, addRow(e.local("log"), "ours\n"))
		assert.Equal(t, []string{"theirs", "ours"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
		assert.Equal(t, 2, s.count("rename"))
		_, err := e.ext.Stat(tombOf(hidden.Load().(string)))
		assert.ErrorIs(t, err, os.ErrNotExist, "the tomb goes")
	})
}

// An older mount, which the quota refuses, deletes every hidden file of this name.
func TestASaveWhoseHiddenFileIsDeletedAtItsRenameLands(t *testing.T) {
	twoSizes(t, func(t *testing.T, e *openEnv, size int) {
		e.writeRemote("log", strings.Repeat("o", size)+"\n")
		s := e.steps()
		s.then("rename", func(h, _ string) error { return e.ext.Remove(h) })
		require.NoError(t, addRow(e.local("log"), "ours\n"))
		assert.Equal(t, []string{"ours"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// The rename has no answer. What became of it is found out, and the row stands once.
func TestARenameWithoutAnAnswer(t *testing.T) {
	landed := func(e *openEnv, h, name string) { require.NoError(e.t, e.ext.Rename(h, name)) }
	for what, c := range map[string]struct {
		then func(e *openEnv, theirs, h, name string)
		rows []string // nil: a conflict file
	}{
		"it ran":         {func(e *openEnv, _, h, name string) { landed(e, h, name) }, []string{"ours"}},
		"it did not run": {func(*openEnv, string, string, string) {}, []string{"ours"}},
		"it did not run, and a client without the mark saves": {func(e *openEnv, _, _, _ string) {
			e.replaceRemote("log", e.readRemote("log")+"theirs\n")
		}, []string{"theirs", "ours"}},
		"another mount took over": {func(e *openEnv, theirs, _, _ string) { require.NoError(e.t, addRow(theirs, "theirs\n")) }, []string{"theirs", "ours"}},
		"it ran, and another save after": {func(e *openEnv, theirs, h, name string) {
			landed(e, h, name)
			require.NoError(e.t, addRow(theirs, "theirs\n"))
		}, nil},
	} {
		// A namenode that stops closes the connection, and the client says EOF.
		for _, lost := range []error{errAway, io.EOF} {
			t.Run(fmt.Sprintf("%s, %v", what, lost), func(t *testing.T) {
				besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
					var hidden atomic.Value
					s.then("rename", func(h, name string) error { hidden.Store(h); c.then(e, theirs, h, name); return lost })
					err := addRow(e.local("log"), "ours\n")
					assert.Error(t, e.ext.Rename(hidden.Load().(string), e.remote("log")), "the rename arrives late and finds nothing")
					if c.rows == nil {
						assert.ErrorIs(t, err, syscall.ESTALE)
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
}

// markOf leaves a mark on the file name as a mount does that marked it and hangs, and returns its hidden file.
func (e *openEnv) markOf(name string, j int, id uint64) string {
	h := hiddenBeside(e.remote(name), fmt.Sprintf("%s %d %d", name, j, id)) // any name that the mounts hide
	e.writeRemote(path.Join(path.Dir(name), path.Base(h)), "a save that hangs\n")
	if j > maxMarks {
		return h
	}
	require.NoError(e.t, e.ext.CreateXAttr(e.remote(name), fmt.Sprintf("%s%d", markKey, j), mark{id, h}.String()))
	return h
}

func (e *openEnv) id(name string) uint64 {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	return fi.Sys().(*hdfs.FileStatus).GetFileId()
}

// A mount was killed after its mark. This one waits, takes over, and the other's rename could no longer run. A
// rename of the folder does not wait meanwhile. An append in place by a client without the mark does not make
// the mark void.
func TestAHolderThatHangsIsTakenOver(t *testing.T) {
	setForTest(t, &markWait, 5*time.Second)
	for _, appended := range []bool{false, true} {
		t.Run(fmt.Sprintf("appended=%v", appended), func(t *testing.T) {
			twoSizes(t, func(t *testing.T, e *openEnv, size int) {
				require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
				e.writeRemote("d/log", strings.Repeat("o", size)+"\n")
				s := e.steps()
				rows := []string{"ours"}
				var held atomic.Value
				s.then("mark", func(string, string) error {
					held.Store(e.markOf("d/log", 0, e.id("d/log")))
					if appended {
						e.appendExternal("d/log", "theirs\n")
					}
					return nil
				})
				if appended {
					rows = []string{"theirs", "ours"}
				}
				moved := make(chan bool, 1)
				s.then("read", func(string, string) error {
					go func() {
						time.Sleep(300 * time.Millisecond)
						assert.NoError(t, os.Mkdir(e.local("e"), 0755))
						assert.NoError(t, os.Rename(e.local("e"), e.local("e2")))
						moved <- true
					}()
					return nil
				})
				start := time.Now()
				require.NoError(t, addRow(e.local("d/log"), "ours\n"))
				assert.Greater(t, time.Since(start), markWait, "it waits for the holder")
				assert.Len(t, moved, 1, "a rename in the folder above ended before the save did")
				assert.Equal(t, rows, e.rows("d/log")[1:])
				h := held.Load().(string)
				_, err := e.ext.Stat(h)
				assert.ErrorIs(t, err, os.ErrNotExist, "the holder's file")
				_, err = e.ext.Stat(tombOf(h))
				assert.NoError(t, err, "its tomb")
			})
		})
	}
}

// A save that lost its turn marks first and then uploads. The folder is renamed here meanwhile, or the file goes to
// another folder, so nobody waits for the hidden file that the mark names: another mount marks, looks, and is about to
// rename. This save does not rename any more. It starts again, and takes over from the other one.
func TestARenameAfterTheMark(t *testing.T) {
	setForTest(t, &markWait, 2*time.Second)
	for _, c := range []struct{ what, from, to, log string }{
		{"of the folder", "d", "d2", "d2/log"},
		{"of the file to another folder", "d/log", "e/log", "e/log"},
	} {
		t.Run(c.what, func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
				require.NoError(t, e.ext.Mkdir(e.remote("e"), 0755))
				e.writeRemote("d/log", "old\n")
				saves := &cutSaves{}
				e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
				s := e.steps()
				s.then("mark", func(string, string) error { e.appendExternal("d/log", "theirs\n"); return nil })
				f := e.appender("d/log")
				e.add(f, "ours\n")
				var other atomic.Value
				cut := func(at string) error {
					if at != "write" || s.count("mark") < 2 || other.Load() != nil {
						return nil
					}
					assert.NoError(t, os.Rename(e.local(c.from), e.local(c.to)))
					connector := e.fs.getDFSConnector
					for j := 0; ; j++ {
						there, err := connector().Mark(e.remote(c.log), j)
						if assert.NoError(t, err); there == "" {
							other.Store(e.markOf(c.log, j, e.id(c.log)))
							return nil
						}
						if holder := parseMark(there).holder(e.remote(c.log), e.id(c.log)); holder != "" {
							_, err = connector().Stat(holder)
							assert.Equal(t, syscall.ENOENT, err, "no holder is there")
						}
					}
				}
				saves.cut.Store(&cut)
				require.NoError(t, f.Close())
				require.NotNil(t, other.Load())
				assert.Error(t, e.ext.Rename(other.Load().(string), e.remote(c.log)), "the other one was taken over")
				assert.Equal(t, "old\ntheirs\nours\n", e.readRemote(c.log))
			})
		})
	}
}

// Marks of savers with an older copy hold nobody up, also when they take every place that the file has: then the
// marks go on in a hidden file, and there too a save waits for a holder.
func TestMarksOfOlderVersions(t *testing.T) {
	setForTest(t, &markWait, 2*time.Second)
	for _, marks := range []int{3, maxMarks} {
		for _, held := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d marks, held after them=%v", marks, held), func(t *testing.T) {
				withOpenEnv(t, func(t *testing.T, e *openEnv) {
					e.writeRemote("log", "old\n")
					for j := range marks {
						require.NoError(t, e.ext.CreateXAttr(e.remote("log"), fmt.Sprintf("%s%d", markKey, j), mark{7, "/gone"}.String()))
					}
					holder := ""
					if held {
						on := "log"
						if marks == maxMarks {
							on = path.Base(moreMarks(e.remote("log"), e.id("log")))
							e.writeRemote(on, "")
						}
						holder = e.markOf("log", maxMarks+1, 0) // its file alone: HopsFS has no such place
						require.NoError(t, e.ext.CreateXAttr(e.remote(on), fmt.Sprintf("%s%d", markKey, marks%maxMarks), mark{e.id("log"), holder}.String()))
					}
					s := e.steps()
					require.NoError(t, addRow(e.local("log"), "ours\n"))
					if held {
						_, err := e.ext.Stat(tombOf(holder))
						assert.NoError(t, err, "the holder was waited for, and taken over")
					}
					assert.Equal(t, "old\nours\n", e.readRemote("log"))
					assert.Empty(t, e.conflictFiles("log"))
					require.NoError(t, addRow(e.local("log"), "next\n"))
					assert.Equal(t, 1, s.count("rename")-1, "the new version has no marks")
				})
			})
		}
	}
}

// fillMarks takes every place of the log with marks of saves that failed.
func (e *openEnv) fillMarks(on string, id uint64) {
	for j := range maxMarks {
		gone := e.remote(path.Base(hiddenBeside(e.remote("log"), fmt.Sprint("gone ", j))))
		require.NoError(e.t, e.ext.CreateXAttr(e.remote(on), fmt.Sprintf("%s%d", markKey, j), mark{id, gone}.String()))
	}
}

// Somebody who may write the log has set an attribute that names other files of the user who saves it. None of them
// moves, and nobody waits.
func TestAMarkThatNamesAnotherFileMovesNothing(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		hidden := path.Base(hiddenBeside(e.remote("log"), "of another folder"))
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		for _, name := range []string{"d/table.csv", "table.csv", "d/" + hidden} {
			e.writeRemote(name, name)
		}
		for i, named := range []string{e.remote("d/table.csv"), e.remote("table.csv"), e.remote("d"), e.remote("d/" + hidden),
			e.dir + "/d/../table.csv", "table.csv", ""} {
			log := fmt.Sprintf("log-%d", i)
			e.writeRemote(log, "old\n")
			require.NoError(t, e.ext.CreateXAttr(e.remote(log), markKey+"0", mark{e.id(log), named}.String()))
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

// All places of the log are taken, and the file with the further ones is older than what a listing deletes. A listing
// runs while this mount's mark stands there: after the look, or, as an older mount's can, before the mark is asked for
// once more. Another mount saves meanwhile, and both rows are there.
func TestAListingBesideAMarkInTheHiddenFile(t *testing.T) {
	for _, byAnOlderMount := range []bool{false, true} {
		t.Run(fmt.Sprintf("by an older mount=%v", byAnOlderMount), func(t *testing.T) {
			besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
				e.fillMarks("log", e.id("log"))
				more := moreMarks(e.remote("log"), e.id("log"))
				e.writeRemote(path.Base(more), "")
				old := time.Now().Add(-2 * hiddenUploadAge)
				require.NoError(t, e.ext.Chtimes(more, old, old))
				listed, err := e.fs.getDFSConnector().ReadDir(e.dir)
				require.NoError(t, err)

				var came atomic.Bool
				save := func() { // to its end: with a mark that holds, the other mount takes over after markWait
					came.Store(true)
					assert.NoError(t, addRow(theirs, "theirs\n"))
				}
				if byAnOlderMount {
					s.then("read more", func(string, string) error {
						assert.NoError(t, e.ext.Remove(more))
						save()
						return nil
					})
				} else {
					s.then("rename", func(string, string) error {
						e.fs.removeLeft(e.dir, listed, hiddenUploadChecks)
						now, err := e.fs.getDFSConnector().ReadDir(e.dir)
						assert.NoError(t, err)
						e.fs.removeLeft(e.dir, now, hiddenUploadChecks)
						save()
						return nil
					})
				}
				require.NoError(t, addRow(e.local("log"), "ours\n"))
				require.True(t, came.Load())
				assert.ElementsMatch(t, []string{"ours", "theirs"}, e.rows("log")[1:])
				assert.Empty(t, e.conflictFiles("log"))
			})
		})
	}
}

// anotherSaver makes the hidden file with the further places anew, with the mark of a save that has looked already and
// is about to rename. late is that rename.
func (e *openEnv) anotherSaver(more string, id uint64) (late func() error) {
	h := hiddenBeside(e.remote("log"), "another save")
	e.ext.Remove(more)
	e.writeRemote(path.Base(more), "")
	e.writeRemote(path.Base(h), "old\ntheirs\n")
	require.NoError(e.t, e.ext.CreateXAttr(e.remote(path.Base(more)), markKey+"0", mark{id, h}.String()))
	return func() error { return e.ext.Rename(h, e.remote("log")) }
}

// A listing deletes the hidden file with the further places while a save reads them, and another mount makes it anew
// and marks its first place: while this save waits for a holder there, between two places, and after its mark. This
// save finds the other one's mark, and takes over from it.
func TestTheHiddenFileIsMadeAnew(t *testing.T) {
	setForTest(t, &markWait, time.Second)
	for _, when := range []string{"in the wait", "between two places", "after the mark"} {
		t.Run(when, func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				e.writeRemote("log", "old\n")
				id, more := e.id("log"), moreMarks(e.remote("log"), e.id("log"))
				e.fillMarks("log", id)
				e.writeRemote(path.Base(more), "")
				first := hiddenBeside(e.remote("log"), "the first one there")
				if when != "after the mark" {
					require.NoError(e.t, e.ext.CreateXAttr(e.remote(path.Base(more)), markKey+"0", mark{id, first}.String()))
				}
				s := e.steps()
				var late atomic.Pointer[func() error]
				anew := func(string, string) error { fn := e.anotherSaver(more, id); late.Store(&fn); return nil }
				switch when {
				case "in the wait": // the first one is a mount that hangs
					e.writeRemote(path.Base(first), "old\nnever\n")
					s.then("tomb", anew)
				case "between two places": // the first one's hidden file is gone
					s.then("read more", func(string, string) error { s.then("mark", anew); return nil })
				case "after the mark":
					s.then("touch", func(string, string) error { s.then("stat", anew); return nil })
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
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeRemote("log", "old\n")
		e.writeRemote("table.csv", "a\n")
		s := e.steps()
		var once atomic.Bool
		s.then("rename", func(h, _ string) error {
			once.Store(true)
			require.NoError(e.t, e.ext.CreateXAttr(e.remote("log"), markKey+"0", mark{e.id("log"), h}.String()))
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
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeRemote("log", "old\n")
		e.fillMarks("log", e.id("log"))
		more := path.Base(moreMarks(e.remote("log"), e.id("log")))
		e.writeRemote(more, "")
		e.fillMarks(more, e.id("log"))
		assert.ErrorIs(t, addRow(e.local("log"), "ours\n"), syscall.ESTALE)
		assert.Equal(t, "old\n", e.readRemote("log"))
		made := e.conflictFiles("log")
		require.Len(t, made, 1)
		assert.Equal(t, "old\nours\n", e.readRemote(made[0]))
	})
}

// A save has lost its turn, so it marks first. Its uploads take longer than others wait, so another mount takes each
// one over whose mark stands while it runs. It ends all the same, or fails and is tried again. The next one uploads
// first, and lands.
func TestASaveWithSlowUploadsLands(t *testing.T) {
	setForTest(t, &mountAttempts, 3)
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("the upload fails=%v", fails), func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				e.writeRemote("log", "old\n")
				saves := &cutSaves{}
				e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
				s := e.steps()
				s.then("mark", func(string, string) error { e.appendExternal("log", "theirs\n"); return nil })
				var taken atomic.Int32
				cut := func(at string) error {
					for j := 0; at == "write" && j < maxMarks && taken.Load() < 5; j++ {
						there, err := saves.HdfsAccessor.Mark(e.remote("log"), j)
						if assert.NoError(t, err); there == "" {
							break
						}
						h := parseMark(there).hidden
						if e.ext.Rename(h, tombOf(h)) == nil {
							taken.Add(1)
							if fails {
								return syscall.EPROTO // of a datanode: the connection to the namenode stays
							}
						}
					}
					return nil
				}
				saves.cut.Store(&cut)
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
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				e.writeRemote("log", "old\n")
				var armed, away atomic.Bool
				e.swapConnector(func(real HdfsAccessor) HdfsAccessor { return awayAtJoin{real, &armed, &away} })
				s := e.steps()
				s.then("mark", func(string, string) error {
					e.replaceRemote("log", "old\n1\n")
					s.then("create", func(string, string) error {
						e.replaceRemote("log", "old\n1\n2\n")
						armed.Store(outage)
						if outage { // HopsFS is back when a save begins after that
							s.then("create", func(string, string) error { away.Store(false); return nil })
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
					assert.True(t, away.Load(), "the save came to the join")
					assert.Empty(t, e.conflictFiles("log"))
					away.Store(false)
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

// The look after the mark has no answer. The next attempt knows its own mark and does not wait for it.
func TestASaveDoesNotWaitForItself(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeRemote("log", "old\n")
		s := e.steps()
		var hidden atomic.Value
		s.then("mark", func(h, _ string) error {
			hidden.Store(h)
			s.then("stat", func(string, string) error { return errAway })
			return nil
		})
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours\n")
		start := time.Now()
		if f.Sync() != nil {
			require.NoError(t, f.Sync())
		}
		assert.Less(t, time.Since(start), markWait)
		assert.Equal(t, "old\nours\n", e.readRemote("log"))
		assert.GreaterOrEqual(t, s.count("mark"), 2)
		_, err := e.ext.Stat(hidden.Load().(string))
		assert.ErrorIs(t, err, os.ErrNotExist, "the first attempt's file")
	})
}

// HopsFS refuses to move the hidden file of a save that hangs, as in a sticky folder. A user who owns neither the folder
// nor the log cannot replace it either, so the save goes on. The owner of one of them can, so it fails as before.
func TestAHolderThatMayNotBeMoved(t *testing.T) {
	setForTest(t, &markWait, time.Second)
	for _, owner := range []string{"", "somebody else"} {
		t.Run(fmt.Sprintf("owned by %q", owner), func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				e.writeRemote("log", "old\n")
				s := e.steps()
				h := e.markOf("log", 0, e.id("log"))
				s.owner.Store(&owned{h, owner})
				s.then("tomb", func(string, string) error { return syscall.EPERM })
				f := e.appender("log")
				e.add(f, "ours\n")
				if owner == "" {
					assert.ErrorIs(t, f.Sync(), syscall.EPERM)
					assert.Equal(t, "old\n", e.readRemote("log"))
					require.NoError(t, e.ext.Remove(h))
				}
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
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeRemote("f", "old\n")
		s := e.steps()
		f := e.appender("f")
		require.NoError(t, e.ext.Chmod(e.remote("f"), 0444))
		_, err := f.WriteString("ours\n")
		require.NoError(t, err)
		require.NoError(t, f.Close())
		assert.Equal(t, "old\nours\n", e.readRemote("f"))
		assert.Equal(t, 1, s.count("mark"))
	})
}

// What HopsFS does with a mark: it refuses a second one, keeps it through an append, drops it with the file that is
// replaced, holds a long path, and has 32 places.
func TestHopsFSKeepsAMark(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		for _, size := range []int{100, 300_000} {
			name, long := fmt.Sprintf("v-%d", size), "9 /"+strings.Repeat("p", 8000)
			e.writeRemote(name, strings.Repeat("v", size))
			c := e.fs.getDFSConnector
			require.NoError(t, c().SetMark(e.remote(name), 0, long))
			assert.Equal(t, syscall.EEXIST, c().SetMark(e.remote(name), 0, "9 /other"))
			e.appendExternal(name, "row")
			there, err := c().Mark(e.remote(name), 0)
			require.NoError(t, err)
			assert.Equal(t, long, there)
			for j := 1; j < maxMarks; j++ {
				require.NoError(t, c().SetMark(e.remote(name), j, "9 /x"))
			}
			assert.Equal(t, syscall.ENOSPC, c().SetMark(e.remote(name), maxMarks, "9 /x"))
			e.replaceRemote(name, "new")
			there, err = c().Mark(e.remote(name), 0)
			require.NoError(t, err)
			assert.Empty(t, there)
			assert.Equal(t, syscall.ENOENT, c().SetMark(e.remote("none"), 0, "9 /x"))
			_, err = c().Mark(e.remote("none"), 0)
			assert.Equal(t, syscall.ENOENT, err)
		}
	})
}

// A save over a file costs one call more, and each upload has a hidden file of its own name.
func TestTheCallsOfASave(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeRemote("log", "old\n")
		s := e.steps()
		f := e.appender("log")
		for _, row := range []string{"1\n", "2\n"} {
			e.add(f, row)
			require.NoError(t, f.Sync())
		}
		require.NoError(t, f.Close())
		s.mutex.Lock()
		defer s.mutex.Unlock()
		delete(s.calls, "stat") // also of the program's own opens
		assert.Equal(t, map[string]int{"mark": 2, "rename": 2, "create": 2}, s.calls)
		require.Len(t, *s.hidden, 2)
		assert.NotEqual(t, (*s.hidden)[0], (*s.hidden)[1])
		for _, h := range *s.hidden {
			assert.Regexp(t, hiddenUploadName, h)
			assert.Regexp(t, hiddenUploadName, path.Base(tombOf("/d/"+h)))
			assert.False(t, strings.HasPrefix(path.Base(tombOf("/d/"+h)), hiddenPrefix("log")))
		}
	})
}

// Mounts add rows to one log as fast as they can, each row with an open and a close of its own. Every row that was
// saved stands there once. A save that lost its turn too often may end in a conflict file, and tells so.
func TestMountsSaveOneLog(t *testing.T) {
	bin := buildMountBinary(t)
	for _, c := range []struct{ mounts, each, told int }{{2, 60, 0}, {12, 5, 6}} {
		t.Run(fmt.Sprintf("%d mounts", c.mounts), func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				e.writeRemote("log", "old\n")
				pods := make([]string, c.mounts)
				for m := range pods {
					pods[m] = startMountProcess(t, bin, e.dir, nil, "-enablePageCache").dir
				}
				var told atomic.Int32
				var wg sync.WaitGroup
				start := time.Now()
				for m, dir := range pods {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := range c.each {
							if err := addRow(path.Join(dir, "log"), fmt.Sprintf("%d.%d\n", m, i)); err != nil {
								told.Add(1)
								t.Logf("row %d.%d: %v", m, i, err)
							}
						}
					}()
				}
				wg.Wait()
				t.Logf("%d saves in %v, %d were told of a conflict", c.mounts*c.each, time.Since(start), told.Load())
				assert.Empty(t, e.hidden(), "a save that lost its turn leaves nothing")
				n, missing := map[string]int{}, 0
				for _, row := range e.rows("log") {
					n[row]++
				}
				for m := range pods {
					for i := range c.each {
						row := fmt.Sprintf("%d.%d", m, i)
						assert.LessOrEqual(t, n[row], 1, "row %s", row)
						if n[row] == 0 {
							missing++
						}
					}
				}
				assert.EqualValues(t, told.Load(), missing, "every row that is not there was refused")
				assert.LessOrEqual(t, int(told.Load()), c.told)
			})
		})
	}
}
