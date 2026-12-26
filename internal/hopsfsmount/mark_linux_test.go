// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of two saves of one file at the same moment (mark.go), on a kernel mount against a real
// HopsFS (NAMENODE_ADDRESS). The other mount is a process of its own.

import (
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

// steps runs a function of the test right before a call of the save, and counts the calls.
type steps struct {
	HdfsAccessor
	mutex  *sync.Mutex
	calls  map[string]int
	hidden *[]string // that were renamed over the name
	before map[string]func(hidden, name string) error
}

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
	s.at("read", "", p)
	return s.HdfsAccessor.Mark(p, j)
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
	s := steps{mutex: &sync.Mutex{}, calls: map[string]int{}, hidden: &[]string{}, before: map[string]func(string, string) error{}}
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
		s.before["rename"] = func(string, string) error {
			go func() { done <- addRow(theirs, "theirs\n") }()
			select {
			case err := <-done: // a mount without the mark is through by now
				done <- err
			case <-time.After(3 * time.Second):
			}
			return nil
		}
		require.NoError(t, addRow(e.local("log"), "ours\n"))
		require.NoError(t, <-done)
		assert.ElementsMatch(t, []string{"ours", "theirs"}, e.rows("log")[1:])
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// The same row from both, as two programs that write "ok" each time: two are there.
func TestTheSameRowFromTwoMountsStandsTwice(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
		s.before["mark"] = func(string, string) error { return addRow(theirs, "ok\n") }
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
		s.before["rename"] = func(h, _ string) error { hidden.Store(h); return addRow(theirs, "theirs\n") }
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
		s.before["rename"] = func(h, _ string) error { return e.ext.Remove(h) }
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
		t.Run(what, func(t *testing.T) {
			besideAnother(t, func(t *testing.T, e *openEnv, s steps, theirs string) {
				var hidden atomic.Value
				s.before["rename"] = func(h, name string) error { hidden.Store(h); c.then(e, theirs, h, name); return errAway }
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
				s.before["mark"] = func(string, string) error {
					held.Store(e.markOf("d/log", 0, e.id("d/log")))
					if appended {
						e.appendExternal("d/log", "theirs\n")
					}
					return nil
				}
				if appended {
					rows = []string{"theirs", "ours"}
				}
				moved := make(chan bool, 1)
				s.before["read"] = func(string, string) error {
					go func() {
						time.Sleep(300 * time.Millisecond)
						assert.NoError(t, os.Mkdir(e.local("e"), 0755))
						assert.NoError(t, os.Rename(e.local("e"), e.local("e2")))
						moved <- true
					}()
					return nil
				}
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

// A save that lost its turn marks first and then uploads. The folder is renamed here meanwhile, so its mark names a
// path that is gone, and another mount that waits takes it for ended: it marks, looks, and is about to rename. This
// save does not rename any more. It starts again, and takes over from the other one.
func TestARenameOfTheFolderAfterTheMark(t *testing.T) {
	setForTest(t, &markWait, 2*time.Second)
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		e.writeRemote("d/log", "old\n")
		saves := &cutSaves{}
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
		s := e.steps()
		s.before["mark"] = func(string, string) error { e.appendExternal("d/log", "theirs\n"); return nil }
		f := e.appender("d/log")
		e.add(f, "ours\n")
		var other atomic.Value
		cut := func(at string) error {
			if at != "write" || s.count("mark") < 2 || other.Load() != nil {
				return nil
			}
			assert.NoError(t, os.Rename(e.local("d"), e.local("d2")))
			c := e.fs.getDFSConnector
			for j := 0; ; j++ {
				there, err := c().Mark(e.remote("d2/log"), j)
				if assert.NoError(t, err); there == "" {
					other.Store(e.markOf("d2/log", j, e.id("d2/log")))
					return nil
				}
				_, err = c().Stat(parseMark(there).hidden)
				assert.Equal(t, syscall.ENOENT, err, "no holder is there")
			}
		}
		saves.cut.Store(&cut)
		require.NoError(t, f.Close())
		require.NotNil(t, other.Load())
		assert.Error(t, e.ext.Rename(other.Load().(string), e.remote("d2/log")), "the other one was taken over")
		assert.Equal(t, "old\ntheirs\nours\n", e.readRemote("d2/log"))
	})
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
							on = path.Base(moreMarks(e.remote("log"), e.id("log"), 1))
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
		assert.Equal(t, map[string]int{"mark": 2, "rename": 2}, s.calls)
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
