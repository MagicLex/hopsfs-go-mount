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

// steps runs a function of the test right before the first mark or the first rename of a save here.
type steps struct {
	HdfsAccessor
	mutex  *sync.Mutex
	name   string // on HopsFS
	before map[string]func(hidden string) error
}

func (s steps) at(call, hidden string) error {
	s.mutex.Lock()
	fn := s.before[call]
	delete(s.before, call)
	s.mutex.Unlock()
	if fn == nil {
		return nil
	}
	return fn(hidden)
}

func (s steps) SetMark(p string, j int, value string) error {
	if err := s.at("mark", parseMark(value).hidden); err != nil {
		return err
	}
	return s.HdfsAccessor.SetMark(p, j, value)
}

func (s steps) Rename2(from, to string, options hdfs.RenameOptions) error {
	if to == s.name {
		if err := s.at("rename", from); err != nil {
			return err
		}
	}
	return s.HdfsAccessor.Rename2(from, to, options)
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
func besideAnother(t *testing.T, fn func(t *testing.T, e *wbEnv, before map[string]func(string) error, theirs string)) {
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
					s := steps{mutex: &sync.Mutex{}, name: e.remote("log"), before: map[string]func(string) error{}}
					e.swapConnector(func(real HdfsAccessor) HdfsAccessor { s.HdfsAccessor = real; return s })
					fn(t, e, s.before, theirs)
				})
			})
		}
	}
}

// Another mount saves the log between this one's look and its rename. It waits for this one's save.
func TestASaveBetweenTheLookAndTheRenameStays(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *wbEnv, before map[string]func(string) error, theirs string) {
		done := make(chan error, 1)
		before["rename"] = func(string) error {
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

// This mount stands still between its look and its rename until the other one has taken over and saved. The same row
// from both stands twice.
func TestASaveThatWasTakenOverStartsAgain(t *testing.T) {
	besideAnother(t, func(t *testing.T, e *wbEnv, before map[string]func(string) error, theirs string) {
		var hidden atomic.Value
		before["rename"] = func(h string) error { hidden.Store(h); return addRow(theirs, "ok\n") }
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
			besideAnother(t, func(t *testing.T, e *wbEnv, before map[string]func(string) error, theirs string) {
				var hidden atomic.Value
				before["rename"] = func(h string) error {
					hidden.Store(h)
					c.then(e, theirs, h)
					return &connectionFailure{sent: true, err: errors.New("the connection ended before the answer")}
				}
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
