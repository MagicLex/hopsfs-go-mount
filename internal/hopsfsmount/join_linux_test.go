// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that a program here keeps open while another client saves it, on a kernel
// mount with write-behind against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR).

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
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

// held runs fn with write-behind for a file in HopsFS' database and one in blocks, with local copies and
// without. An open asks HopsFS for another client's save after half a second in place of five.
func held(t *testing.T, fn func(t *testing.T, e *wbEnv, size int)) {
	asked, limit := CacheAttrsTimeDuration, StagingCacheMaxFileSize
	CacheAttrsTimeDuration = 500 * time.Millisecond
	t.Cleanup(func() { CacheAttrsTimeDuration, StagingCacheMaxFileSize = asked, limit })
	for _, size := range []int{4096, inBlocks} {
		for _, copies := range []bool{true, false} {
			t.Run(fmt.Sprintf("size=%d copies=%v", size, copies), func(t *testing.T) {
				StagingCacheMaxFileSize = 1
				if copies {
					StagingCacheMaxFileSize = limit
				}
				withWriteBehind(t, func(e *wbEnv) { fn(t, e, size) })
			})
		}
	}
}

func (e *wbEnv) appender(name string) *os.File {
	f, err := os.OpenFile(e.local(name), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
	require.NoError(e.t, err)
	return f
}

func (e *wbEnv) add(f *os.File, row string) {
	_, err := f.WriteString(row)
	require.NoError(e.t, err)
}

// save has the file's rows uploaded while the program keeps it open: by fsync, or by the close of a
// second descriptor, as a child process gives it.
func (e *wbEnv) save(f *os.File, fsync bool) {
	if fsync {
		require.NoError(e.t, f.Sync())
		return
	}
	second, err := syscall.Dup(int(f.Fd()))
	require.NoError(e.t, err)
	require.NoError(e.t, syscall.Close(second))
	e.landed()
}

// replaceRemote is another client's save: a new file under the name.
func (e *wbEnv) replaceRemote(name, content string) {
	e.writeRemote(name+".new", content)
	require.NoError(e.t, e.ext.Rename(e.remote(name+".new"), e.remote(name)))
}

func anOpenAsksAgain() { time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond) }

// Two clients add rows of one width in turn while the program here keeps its file open. Every row
// stands once, whether the other client appends in place or saves the whole file anew.
func TestRowsOfTwoClientsBothStay(t *testing.T) {
	for _, fsync := range []bool{true, false} {
		for _, anew := range []bool{true, false} {
			t.Run(fmt.Sprintf("fsync=%v anew=%v", fsync, anew), func(t *testing.T) {
				held(t, func(t *testing.T, e *wbEnv, size int) {
					want := strings.Repeat("o", size) + "\n"
					e.writeRemote("log", want)
					f := e.appender("log")
					defer f.Close()
					for i := 0; i < 4; i++ {
						theirs, ours := fmt.Sprintf("theirs %d\n", i), fmt.Sprintf("ours   %d\n", i)
						e.add(f, ours)
						if anew {
							e.replaceRemote("log", want+theirs)
						} else {
							e.appendExternal("log", theirs)
						}
						e.save(f, fsync)
						want += theirs + ours
						same(t, want, e.readRemote("log"), fmt.Sprintf("the log after round %d", i))
					}
					require.NoError(t, f.Close())
					e.landed()
					same(t, want, e.readRemote("log"), "the log at the end")
					assert.Empty(t, e.conflictFiles("log"))
				})
			})
		}
	}
}

// The file changes again and again right before the save takes its place. Up to joinsPerSave times the
// save starts again. After that our rows are in one conflict file, theirs in the log, and none in both.
func TestAFileThatChangesDuringTheJoin(t *testing.T) {
	setForTest(t, &joinsOfSmall, joinsPerSave)
	for _, changes := range []int32{1, joinsPerSave, joinsPerSave + 1} {
		t.Run(fmt.Sprintf("changes=%d", changes), func(t *testing.T) {
			held(t, func(t *testing.T, e *wbEnv, size int) {
				first := strings.Repeat("o", size) + "\n"
				e.writeRemote("log", first)
				f := e.appender("log")
				defer f.Close()
				e.add(f, "our row\n")
				var done atomic.Int32
				hook := func(stage, p string) {
					if stage == "before-publish" && p == e.remote("log") && done.Load() < changes {
						e.appendExternal("log", fmt.Sprintf("row %d\n", done.Add(1)))
					}
				}
				wbStageHook.Store(&hook)
				err := f.Sync()
				wbStageHook.Store(nil)
				theirs := first
				for i := int32(1); i <= changes; i++ {
					theirs += fmt.Sprintf("row %d\n", i)
				}
				if changes <= joinsPerSave {
					require.NoError(t, err)
					same(t, theirs+"our row\n", e.readRemote("log"), "the log")
					assert.Empty(t, e.conflictFiles("log"))
					return
				}
				require.Error(t, err)
				same(t, theirs, e.readRemote("log"), "the log")
				made := e.conflictFiles("log")
				require.Len(t, made, 1)
				assert.True(t, strings.HasSuffix(e.readRemote(made[0]), "our row\n"))
				// A later row goes to the same file, and to no other place.
				e.add(f, "our second row\n")
				assert.Error(t, f.Sync())
				assert.Equal(t, made, e.conflictFiles("log"))
				assert.True(t, strings.HasSuffix(e.readRemote(made[0]), "our row\nour second row\n"))
				same(t, theirs, e.readRemote("log"), "the log after the second row")
			})
		})
	}
}

// Two clients make one new log at the same moment.
func TestANewLogOfTwoClientsHasBothRows(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.writeRemote("log", "their row\n")
		require.NoError(t, f.Sync())
		assert.Equal(t, "their row\nour row\n", e.readRemote("log"))
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// Any other change than an append against another client's save: both versions stay, and later saves of
// the same handle go to the same conflict file.
func TestAnEditAgainstAnotherClientsSaveKeepsBoth(t *testing.T) {
	for _, change := range []string{"edit", "edit and append", "truncate"} {
		t.Run(change, func(t *testing.T) {
			held(t, func(t *testing.T, e *wbEnv, size int) {
				old, theirs := strings.Repeat("o", size), strings.Repeat("s", size+5)
				e.writeRemote("f", old)
				f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
				require.NoError(t, err)
				defer f.Close()
				ours := "NEW" + old[3:]
				if change == "truncate" {
					ours = old[:10]
					require.NoError(t, f.Truncate(10))
				} else {
					_, err = f.WriteAt([]byte("NEW"), 0)
					require.NoError(t, err)
				}
				if change == "edit and append" {
					a := e.appender("f")
					e.add(a, "row\n")
					defer a.Close()
					ours += "row\n"
				}
				e.replaceRemote("f", theirs)
				for i := 0; i < 10; i++ {
					assert.Error(t, f.Sync())
					_, err = f.WriteAt([]byte{byte('0' + i)}, 0)
					require.NoError(t, err)
				}
				assert.Error(t, f.Sync())
				same(t, theirs, e.readRemote("f"), "their file")
				made := e.conflictFiles("f")
				require.Len(t, made, 1)
				same(t, "9"+ours[1:], e.readRemote(made[0]), "our version")
			})
		})
	}
}

// A program holds rows that are not saved. A colleague saves the file, a second program opens it here,
// and the colleague moves it away. The rows are not lost, and the old name does not come back.
func TestRowsOfALogThatWasMovedAwayAreKept(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		first := strings.Repeat("o", size)
		e.writeRemote("app.log", first)
		f := e.appender("app.log")
		defer f.Close()
		e.add(f, "our row\n")
		e.replaceRemote("app.log", first+"their row\n")
		anOpenAsksAgain()
		_, err := os.ReadFile(e.local("app.log"))
		require.NoError(t, err)
		e.landed() // that program's close saved our row
		e.add(f, "our last row\n")
		require.NoError(t, e.ext.Rename(e.remote("app.log"), e.remote("app.log.1")))
		f.Close()
		assert.NotEmpty(t, e.drain())
		same(t, first+"their row\nour row\n", e.readRemote("app.log.1"), "the log that was moved")
		_, err = e.ext.Stat(e.remote("app.log"))
		assert.ErrorIs(t, err, os.ErrNotExist)
		made := e.conflictFiles("app.log")
		require.Len(t, made, 1)
		assert.True(t, strings.HasSuffix(e.readRemote(made[0]), "our row\nour last row\n"))
	})
}

func TestADeleteHereOfAJoinedLogLeavesNothing(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		e.writeRemote("log", strings.Repeat("o", size))
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.appendExternal("log", "their row\n")
		anOpenAsksAgain()
		_, err := os.ReadFile(e.local("log"))
		require.NoError(t, err)
		require.NoError(t, os.Remove(e.local("log")))
		require.NoError(t, f.Close())
		e.landed()
		assert.Empty(t, e.onHopsFS())
	})
}

// A program appends to a log all day. Who opens it here later reads the colleague's rows, and ours that
// are not saved yet.
func TestAnOpenBesideAnAppenderReadsBothSidesRows(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		want := strings.Repeat("o", size)
		e.writeRemote("log", want)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "saved\n")
		require.NoError(t, f.Sync())
		want += "saved\n"
		e.add(f, "not saved\n")
		e.appendExternal("log", "theirs\n")
		anOpenAsksAgain()
		got, err := os.ReadFile(e.local("log"))
		require.NoError(t, err)
		same(t, want+"theirs\nnot saved\n", string(got), "a later open")
		e.add(f, "last\n")
		require.NoError(t, f.Close())
		e.landed()
		same(t, want+"theirs\nnot saved\nlast\n", e.readRemote("log"), "the log")
	})
}

// A program only reads a file, and a colleague saves it. The program keeps its file, and a later open
// gets the new one.
func TestAnOpenBesideAReaderGetsTheNewFile(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		old, theirs := strings.Repeat("o", size), strings.Repeat("s", size+7)
		e.writeRemote("f", old)
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		_, err = io.ReadFull(f, make([]byte, 100))
		require.NoError(t, err)
		e.replaceRemote("f", theirs)
		anOpenAsksAgain()
		got, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		same(t, theirs, string(got), "a later open")
		rest, err := io.ReadAll(f)
		require.NoError(t, err)
		same(t, old[100:], string(rest), "the program that has the old file")
	})
}

// A reader is in the middle of a log that a program here appends to. A colleague writes the log anew and
// shorter. The reader ends with the file that it began, and the appended row is kept.
func TestAReaderBesideAnAppenderKeepsItsFile(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		old, theirs := strings.Repeat("o", size), strings.Repeat("s", size/2)
		e.writeRemote("log", old)
		r, err := os.Open(e.local("log"))
		require.NoError(t, err)
		defer r.Close()
		_, err = io.ReadFull(r, make([]byte, 100))
		require.NoError(t, err)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.replaceRemote("log", theirs)
		anOpenAsksAgain()
		third, err := os.Open(e.local("log"))
		require.NoError(t, err)
		third.Close()
		assert.Error(t, f.Sync())
		rest, err := io.ReadAll(r)
		require.NoError(t, err)
		same(t, old[100:]+"our row\n", string(rest), "the reader")
		same(t, theirs, e.readRemote("log"), "their log")
		made := e.conflictFiles("log")
		require.Len(t, made, 1)
		same(t, old+"our row\n", e.readRemote(made[0]), "our version")
	})
}

const holdDatabase = `
import sqlite3, sys
db = sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute("pragma locking_mode=exclusive"); db.execute("pragma journal_mode=memory")
db.execute("create table if not exists ours (n integer, t text)")
def fill():
    db.execute("begin"); db.executemany("insert into ours values (?, ?)", [(i, "x" * 50) for i in range(2000)]); db.execute("commit")
fill(); print("saved", flush=True); sys.stdin.readline()
try: fill(); print("written", flush=True)
except sqlite3.Error as e: print("refused:", e, flush=True)
sys.stdin.readline()
`

func databaseIsWhole(t *testing.T, content, table string) {
	p := t.TempDir() + "/db"
	require.NoError(t, os.WriteFile(p, []byte(content), 0600))
	out, err := exec.Command("python3", "-c", `import sqlite3, sys
db = sqlite3.connect(sys.argv[1]); print(db.execute("pragma integrity_check").fetchone()[0], db.execute("select count(*) from " + sys.argv[2]).fetchone()[0] > 0)`, p, table).CombinedOutput()
	require.NoError(t, err, string(out))
	assert.Equal(t, "ok True\n", string(out))
}

// SQLite holds a database open with nothing unsaved, and its pages in memory. A colleague saves another
// database under the name, a third program opens it here, and SQLite writes on. Two whole databases stay.
func TestADatabaseThatIsHeldOpenIsNeverMixed(t *testing.T) {
	asked := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = 500 * time.Millisecond
	t.Cleanup(func() { CacheAttrsTimeDuration = asked })
	withWriteBehind(t, func(e *wbEnv) {
		theirs := t.TempDir() + "/theirs"
		out, err := exec.Command("python3", "-c", `import sqlite3, sys
db = sqlite3.connect(sys.argv[1]); db.execute("create table theirs (n integer)"); db.executemany("insert into theirs values (?)", [(i,) for i in range(9000)]); db.commit()`, theirs).CombinedOutput()
		require.NoError(t, err, string(out))
		content, err := os.ReadFile(theirs)
		require.NoError(t, err)

		program := exec.Command("python3", "-c", holdDatabase, e.local("db"))
		in, err := program.StdinPipe()
		require.NoError(t, err)
		stdout, err := program.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, program.Start())
		defer program.Process.Kill()
		line := make([]byte, 200)
		n, err := stdout.Read(line)
		require.NoError(t, err)
		require.Equal(t, "saved\n", string(line[:n]))
		e.landed()

		e.replaceRemote("db", string(content))
		anOpenAsksAgain()
		_, err = os.ReadFile(e.local("db"))
		require.NoError(t, err)
		io.WriteString(in, "\n")
		_, err = stdout.Read(line)
		require.NoError(t, err)
		io.WriteString(in, "\n")
		program.Wait()
		e.drain()

		assert.True(t, string(content) == e.readRemote("db"), "their database is as they saved it")
		databaseIsWhole(t, e.readRemote("db"), "theirs")
		made := e.conflictFiles("db")
		require.Len(t, made, 1)
		databaseIsWhole(t, e.readRemote(made[0]), "ours")
	})
}

// The same with a file that the colleague only made longer, so that nothing but the way the program
// opened it tells that it may hold pages in its memory.
func TestAFileHeldForWritingInPlaceKeepsItsCopy(t *testing.T) {
	for name, flags := range map[string]int{"read and write": os.O_RDWR, "write": os.O_WRONLY} {
		t.Run(name, func(t *testing.T) {
			held(t, func(t *testing.T, e *wbEnv, size int) {
				old := strings.Repeat("o", size)
				e.writeRemote("f", old)
				f, err := os.OpenFile(e.local("f"), flags, 0)
				require.NoError(t, err)
				defer f.Close()
				_, err = f.WriteAt([]byte("SAVED"), 0)
				require.NoError(t, err)
				require.NoError(t, f.Sync())
				theirs := "SAVED" + old[5:] + "their row\n"
				e.appendExternal("f", "their row\n")
				anOpenAsksAgain()
				_, err = os.ReadFile(e.local("f"))
				require.NoError(t, err)
				_, err = f.WriteAt([]byte("AGAIN"), int64(size)-5)
				require.NoError(t, err)
				assert.Error(t, f.Sync())
				same(t, theirs, e.readRemote("f"), "their file")
				made := e.conflictFiles("f")
				require.Len(t, made, 1)
				same(t, "SAVED"+old[5:size-5]+"AGAIN", e.readRemote(made[0]), "our version")
			})
		})
	}
}

func TestALargeLogIsNotJoined(t *testing.T) {
	limit := joinMaxBytes
	joinMaxBytes = 5000
	t.Cleanup(func() { joinMaxBytes = limit })
	withWriteBehind(t, func(e *wbEnv) {
		first := strings.Repeat("o", 6000)
		e.writeRemote("log", first)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.appendExternal("log", "their row\n")
		assert.Error(t, f.Sync())
		same(t, first+"their row\n", e.readRemote("log"), "the log")
		made := e.conflictFiles("log")
		require.Len(t, made, 1)
		same(t, first+"our row\n", e.readRemote(made[0]), "our version")
	})
}

// In a table's folder a conflict file has a name that the readers of tables pass over.
func TestAConflictFileIsNoPartOfATable(t *testing.T) {
	for folder, hidden := range map[string]bool{"date=2026-12-25": true, "plain": false, "delta": true} {
		t.Run(folder, func(t *testing.T) {
			withWriteBehind(t, func(e *wbEnv) {
				require.NoError(t, e.ext.Mkdir(e.remote(folder), 0755))
				if folder == "delta" {
					require.NoError(t, e.ext.Mkdir(e.remote(folder+"/_delta_log"), 0755))
				}
				e.writeRemote(folder+"/part-0", "old")
				f, err := os.OpenFile(e.local(folder+"/part-0"), os.O_RDWR, 0)
				require.NoError(t, err)
				defer f.Close()
				_, err = f.WriteString("NEW")
				require.NoError(t, err)
				e.writeRemote("theirs", "theirs")
				require.NoError(t, e.ext.Rename(e.remote("theirs"), e.remote(folder+"/part-0")))
				require.Error(t, f.Sync())
				infos, err := e.ext.ReadDir(e.remote(folder))
				require.NoError(t, err)
				var names []string
				for _, fi := range infos {
					if strings.Contains(fi.Name(), ".conflict-") {
						names = append(names, fi.Name())
					}
				}
				require.Len(t, names, 1)
				assert.Equal(t, hidden, strings.HasPrefix(names[0], "_part-0.conflict-"), names[0])
			})
		})
	}
}

// Our first row is on HopsFS. Another client saves from an older copy, which does not hold it. That row
// is in no other place, so the logs are not joined.
func TestARowThatWasSavedIsNeverLost(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		first := strings.Repeat("o", size) + "\n"
		e.writeRemote("log", first)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "a\n")
		require.NoError(t, f.Sync())
		e.replaceRemote("log", first+"b\n")
		e.add(f, "c\n")
		assert.Error(t, f.Sync())
		same(t, first+"b\n", e.readRemote("log"), "their log")
		made := e.conflictFiles("log")
		require.Len(t, made, 1)
		same(t, first+"a\nc\n", e.readRemote(made[0]), "our version")
	})
}

// lostSave loses the answer of the next save's rename. Then HopsFS is away, or a third client has saved
// the file at once.
type lostSave struct {
	HdfsAccessor
	armed, away *atomic.Bool
	notRun      bool         // the request was lost, not the answer
	answer      error        // errAway, or what a second try of the rename answers
	tomb        *atomic.Bool // the answer to the call that moves the hidden file away is lost too, once
	after       func()
}

var errAway = &connectionFailure{sent: true, err: errors.New("the connection ended before the answer")}

func (l lostSave) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	if newPath == tombOf(oldPath) {
		if l.away.Load() {
			return errAway
		}
		if err := l.HdfsAccessor.Rename2(oldPath, newPath, options); err != nil || !l.tomb.CompareAndSwap(true, false) {
			return err
		}
		return errAway
	}
	armed := strings.HasPrefix(path.Base(oldPath), ".hopsfs-") && l.armed.CompareAndSwap(true, false)
	if !armed || !l.notRun {
		if err := l.HdfsAccessor.Rename2(oldPath, newPath, options); err != nil || !armed {
			return err
		}
	}
	l.after()
	return l.answer
}

func (l lostSave) Stat(p string) (Attrs, error) {
	if l.away.Load() {
		return Attrs{}, errAway
	}
	return l.HdfsAccessor.Stat(p)
}

func (l lostSave) OpenRead(p string) (ReadSeekCloser, error) {
	if l.away.Load() {
		return nil, errAway
	}
	return l.HdfsAccessor.OpenRead(p)
}

func TestASaveWhoseAnswerIsLostWritesNoRowTwice(t *testing.T) {
	for _, lost := range []string{"answer", "answer, tried again", "request", "request, and the tomb's answer"} {
		for _, isNew := range []bool{false, true} {
			if lost == "answer, tried again" && !isNew || lost == "request, and the tomb's answer" && isNew {
				continue // a rename over a file is sent once, and a new file has no mark and no tomb
			}
			for _, third := range []bool{false, true} {
				if strings.HasPrefix(lost, "request") && third {
					continue // that is another client's save before ours
				}
				for _, opened := range []bool{false, true} {
					t.Run(fmt.Sprintf("lost %s/new=%v third client=%v opened between=%v", lost, isNew, third, opened), func(t *testing.T) {
						held(t, func(t *testing.T, e *wbEnv, size int) {
							if isNew && size != 4096 {
								t.Skip("a new file has one size")
							}
							first := ""
							if !isNew {
								first = strings.Repeat("o", size) + "\n"
								e.writeRemote("log", first)
							}
							var answer error = errAway
							if lost == "answer, tried again" {
								answer = syscall.EEXIST
							}
							var armed, away, tomb atomic.Bool
							tomb.Store(lost == "request, and the tomb's answer")
							theirs := first + "ours 1\ntheirs\n"
							e.swapConnector(func(real HdfsAccessor) HdfsAccessor {
								return lostSave{real, &armed, &away, strings.HasPrefix(lost, "request"), answer, &tomb, func() {
									if third {
										e.replaceRemote("log", theirs)
									} else {
										away.Store(true)
									}
								}}
							})
							f := e.appender("log")
							defer f.Close()
							e.add(f, "ours 1\n")
							armed.Store(true)
							err := f.Sync()
							if !third {
								assert.Error(t, err)
							}
							away.Store(false)
							if opened {
								anOpenAsksAgain()
								os.ReadFile(e.local("log"))
							}
							e.add(f, "ours 2\n")
							f.Sync()
							err = f.Sync()
							if third {
								assert.Error(t, err)
								same(t, theirs, e.readRemote("log"), "their log")
								made := e.conflictFiles("log")
								require.Len(t, made, 1)
								same(t, first+"ours 1\nours 2\n", e.readRemote(made[0]), "our version")
								return
							}
							require.NoError(t, err)
							assert.False(t, tomb.Load(), "the tomb's answer was lost")
							same(t, first+"ours 1\nours 2\n", e.readRemote("log"), "the log")
							assert.Empty(t, e.conflictFiles("log"))
						})
					})
				}
			}
		}
	}
}

// awayAtJoin has HopsFS go away when a save fetches the other client's version.
type awayAtJoin struct {
	HdfsAccessor
	away *atomic.Bool
}

func (a awayAtJoin) OpenRead(p string) (ReadSeekCloser, error) {
	if a.away.Load() {
		return nil, errAway
	}
	return a.HdfsAccessor.OpenRead(p)
}

func TestAnOutageKeepsTheJoinForTheNextSave(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		first := strings.Repeat("o", size) + "\n"
		e.writeRemote("log", first)
		var away atomic.Bool
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor { return awayAtJoin{real, &away} })
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours\n")
		e.replaceRemote("log", first+"theirs\n")
		away.Store(true)
		assert.Error(t, f.Sync())
		assert.Empty(t, e.conflictFiles("log"))
		away.Store(false)
		require.NoError(t, f.Sync())
		same(t, first+"theirs\nours\n", e.readRemote("log"), "the log")
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// refusedConflict refuses the rename to a conflict file while it is armed.
type refusedConflict struct {
	HdfsAccessor
	armed *atomic.Bool
}

func (r refusedConflict) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	if r.armed.Load() && strings.Contains(newPath, ".conflict-") {
		return syscall.EACCES
	}
	return r.HdfsAccessor.Rename2(oldPath, newPath, options)
}

// The other client's version cannot be read, and HopsFS refuses the conflict file too. Once the version
// can be read, the rows go behind it.
func TestARefusedConflictFileKeepsTheJoin(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		first := strings.Repeat("o", size) + "\n"
		e.writeRemote("log", first)
		var armed atomic.Bool
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor { return refusedConflict{real, &armed} })
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours\n")
		e.writeRemote("theirs", first+"theirs\n")
		require.NoError(t, e.ext.Chmod(e.remote("theirs"), 0200))
		require.NoError(t, e.ext.Rename(e.remote("theirs"), e.remote("log")))
		armed.Store(true)
		assert.Error(t, f.Sync())
		armed.Store(false)
		assert.Empty(t, e.conflictFiles("log"))
		require.NoError(t, e.ext.Chmod(e.remote("log"), 0644))
		require.NoError(t, f.Sync())
		same(t, first+"theirs\nours\n", e.readRemote("log"), "the log")
		assert.Empty(t, e.conflictFiles("log"))
	})
}

func TestAVersionThatCannotBeReadIsAConflict(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		first := strings.Repeat("o", size)
		e.writeRemote("log", first)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.writeRemote("theirs", first+"their row\n")
		require.NoError(t, e.ext.Chmod(e.remote("theirs"), 0200))
		require.NoError(t, e.ext.Rename(e.remote("theirs"), e.remote("log")))
		assert.Error(t, f.Sync())
		made := e.conflictFiles("log")
		require.Len(t, made, 1)
		same(t, first+"our row\n", e.readRemote(made[0]), "our version")
	})
}

// Somebody has joined the two versions by hand in the conflict file. The program that still holds the
// file saves once more, and that work stays.
func TestAnEditedConflictFileStays(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		old := strings.Repeat("o", size)
		e.writeRemote("f", old)
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		_, err = f.WriteAt([]byte("ONE"), 0)
		require.NoError(t, err)
		e.replaceRemote("f", old+"theirs")
		require.Error(t, f.Sync())
		made := e.conflictFiles("f")
		require.Len(t, made, 1)
		e.replaceRemote(made[0], "joined by hand")
		_, err = f.WriteAt([]byte("TWO"), 0)
		require.NoError(t, err)
		require.Error(t, f.Sync())
		assert.Equal(t, "joined by hand", e.readRemote(made[0]))
		all := e.conflictFiles("f")
		require.Len(t, all, 2)
		for _, name := range all {
			if name != made[0] {
				same(t, "TWO"+old[3:], e.readRemote(name), "our version")
			}
		}
	})
}

// A program opened a large file to append, and another client replaced it before the first row. The row
// goes behind the new file when nobody else holds the old one here.
func TestAFirstAppendAfterAnotherClientsSave(t *testing.T) {
	for _, beside := range []bool{false, true} {
		t.Run(fmt.Sprintf("reader=%v", beside), func(t *testing.T) {
			withoutStagingCopies(t, false, func(t *testing.T, e *wbEnv) {
				if e.fs.WB == nil {
					t.Skip("the save without write-behind has no check")
				}
				e.writeRemote("log", strings.Repeat("o", inBlocks))
				if beside {
					r, err := os.Open(e.local("log"))
					require.NoError(t, err)
					defer r.Close()
				}
				f := e.appender("log")
				defer f.Close()
				theirs := strings.Repeat("s", inBlocks+9)
				e.replaceRemote("log", theirs)
				_, err := f.WriteString("our row\n")
				if beside {
					assert.ErrorIs(t, err, syscall.ESTALE)
					same(t, theirs, e.readRemote("log"), "their log")
					return
				}
				require.NoError(t, err)
				require.NoError(t, f.Sync())
				same(t, theirs+"our row\n", e.readRemote("log"), "the log")
			})
		})
	}
}
