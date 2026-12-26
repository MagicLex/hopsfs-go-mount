// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that a program here keeps open while another client saves it, on a kernel
// mount against a real HopsFS (NAMENODE_ADDRESS), with the page cache as in a pod and without.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// held runs fn for a file in HopsFS' database and one in blocks, with local copies and without, and with
// the page cache and without. An open asks HopsFS for another client's save after half a second in place
// of five.
func held(t *testing.T, fn func(t *testing.T, e *openEnv, size int)) {
	setForTest(t, &CacheAttrsTimeDuration, 500*time.Millisecond)
	eachKindOfFile(t, fn)
}

// twoSizes runs fn as in a pod, for a file in HopsFS' database and one in blocks.
func twoSizes(t *testing.T, fn func(t *testing.T, e *openEnv, size int)) {
	setForTest(t, &CacheAttrsTimeDuration, 500*time.Millisecond)
	for _, size := range []int{4096, inBlocks} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			withStagingCopies(t, true, func(t *testing.T, e *openEnv) { fn(t, e, size) })
		})
	}
}

// one runs fn once, as in a pod.
func one(t *testing.T, fn func(e *openEnv)) {
	setForTest(t, &CacheAttrsTimeDuration, 500*time.Millisecond)
	withStagingCopies(t, true, func(t *testing.T, e *openEnv) { fn(e) })
}

func (e *openEnv) appendExternal(name, content string) {
	w, err := e.ext.Append(e.remote(name))
	require.NoError(e.t, err)
	_, err = w.Write([]byte(content))
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

func (e *openEnv) conflictFiles(name string) []string {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	var out []string
	for _, fi := range infos {
		if strings.HasPrefix(fi.Name(), name+".conflict-") {
			out = append(out, fi.Name())
		}
	}
	return out
}

func (e *openEnv) appender(name string) *os.File {
	f, err := os.OpenFile(e.local(name), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
	require.NoError(e.t, err)
	return f
}

func (e *openEnv) add(f *os.File, row string) {
	_, err := f.WriteString(row)
	require.NoError(e.t, err)
}

// save has the file's rows uploaded while the program keeps it open, by the close of a second descriptor,
// as a child process gives it.
func (e *openEnv) save(f *os.File) error {
	second, err := syscall.Dup(int(f.Fd()))
	require.NoError(e.t, err)
	return syscall.Close(second)
}

// replaceRemote is another client's save: a new file under the name.
func (e *openEnv) replaceRemote(name, content string) {
	e.writeRemote(name+".new", content)
	require.NoError(e.t, e.ext.Rename(e.remote(name+".new"), e.remote(name)))
}

func anOpenAsksAgain() { time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond) }

// Two clients add rows of one width in turn while the program here keeps its file open. Every row
// stands once, whether the other client appends in place or saves the whole file anew.
func TestRowsOfTwoClientsBothStay(t *testing.T) {
	{
		for _, anew := range []bool{true, false} {
			t.Run(fmt.Sprintf("anew=%v", anew), func(t *testing.T) {
				held(t, func(t *testing.T, e *openEnv, size int) {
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
						require.NoError(t, e.save(f))
						want += theirs + ours
						same(t, want, e.readRemote("log"), fmt.Sprintf("the log after round %d", i))
					}
					require.NoError(t, f.Close())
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
	for _, changes := range []int32{1, joinsPerSave + 1, joinsPerSave + 2} {
		t.Run(fmt.Sprintf("changes=%d", changes), func(t *testing.T) {
			held(t, func(t *testing.T, e *openEnv, size int) {
				first := strings.Repeat("o", size) + "\n"
				e.writeRemote("log", first)
				f := e.appender("log")
				defer f.Close()
				e.add(f, "our row\n")
				var done atomic.Int32
				e.appendExternal("log", fmt.Sprintf("row %d\n", done.Add(1)))
				saves := &cutSaves{}
				e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
				change := func(at string) error { // the upload is whole and has no name yet
					if at == "closed" && done.Load() < changes {
						e.appendExternal("log", fmt.Sprintf("row %d\n", done.Add(1)))
					}
					return nil
				}
				saves.cut.Store(&change)
				err := e.save(f)
				saves.cut.Store(nil)
				theirs := first
				for i := int32(1); i <= changes; i++ {
					theirs += fmt.Sprintf("row %d\n", i)
				}
				if changes <= joinsPerSave+1 { // the first one stood there before the save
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
				assert.Error(t, e.save(f))
				assert.Equal(t, made, e.conflictFiles("log"))
				assert.True(t, strings.HasSuffix(e.readRemote(made[0]), "our row\nour second row\n"))
				same(t, theirs, e.readRemote("log"), "the log after the second row")
			})
		})
	}
}

// Any other change than an append against another client's save: both versions stay, and later saves of
// the same handle go to the same conflict file.
func TestAnEditAgainstAnotherClientsSaveKeepsBoth(t *testing.T) {
	for _, change := range []string{"edit", "edit and append", "truncate"} {
		t.Run(change, func(t *testing.T) {
			held(t, func(t *testing.T, e *openEnv, size int) {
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
					assert.Error(t, e.save(f))
					_, err = f.WriteAt([]byte{byte('0' + i)}, 0)
					require.NoError(t, err)
				}
				assert.Error(t, e.save(f))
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
	held(t, func(t *testing.T, e *openEnv, size int) {
		first := strings.Repeat("o", size)
		e.writeRemote("app.log", first)
		f := e.appender("app.log")
		defer f.Close()
		e.add(f, "our row\n")
		e.replaceRemote("app.log", first+"their row\n")
		anOpenAsksAgain()
		_, err := os.ReadFile(e.local("app.log"))
		require.NoError(t, err)
		e.add(f, "our last row\n")
		require.NoError(t, e.ext.Rename(e.remote("app.log"), e.remote("app.log.1")))
		assert.Error(t, f.Close())
		same(t, first+"their row\nour row\n", e.readRemote("app.log.1"), "the log that was moved")
		_, err = e.ext.Stat(e.remote("app.log"))
		assert.ErrorIs(t, err, os.ErrNotExist)
		made := e.conflictFiles("app.log")
		require.Len(t, made, 1)
		assert.True(t, strings.HasSuffix(e.readRemote(made[0]), "our row\nour last row\n"))
	})
}

func TestADeleteHereOfAJoinedLogLeavesNothing(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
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
		assert.Empty(t, e.onHopsFS())
	})
}

// A program appends to a log all day. Who opens it here later reads the colleague's rows, and ours that
// are not saved yet.
func TestAnOpenBesideAnAppenderReadsBothSidesRows(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
		want := strings.Repeat("o", size)
		e.writeRemote("log", want)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "saved\n")
		require.NoError(t, e.save(f))
		want += "saved\n"
		e.add(f, "not saved\n")
		e.appendExternal("log", "theirs\n")
		anOpenAsksAgain()
		got, err := os.ReadFile(e.local("log"))
		require.NoError(t, err)
		same(t, want+"theirs\nnot saved\n", string(got), "a later open")
		e.add(f, "last\n")
		require.NoError(t, f.Close())
		same(t, want+"theirs\nnot saved\nlast\n", e.readRemote("log"), "the log")
	})
}

// A program only reads a file, and a colleague saves it. The program keeps its file, and a later open
// gets the new one.
func TestAnOpenBesideAReaderGetsTheNewFile(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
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
	held(t, func(t *testing.T, e *openEnv, size int) {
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
		require.NoError(t, third.Close(), "a program that only read")
		assert.Error(t, e.save(f))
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
	one(t, func(e *openEnv) {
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

		e.replaceRemote("db", string(content))
		anOpenAsksAgain()
		_, err = os.ReadFile(e.local("db"))
		require.NoError(t, err)
		io.WriteString(in, "\n")
		_, err = stdout.Read(line)
		require.NoError(t, err)
		io.WriteString(in, "\n")
		program.Wait()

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
			held(t, func(t *testing.T, e *openEnv, size int) {
				old := strings.Repeat("o", size)
				e.writeRemote("f", old)
				f, err := os.OpenFile(e.local("f"), flags, 0)
				require.NoError(t, err)
				defer f.Close()
				_, err = f.WriteAt([]byte("SAVED"), 0)
				require.NoError(t, err)
				require.NoError(t, e.save(f))
				theirs := "SAVED" + old[5:] + "their row\n"
				e.appendExternal("f", "their row\n")
				anOpenAsksAgain()
				_, err = os.ReadFile(e.local("f"))
				require.NoError(t, err)
				_, err = f.WriteAt([]byte("AGAIN"), int64(size)-5)
				require.NoError(t, err)
				assert.Error(t, e.save(f))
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
	one(t, func(e *openEnv) {
		first := strings.Repeat("o", 6000)
		e.writeRemote("log", first)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.appendExternal("log", "their row\n")
		assert.Error(t, e.save(f))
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
			one(t, func(e *openEnv) {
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
				require.Error(t, e.save(f))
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

// A program appends to a file and changes it through a map of the same handle. The map's bytes come with
// the handle's O_APPEND flag, and are no rows.
func TestAMapsWriteIsNotJoined(t *testing.T) {
	one(t, func(e *openEnv) {
		old := strings.Repeat("o", 8192)
		e.writeRemote("f", old)
		f, err := os.OpenFile(e.local("f"), os.O_RDWR|os.O_APPEND, 0)
		require.NoError(t, err)
		defer f.Close()
		e.add(f, "our row\n")
		m, err := syscall.Mmap(int(f.Fd()), 0, 4096, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		require.NoError(t, err)
		copy(m, "MAP")
		require.NoError(t, syscall.Munmap(m))
		e.appendExternal("f", "their row\n")
		assert.Error(t, e.save(f))
		same(t, old+"their row\n", e.readRemote("f"), "their file")
		made := e.conflictFiles("f")
		require.Len(t, made, 1)
		same(t, "MAP"+old[3:]+"our row\n", e.readRemote(made[0]), "our version")
	})
}

// Our first row is on HopsFS. Another client saves from an older copy, which does not hold it. That row
// is in no other place, so the logs are not joined.
func TestARowThatWasSavedIsNeverLost(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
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

// Two clients make one new log at the same moment.
func TestANewLogOfTwoClientsHasBothRows(t *testing.T) {
	one(t, func(e *openEnv) {
		e.fs.RetryPolicy = &RetryPolicy{Clock: WallClock{}, MaxAttempts: 3, TimeLimit: time.Minute} // the open's writer has lost its file
		f := e.appender("log")
		defer f.Close()
		e.add(f, "our row\n")
		e.replaceRemote("log", "their row\n")
		require.NoError(t, f.Sync())
		assert.Equal(t, "their row\nour row\n", e.readRemote("log"))
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// lostSave loses the answer of the next save's rename. Then HopsFS is away, or a third client has saved
// the file at once.
type lostSave struct {
	HdfsAccessor
	armed, away *atomic.Bool
	notRun      bool // the request was lost, not the answer
	again       bool // the call that moves the hidden file away is sent twice
	after       func()
}

var errAway = errors.New("the connection ended before the answer")

func (l lostSave) RenameOnce(oldPath, newPath string) error {
	armed := l.armed.CompareAndSwap(true, false)
	if !armed || !l.notRun {
		if err := l.HdfsAccessor.RenameOnce(oldPath, newPath); err != nil || !armed {
			return err
		}
	}
	l.after()
	return errAway
}

// Rename2 moves a hidden file to its tomb. A second try of it finds nothing, when the first one ran.
func (l lostSave) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	if l.away.Load() {
		return errAway
	}
	if err := l.HdfsAccessor.Rename2(oldPath, newPath, options); err != nil || !l.again {
		return err
	}
	return syscall.ENOENT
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
	for _, lost := range []string{"answer", "request", "request, and the tomb's answer"} {
		for _, third := range []bool{false, true} {
			if lost != "answer" && third {
				continue // that is another client's save before ours
			}
			for _, opened := range []bool{false, true} {
				t.Run(fmt.Sprintf("lost %s/third client=%v opened between=%v", lost, third, opened), func(t *testing.T) {
					twoSizes(t, func(t *testing.T, e *openEnv, size int) {
						first := strings.Repeat("o", size) + "\n"
						e.writeRemote("log", first)
						var armed, away atomic.Bool
						theirs := first + "ours 1\ntheirs\n"
						e.swapConnector(func(real HdfsAccessor) HdfsAccessor {
							return lostSave{real, &armed, &away, lost != "answer", lost == "request, and the tomb's answer", func() {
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
						same(t, first+"ours 1\nours 2\n", e.readRemote("log"), "the log")
						assert.Empty(t, e.conflictFiles("log"))
					})
				})
			}
		}
	}
}

// awayAtJoin has HopsFS go away when a save fetches the other client's version, until away is taken back.
type awayAtJoin struct {
	HdfsAccessor
	armed, away *atomic.Bool
}

func (a awayAtJoin) OpenRead(p string) (ReadSeekCloser, error) {
	if a.armed.CompareAndSwap(true, false) {
		a.away.Store(true)
	}
	if a.away.Load() {
		return nil, errAway
	}
	return a.HdfsAccessor.OpenRead(p)
}

func (a awayAtJoin) Stat(p string) (Attrs, error) {
	if a.away.Load() {
		return Attrs{}, errAway
	}
	return a.HdfsAccessor.Stat(p)
}

// The answer of a pod's save is lost, and another client then appends to that very file, as the Java client
// does in place. The next save knows its own file by the id, and keeps the other client's rows.
func TestAnAppendToASaveWhoseAnswerIsLostStays(t *testing.T) {
	twoSizes(t, func(t *testing.T, e *openEnv, size int) {
		first := strings.Repeat("o", size) + "\n"
		e.writeRemote("log", first)
		var armed, away atomic.Bool
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor {
			return lostSave{real, &armed, &away, false, false, func() { away.Store(true) }}
		})
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours 1\n")
		armed.Store(true)
		require.Error(t, f.Sync())
		away.Store(false)
		e.appendExternal("log", "theirs\n")
		e.add(f, "ours 2\n")
		require.NoError(t, f.Sync())
		same(t, first+"ours 1\ntheirs\nours 2\n", e.readRemote("log"), "the log")
		assert.Empty(t, e.conflictFiles("log"))
	})
}

// A logger makes its file and starts a child process, which closes its copy of the empty file. Another client
// appends to it before the logger's first row.
func TestAnAppendToANewEmptyFileStays(t *testing.T) {
	one(t, func(e *openEnv) {
		f := e.appender("log")
		defer f.Close()
		require.NoError(e.t, e.save(f))
		e.appendExternal("log", "theirs\n")
		e.add(f, "ours\n")
		require.NoError(e.t, f.Sync())
		same(e.t, "theirs\nours\n", e.readRemote("log"), "the log")
		assert.Empty(e.t, e.conflictFiles("log"))
	})
}

// A program edits a file in place while another client moves it away, and gets a conflict file. The other
// client moves the file back. Every open here reads that one, and never the edited copy.
func TestAConflictLeavesNoCopyForTheNextOpen(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
		old := strings.Repeat("o", size)
		e.writeRemote("f", old)
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("edit"), 0)
		require.NoError(t, err)
		require.NoError(t, e.ext.Rename(e.remote("f"), e.remote("f.bak")))
		assert.ErrorIs(t, f.Close(), syscall.ESTALE)
		require.Len(t, e.conflictFiles("f"), 1)
		require.NoError(t, e.ext.Rename(e.remote("f.bak"), e.remote("f")))
		anOpenAsksAgain()
		b, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		same(t, old, string(b), "the file that came back")
	})
}

// A child process closes its copy of the file first, and hears of the conflict. The program that wrote hears
// of it at its own fsync and close too.
func TestEveryCloseOfAWriterTellsOfTheConflict(t *testing.T) {
	one(t, func(e *openEnv) {
		e.writeRemote("f", "old")
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(e.t, err)
		reader, err := os.Open(e.local("f"))
		require.NoError(e.t, err)
		_, err = f.WriteAt([]byte("edit"), 0)
		require.NoError(e.t, err)
		e.replaceRemote("f", "theirs")
		assert.ErrorIs(e.t, e.save(f), syscall.ESTALE, "the child's close")
		assert.NoError(e.t, reader.Close(), "a reader")
		assert.ErrorIs(e.t, f.Sync(), syscall.ESTALE)
		assert.ErrorIs(e.t, f.Close(), syscall.ESTALE)
		same(e.t, "theirs", e.readRemote("f"), "f")
	})
}

// The conflict ends with the last close. A later program that opens the other version and changes nothing
// hears of none, also where a stat has given that version to the node that had the conflict.
func TestAConflictEndsWithItsCopy(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
		e.writeRemote("f", strings.Repeat("o", size))
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("edit"), 0)
		require.NoError(t, err)
		theirs := strings.Repeat("t", size)
		e.replaceRemote("f", theirs)
		require.ErrorIs(t, f.Close(), syscall.ESTALE)

		time.Sleep(2 * CacheAttrsTimeDuration)
		_, err = os.Stat(e.local("f"))
		require.NoError(t, err)
		for _, flag := range []int{os.O_RDWR, os.O_RDONLY} {
			later, err := os.OpenFile(e.local("f"), flag, 0)
			require.NoError(t, err)
			assert.NoError(t, later.Sync(), "a later fsync, flag %d", flag)
			assert.NoError(t, later.Close(), "a later close, flag %d", flag)
		}
		got, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		same(t, theirs, string(got), "f here")
	})
}

func TestAnOutageKeepsTheJoinForTheNextSave(t *testing.T) {
	held(t, func(t *testing.T, e *openEnv, size int) {
		first := strings.Repeat("o", size) + "\n"
		e.writeRemote("log", first)
		var armed, away atomic.Bool
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor { return awayAtJoin{real, &armed, &away} })
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours\n")
		e.replaceRemote("log", first+"theirs\n")
		armed.Store(true)
		assert.Error(t, f.Sync())
		assert.True(t, away.Load(), "the save came to the join")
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
	held(t, func(t *testing.T, e *openEnv, size int) {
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
	held(t, func(t *testing.T, e *openEnv, size int) {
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
	held(t, func(t *testing.T, e *openEnv, size int) {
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
			withoutStagingCopies(t, false, func(t *testing.T, e *openEnv) {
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
