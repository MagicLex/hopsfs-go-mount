// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of an fsync, on a kernel mount against a real HopsFS (NAMENODE_ADDRESS).

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// fsyncEnv runs fn as in a pod, with a pace.
func fsyncEnv(t *testing.T, perSecond int64, fn func(e *openEnv)) {
	setForTest(t, &FsyncPace, perSecond)
	one(t, fn)
}

// uploads counts the files that the mount saves from now on.
func (e *openEnv) uploads() *atomic.Int32 {
	n, saves := &atomic.Int32{}, &cutSaves{}
	e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
	count := func(at string) error {
		if at == "closed" {
			n.Add(1)
		}
		return nil
	}
	saves.cut.Store(&count)
	return n
}

// What a program was told is saved is there after its mount was killed.
func TestWhatAnFsyncSavedOutlivesTheMount(t *testing.T) {
	bin := buildMountBinary(t)
	for name, write := range map[string]func(t *testing.T, name string) *os.File{
		"fsync": func(t *testing.T, name string) *os.File {
			f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
			require.NoError(t, err)
			_, err = f.WriteString("a row\n")
			require.NoError(t, err)
			require.NoError(t, f.Sync())
			return f
		},
		"fdatasync": func(t *testing.T, name string) *os.File {
			f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
			require.NoError(t, err)
			_, err = f.WriteString("a row\n")
			require.NoError(t, err)
			require.NoError(t, unix.Fdatasync(int(f.Fd())))
			return f
		},
		"O_DSYNC": func(t *testing.T, name string) *os.File {
			f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE|unix.O_DSYNC, 0644)
			require.NoError(t, err)
			_, err = f.WriteString("a row\n")
			require.NoError(t, err)
			return f
		},
		"msync": func(t *testing.T, name string) *os.File {
			f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0644)
			require.NoError(t, err)
			end, err := f.Seek(0, io.SeekEnd)
			require.NoError(t, err)
			require.NoError(t, f.Truncate(end+6))
			m, err := unix.Mmap(int(f.Fd()), 0, int(end)+6, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
			require.NoError(t, err)
			defer unix.Munmap(m)
			copy(m[end:], "a row\n")
			require.NoError(t, unix.Msync(m, unix.MS_SYNC))
			return f
		},
	} {
		for _, before := range []string{"", strings.Repeat("o", inBlocks) + "\n"} {
			for _, pageCache := range []bool{true, false} { // the mount of a job has it, and that of a model deployment has not
				if name == "msync" && !pageCache {
					continue // the kernel maps no such file for writing
				}
				t.Run(fmt.Sprintf("%s, %d bytes before, page cache %v", name, len(before), pageCache), func(t *testing.T) {
					withOpenEnv(t, func(t *testing.T, e *openEnv) {
						if before != "" {
							e.writeRemote("log", before)
						}
						pod := startMountProcess(t, bin, e.dir, nil, "-delaySyncUntilClose=false", fmt.Sprintf("-enablePageCache=%v", pageCache))
						f := write(t, path.Join(pod.dir, "log"))
						require.NoError(t, pod.cmd.Process.Kill())
						<-pod.done
						f.Close()
						same(t, before+"a row\n", e.readRemote("log"), "the log")
					})
				})
			}
		}
	}
}

// Another client reads the new bytes right after the fsync, and the old file until then. A close with
// nothing new uploads nothing.
func TestAnFsyncIsSeenByOthersAndSavesOnce(t *testing.T) {
	fsyncEnv(t, 0, func(e *openEnv) {
		e.writeRemote("log", "old\n")
		n := e.uploads()
		f := e.appender("log")
		e.add(f, "one\n")
		assert.Equal(e.t, "old\n", e.readRemote("log"))
		require.NoError(e.t, f.Sync())
		assert.Equal(e.t, "old\none\n", e.readRemote("log"))
		require.NoError(e.t, f.Sync())
		assert.EqualValues(e.t, 1, n.Load(), "an fsync with nothing new")
		e.add(f, "two\n")
		require.NoError(e.t, f.Sync())
		require.NoError(e.t, f.Close())
		assert.EqualValues(e.t, 2, n.Load(), "a close after an fsync")
		assert.Equal(e.t, "old\none\ntwo\n", e.readRemote("log"))
	})
}

// A write to a file that was opened with O_SYNC or O_DSYNC saves the file once, however many requests the
// kernel makes of it, and the bytes are on HopsFS when it answers. Another program of the pod reads them.
func TestASyncWriteSavesOnce(t *testing.T) {
	large := strings.Repeat("n", 5<<20)
	for name, flag := range map[string]int{"O_SYNC": unix.O_SYNC, "O_DSYNC": unix.O_DSYNC} {
		for _, before := range []string{"", "old\n"} {
			for _, pageCache := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, %d bytes before, page cache %v", name, len(before), pageCache), func(t *testing.T) {
					setForTest(t, &FsyncPace, 0)
					withStagingCopies(t, pageCache, func(t *testing.T, e *openEnv) {
						if before != "" {
							e.writeRemote("f", before)
						}
						n := e.uploads()
						f, err := os.OpenFile(e.local("f"), os.O_RDWR|os.O_APPEND|os.O_CREATE|flag, 0644)
						require.NoError(e.t, err)
						defer f.Close()
						beside, err := os.Open(e.local("f"))
						require.NoError(e.t, err)
						defer beside.Close()
						want := before
						for i, more := range []string{large, "a row\n"} {
							wrote, err := unix.Write(int(f.Fd()), []byte(more))
							require.NoError(e.t, err)
							require.Equal(e.t, len(more), wrote)
							want += more
							assert.EqualValues(e.t, i+1, n.Load(), "saves")
							same(e.t, want, e.readRemote("f"), "on HopsFS")
							for who, h := range map[string]*os.File{"the writer": f, "a reader beside it": beside} {
								got, err := io.ReadAll(io.NewSectionReader(h, 0, int64(len(want))+1))
								require.NoError(e.t, err)
								same(e.t, want, string(got), who)
							}
						}
					})
				})
			}
		}
	}
}

// owe makes the pace owe about wait to the next fsync of a small file.
func (e *openEnv) owe(wait time.Duration) {
	p := &e.fs.fsyncPace
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.at, p.balance = e.fs.Clock.Now(), -int64(wait.Seconds()*float64(p.perSecond))
}

// counted is what the fsyncs since the last line in the log have done.
func (e *openEnv) counted() fsyncCount {
	e.fs.fsyncPace.mutex.Lock()
	defer e.fs.fsyncPace.mutex.Unlock()
	return e.fs.fsyncPace.count
}

func timed(fn func() error) (time.Duration, error) {
	start := time.Now()
	err := fn()
	return time.Since(start), err
}

// A log's fsync waits for the pace. A new file and one that is written anew cost the least, however large
// they are, and a close does not wait.
func TestTheCostOfAnFsync(t *testing.T) {
	fsyncEnv(t, 1<<20, func(e *openEnv) {
		large := strings.Repeat("o", 5<<20)
		again := func(f *os.File) int64 { // what the fsync takes from the balance
			e.owe(-10 * time.Second)
			require.NoError(e.t, f.Sync())
			p := &e.fs.fsyncPace
			p.mutex.Lock()
			defer p.mutex.Unlock()
			return 10*p.perSecond - p.balance
		}
		f, err := os.Create(e.local("f"))
		require.NoError(e.t, err)
		defer f.Close()
		_, err = f.WriteString(large)
		require.NoError(e.t, err)
		assert.EqualValues(e.t, fsyncLeastCost, again(f), "a new file")
		_, err = f.WriteString("a row\n")
		require.NoError(e.t, err)
		assert.EqualValues(e.t, len(large), again(f), "a row more")
		for range 1000 {
			_, err = f.WriteAt([]byte("page"), 0)
			require.NoError(e.t, err)
		}
		assert.EqualValues(e.t, len(large)+len("a row\n"), again(f), "one page, a thousand times")
		require.NoError(e.t, f.Truncate(0))
		_, err = f.WriteAt([]byte(large), 0)
		require.NoError(e.t, err)
		assert.EqualValues(e.t, fsyncLeastCost, again(f), "written anew")

		_, err = f.WriteString("last\n")
		require.NoError(e.t, err)
		e.owe(8 * time.Second)
		took, err := timed(func() error { return e.save(f) })
		require.NoError(e.t, err)
		assert.Less(e.t, took, 5*time.Second, "a close")
	})
}

// A signal that the program handles ends the wait. The fsync saves and says so.
func TestASignalDoesNotFailAnFsync(t *testing.T) {
	fsyncEnv(t, 1<<20, func(e *openEnv) {
		signals := make(chan os.Signal, 8)
		signal.Notify(signals, syscall.SIGUSR1)
		defer signal.Stop(signals)
		f := e.appender("log")
		defer f.Close()
		e.add(f, "a row\n")
		e.owe(9 * time.Second)
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		tid := unix.Gettid()
		go func() {
			time.Sleep(time.Second)
			unix.Tgkill(os.Getpid(), tid, unix.SIGUSR1)
		}()
		took, err := timed(func() error { return syscall.Fsync(int(f.Fd())) }) // os.File.Sync hides an EINTR
		require.NoError(e.t, err)
		assert.Less(e.t, took, 6*time.Second, "the wait has ended")
		assert.Greater(e.t, took, 500*time.Millisecond, "there was a wait")
		assert.Equal(e.t, "a row\n", e.readRemote("log"))
	})
}

// A program that is killed in its wait ends after one save.
func TestAProgramKilledInItsWaitEnds(t *testing.T) {
	fsyncEnv(t, 1<<20, func(e *openEnv) {
		e.writeLocal("log", "old\n")
		e.owe(9 * time.Second)
		dd := exec.Command("dd", "if=/dev/zero", "of="+e.local("log"), "bs=10", "count=1", "conv=notrunc,fsync")
		require.NoError(e.t, dd.Start())
		time.Sleep(time.Second)
		require.NoError(e.t, dd.Process.Kill())
		took, _ := timed(dd.Wait)
		assert.Less(e.t, took, 5*time.Second)
	})
}

// A log that was rotated away is not saved any more, so its fsync neither waits nor pays.
func TestAnFsyncOfAFileWithoutANameDoesNotWait(t *testing.T) {
	fsyncEnv(t, 1<<20, func(e *openEnv) {
		e.writeRemote("log", "old\n")
		f := e.appender("log")
		defer f.Close()
		e.add(f, "a row\n")
		require.NoError(e.t, os.Remove(e.local("log")))
		e.owe(9 * time.Second)
		took, err := timed(f.Sync)
		require.NoError(e.t, err)
		assert.Less(e.t, took, 2*time.Second)
		assert.Zero(e.t, e.counted().saves)
	})
}

// A save joins one version, and the next one is too large to be joined. The count of joins decides the pace on prod.
func TestTheCountOfJoinsIsTheirNumber(t *testing.T) {
	setForTest(t, &joinMaxBytes, 100)
	fsyncEnv(t, 0, func(e *openEnv) {
		e.writeRemote("log", "old\n")
		s := e.steps()
		s.then("mark", func(string, string) error {
			e.replaceRemote("log", "old\n1\n")
			s.then("create", func(string, string) error {
				e.replaceRemote("log", strings.Repeat("o", 200)+"\n")
				return nil
			})
			return nil
		})
		f := e.appender("log")
		defer f.Close()
		e.add(f, "ours\n")
		assert.ErrorIs(e.t, f.Sync(), syscall.ESTALE)
		assert.Len(e.t, e.conflictFiles("log"), 1)
		assert.Equal(e.t, 1, e.counted().joins)
	})
}

// The kernel holds the file while its fsync waits: another writer stands as long and no longer. Another
// file is not held up, not even by a save that hangs.
func TestWhoWaitsForAnFsync(t *testing.T) {
	fsyncEnv(t, 1<<20, func(e *openEnv) {
		f, second := e.appender("log"), e.appender("log")
		defer f.Close()
		defer second.Close()
		e.add(f, "a row\n")
		e.owe(4 * time.Second)
		done := make(chan time.Duration, 1)
		go func() { took, _ := timed(f.Sync); done <- took }()
		time.Sleep(500 * time.Millisecond)
		took, err := timed(func() error { _, err := second.WriteString("its row\n"); return err })
		require.NoError(e.t, err)
		assert.Less(e.t, took, 9*time.Second)
		waited := <-done
		assert.Greater(e.t, waited, 3*time.Second)
		assert.InDelta(e.t, waited.Seconds()-0.5, took.Seconds(), 1, "the fsync began 500 ms before the write")
		require.NoError(e.t, second.Sync())
		assert.Equal(e.t, "a row\nits row\n", e.readRemote("log"))

		saves, held := &cutSaves{}, make(chan struct{})
		e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
		var once atomic.Bool
		hang := func(at string) error {
			if at == "closed" && once.CompareAndSwap(false, true) {
				<-held
			}
			return nil
		}
		saves.cut.Store(&hang)
		e.owe(-10 * time.Second)
		e.add(f, "one more\n")
		large := make(chan error, 1)
		go func() { large <- f.Sync() }()
		require.Eventually(e.t, once.Load, 20*time.Second, 10*time.Millisecond)
		small := e.appender("small")
		defer small.Close()
		e.add(small, "a row\n")
		other := make(chan error, 1)
		go func() { other <- small.Sync() }()
		select {
		case err := <-other:
			assert.NoError(e.t, err)
		case <-time.After(3 * time.Second):
			e.t.Error("another file's fsync waits for the one that hangs")
			defer func() { <-other }()
		}
		close(held)
		require.NoError(e.t, <-large)
	})
}

// Two pods keep one log open, add rows to it and call fsync after each. Every row is in the log once (mark.go).
func TestTwoMountsFsyncOneLog(t *testing.T) {
	const pods = 2
	bin := buildMountBinary(t)
	for _, c := range []struct {
		name  string
		rows  int
		pause time.Duration
	}{{"as fast as they can", 60, 0}, {"a row a second", 45, time.Second}} {
		t.Run(c.name, func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) {
				e.writeRemote("log", "first\n")
				var all sync.WaitGroup
				errs, wrote := make([]error, pods), make([]int, pods)
				for p := range pods {
					pod := startMountProcess(t, bin, e.dir, nil, "-delaySyncUntilClose=false", "-fsyncPace=0", "-enablePageCache")
					all.Add(1)
					go func() {
						defer all.Done()
						f, err := os.OpenFile(path.Join(pod.dir, "log"), os.O_WRONLY|os.O_APPEND, 0)
						if err != nil {
							errs[p] = err
							return
						}
						for r := 0; r < c.rows && errs[p] == nil; r++ {
							if _, errs[p] = fmt.Fprintf(f, "pod %d row %d\n", p, r); errs[p] == nil {
								wrote[p]++
								errs[p] = f.Sync()
							}
							time.Sleep(c.pause)
						}
						if err := f.Close(); errs[p] == nil {
							errs[p] = err
						}
					}()
				}
				all.Wait()
				n := map[string]int{}
				for _, row := range e.rows("log") {
					n[row]++
				}
				for p := range pods {
					assert.NoError(t, errs[p], "pod %d", p)
					for r := range wrote[p] {
						assert.Equal(t, 1, n[fmt.Sprintf("pod %d row %d", p, r)], "pod %d row %d", p, r)
					}
				}
				assert.Empty(t, e.conflictFiles("log"))
				t.Logf("MEASURED %s: rows %v of %d each", c.name, wrote, c.rows)
			})
		})
	}
}

// The quota refuses the save of an fsync: the program hears it, and the old file stays. Each such fsync costs
// what it would have sent again, so a loop of them is paced.
func TestAnFsyncThatTheQuotaRefuses(t *testing.T) {
	fsyncEnv(t, 64<<10, func(e *openEnv) { // one save costs 640 KB of it at most, ten seconds' worth
		old := strings.Repeat("o", 2<<20)
		e.writeRemote("f", old)
		setQuota(e.t, e, 3<<20)
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(e.t, err)
		defer f.Close()
		left := func() int64 {
			p := &e.fs.fsyncPace
			p.mutex.Lock()
			defer p.mutex.Unlock()
			return p.balance
		}
		for i := range 2 {
			e.owe(-10 * time.Second)
			_, err = f.WriteAt([]byte("new"), 0)
			require.NoError(e.t, err)
			assert.ErrorIs(e.t, f.Sync(), syscall.EDQUOT, "fsync %d", i)
			assert.LessOrEqual(e.t, left(), int64(300<<10), "fsync %d is paid for", i)
		}
		same(e.t, old, e.readRemote("f"), "the file on HopsFS")
	})
}

// A program writes a file anew in place: after an fsync half way HopsFS has the half. One that writes to a second name
// and renames it leaves the old file whole until then.
func TestAnFsyncHalfWay(t *testing.T) {
	fsyncEnv(t, 0, func(e *openEnv) {
		old, half := strings.Repeat("o", inBlocks), strings.Repeat("n", inBlocks/2)
		e.writeRemote("f", old)
		tmp, err := os.Create(e.local("f.tmp"))
		require.NoError(e.t, err)
		e.add(tmp, half)
		require.NoError(e.t, tmp.Sync())
		same(e.t, old, e.readRemote("f"), "the old file")
		e.add(tmp, half)
		require.NoError(e.t, tmp.Sync())
		require.NoError(e.t, tmp.Close())
		require.NoError(e.t, os.Rename(e.local("f.tmp"), e.local("f")))
		same(e.t, half+half, e.readRemote("f"), "after the rename")

		f, err := os.OpenFile(e.local("f"), os.O_WRONLY|os.O_TRUNC, 0)
		require.NoError(e.t, err)
		e.add(f, half)
		require.NoError(e.t, f.Sync())
		same(e.t, half, e.readRemote("f"), "the half in place")
		require.NoError(e.t, f.Close())
	})
}

// The file or its folder gets another name, or the file is deleted, while an fsync waits for the pace or uploads.
func TestARenameOrADeleteDuringAnFsync(t *testing.T) {
	for _, waits := range []bool{true, false} {
		for what, c := range map[string]struct {
			change func(e *openEnv) error
			at     string // "": nowhere
		}{
			"rename":               {func(e *openEnv) error { return os.Rename(e.local("d/log"), e.local("d/log.1")) }, "d/log.1"},
			"rename of the folder": {func(e *openEnv) error { return os.Rename(e.local("d"), e.local("d2")) }, "d2/log"},
			"delete":               {func(e *openEnv) error { return os.Remove(e.local("d/log")) }, ""},
		} {
			t.Run(fmt.Sprintf("%s, in the wait=%v", what, waits), func(t *testing.T) {
				fsyncEnv(t, 1<<20, func(e *openEnv) {
					require.NoError(e.t, os.Mkdir(e.local("d"), 0755))
					e.writeLocal("d/log", "old\n")
					f, err := os.OpenFile(e.local("d/log"), os.O_WRONLY|os.O_APPEND, 0)
					require.NoError(e.t, err)
					e.add(f, "a row\n")
					changed, begun := make(chan error, 1), make(chan struct{})
					if waits {
						e.owe(3 * time.Second)
						time.AfterFunc(time.Second, func() { close(begun) })
					} else {
						e.owe(-10 * time.Second)
						saves := &cutSaves{}
						e.swapConnector(func(real HdfsAccessor) HdfsAccessor { saves.HdfsAccessor = real; return saves })
						var once atomic.Bool
						cut := func(at string) error {
							if at == "write" && once.CompareAndSwap(false, true) {
								close(begun)
								time.Sleep(time.Second)
							}
							return nil
						}
						saves.cut.Store(&cut)
					}
					var changeTook time.Duration
					go func() {
						<-begun
						var err error
						changeTook, err = timed(func() error { return c.change(e) })
						changed <- err
					}()
					took, err := timed(f.Sync)
					require.NoError(e.t, <-changed)
					if what == "rename of the folder" && waits {
						assert.Less(e.t, changeTook, time.Second, "the folder does not wait for the pace, which has 2 s left")
					}
					require.NoError(e.t, err)
					assert.Less(e.t, took, 15*time.Second)
					require.NoError(e.t, f.Close())
					if c.at != "" {
						assert.Equal(e.t, "old\na row\n", e.readRemote(c.at))
					}
					for _, dir := range []string{"d", "d2"} {
						infos, err := e.ext.ReadDir(e.remote(dir))
						if os.IsNotExist(err) {
							continue
						}
						require.NoError(e.t, err)
						for _, fi := range infos {
							assert.Equal(e.t, path.Base(c.at), fi.Name(), "in %s", dir)
						}
					}
				})
			})
		}
	}
}

// The mount is told to end while an fsync uploads. What the fsync answered is true: with an error the old file is
// whole, and with none the new one.
func TestASIGTERMDuringAnFsync(t *testing.T) {
	bin := buildMountBinary(t)
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		old, next := strings.Repeat("o", inBlocks), strings.Repeat("n", 60<<20)
		e.writeRemote("f", old)
		pod := startMountProcess(t, bin, e.dir, nil, "-delaySyncUntilClose=false", "-fsyncPace=0", "-enablePageCache")
		f, err := os.OpenFile(path.Join(pod.dir, "f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		_, err = f.WriteAt([]byte(next), 0)
		require.NoError(t, err)
		answer := make(chan error, 1)
		go func() { answer <- f.Sync() }()
		require.Eventually(t, func() bool { return len(e.hidden()) > 0 }, 20*time.Second, 5*time.Millisecond, "the upload")
		require.NoError(t, pod.cmd.Process.Signal(syscall.SIGTERM))
		err = <-answer
		<-pod.done
		if err == nil {
			same(t, next, e.readRemote("f"), "the new file")
		} else {
			same(t, old, e.readRemote("f"), "the old file")
		}
		t.Logf("the fsync said %v", err)
	})
}

// Four programs write their own parts of one file and call fsync after each piece, as a download in parts does.
func TestWritersOfOneFileThatFsync(t *testing.T) {
	const writers, pieces, piece = 4, 4, 256 << 10
	for _, pace := range []int64{0, 2 << 20} {
		t.Run(fmt.Sprintf("pace=%d", pace), func(t *testing.T) {
			fsyncEnv(t, pace, func(e *openEnv) {
				want := make([]byte, writers*pieces*piece)
				for i := range want {
					want[i] = byte('a' + i/piece%26)
				}
				var all sync.WaitGroup
				for w := range writers {
					f, err := os.OpenFile(e.local("f"), os.O_RDWR|os.O_CREATE, 0644)
					require.NoError(e.t, err)
					all.Add(1)
					go func() {
						defer all.Done()
						for n := range pieces {
							at := (w*pieces + n) * piece
							_, err := f.WriteAt(want[at:at+piece], int64(at))
							assert.NoError(e.t, err)
							assert.NoError(e.t, f.Sync(), "writer %d, piece %d", w, n)
						}
						assert.NoError(e.t, f.Close())
					}()
				}
				all.Wait()
				same(e.t, string(want), e.readRemote("f"), "the file")
				assert.Empty(e.t, e.conflictFiles("f"))
			})
		})
	}
}

// Another mount reads a log of 300 KB whole while each fsync here replaces it. What it gets is the log after one of the
// saves. A read that fails is counted: HopsFS deletes the old blocks at once, HABLE-488.
func TestAReaderBesideEachFsync(t *testing.T) {
	bin := buildMountBinary(t)
	fsyncEnv(t, 0, func(e *openEnv) {
		first := strings.Repeat("o", 300<<10) + "\n"
		e.writeRemote("log", first)
		pod := startMountProcess(e.t, bin, e.dir, nil, "-enablePageCache")
		var ended atomic.Bool
		reads, failed := 0, 0
		done := make(chan struct{})
		go func() {
			defer close(done)
			for !ended.Load() {
				b, err := os.ReadFile(path.Join(pod.dir, "log"))
				if reads++; err != nil {
					failed++
					continue
				}
				rows, whole := strings.CutPrefix(string(b), first)
				if assert.True(e.t, whole, "%d bytes", len(b)) {
					assert.Equal(e.t, strings.Repeat("a row\n", len(rows)/6), rows)
				}
			}
		}()
		f := e.appender("log")
		for range 20 {
			e.add(f, "a row\n")
			require.NoError(e.t, f.Sync())
		}
		require.NoError(e.t, f.Close())
		ended.Store(true)
		<-done
		e.t.Logf("MEASURED reads beside 20 saves: %d, failed %d", reads, failed)
		assert.Greater(e.t, reads, failed)
	})
}

// Readers beside a program that writes with O_DSYNC, on mounts without the page cache as in a model deployment. In
// its own pod a file that is open and one that is opened anew have each row at once, another pod has it when the
// write answers, and nobody reads anything but the rows in their order.
func TestReadersBesideASyncWriter(t *testing.T) {
	bin := buildMountBinary(t)
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		first := strings.Repeat("o", 300<<10) + "\n"
		e.writeRemote("log", first)
		pod := startMountProcess(t, bin, e.dir, nil, "-delaySyncUntilClose=false", "-fsyncPace=0", "-enablePageCache=false")
		other := startMountProcess(t, bin, e.dir, nil, "-enablePageCache=false")
		log := path.Join(pod.dir, "log")
		open, err := os.Open(log)
		require.NoError(t, err)
		defer open.Close()
		f, err := os.OpenFile(log, os.O_RDWR|os.O_APPEND|unix.O_DSYNC, 0)
		require.NoError(t, err)
		defer f.Close()

		row := func(i int) string { return fmt.Sprintf("row %d, %s\n", i, strings.Repeat("r", 5000)) }
		const rows = 20
		all := first
		for i := range rows {
			all += row(i)
		}
		kept := func(h *os.File) func() (string, error) {
			return func() (string, error) {
				b, err := io.ReadAll(io.NewSectionReader(h, 0, int64(len(all))+1))
				return string(b), err
			}
		}
		anew := func(name string) func() (string, error) {
			return func() (string, error) { b, err := os.ReadFile(name); return string(b), err }
		}
		readers := map[string]func() (string, error){"the writer": kept(f), "a file open beside it": kept(open), "a new open beside it": anew(log),
			"another pod": anew(path.Join(other.dir, "log"))}
		var ended atomic.Bool
		var done sync.WaitGroup
		for who, read := range readers {
			done.Add(1)
			go func() {
				defer done.Done()
				reads, failed := 0, 0
				for ; !ended.Load(); reads++ {
					got, err := read()
					if err != nil {
						failed++ // another pod's read of a file that is replaced meanwhile, HABLE-488
						continue
					}
					assert.True(t, len(got) >= len(first) && strings.HasPrefix(all, got), "%s: %d bytes", who, len(got))
				}
				t.Logf("MEASURED %s: %d reads, %d failed", who, reads, failed)
				assert.Greater(t, reads, failed, who)
				if who != "another pod" {
					assert.Zero(t, failed, who)
				}
			}()
		}
		want := first
		for i := range rows {
			_, err := f.WriteString(row(i))
			require.NoError(t, err)
			want += row(i)
			same(t, want, e.readRemote("log"), "on HopsFS")
			for who, read := range readers {
				if got, err := read(); who != "another pod" || err == nil {
					require.NoError(t, err, who)
					same(t, want, got, who)
				}
			}
		}
		ended.Store(true)
		done.Wait()
	})
}

// A program that writes with O_DSYNC has pages of the file, and a second one of its pod writes through a plain open,
// which goes past them on a mount without the page cache. The first one reads what the second one wrote, behind its
// own rows and over them, and its next save has the rows of both.
func TestAPlainWriterBesideASyncWriter(t *testing.T) {
	bin := buildMountBinary(t)
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		pod := startMountProcess(t, bin, e.dir, nil, "-delaySyncUntilClose=false", "-fsyncPace=0", "-enablePageCache=false")
		for name, before := range map[string]string{"new": "", "small": "old\n", "large": strings.Repeat("o", 300<<10) + "\n"} {
			t.Run(name, func(t *testing.T) {
				if before != "" {
					e.writeRemote(name, before)
				}
				log := path.Join(pod.dir, name)
				a, err := os.OpenFile(log, os.O_RDWR|os.O_APPEND|os.O_CREATE|unix.O_DSYNC, 0644)
				require.NoError(t, err)
				defer a.Close()
				b, err := os.OpenFile(log, os.O_RDWR, 0)
				require.NoError(t, err)
				defer b.Close()
				want := before
				sees := func(who string, h *os.File, when string) {
					got, err := io.ReadAll(io.NewSectionReader(h, 0, int64(len(want))+1))
					require.NoError(t, err, when)
					same(t, want, string(got), who+" "+when)
				}
				for i := range 5 {
					row := fmt.Sprintf("a%d\n", i)
					_, err = a.WriteString(row)
					require.NoError(t, err)
					want += row
					same(t, want, e.readRemote(name), "on HopsFS")
					sees("the O_DSYNC writer", a, "after its own row")
					row = fmt.Sprintf("b%d, %s\n", i, strings.Repeat("b", 3000))
					_, err = b.WriteAt([]byte(row), int64(len(want)))
					require.NoError(t, err)
					want += row
					sees("the O_DSYNC writer", a, "after a plain row behind its own")
					_, err = b.WriteAt([]byte{'A' + byte(i)}, 0)
					require.NoError(t, err)
					want = string('A'+rune(i)) + want[1:]
					sees("the O_DSYNC writer", a, "after a plain write over its first byte")
					sees("the plain writer", b, "after its own writes")
				}
				_, err = a.WriteString("last\n")
				require.NoError(t, err)
				want += "last\n"
				same(t, want, e.readRemote(name), "on HopsFS at the end")
			})
		}
	})
}
