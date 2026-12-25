// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of an fsync, on a kernel mount against a real HopsFS (NAMENODE_ADDRESS).

import (
	"fmt"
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
	} {
		for _, before := range []string{"", strings.Repeat("o", inBlocks) + "\n"} {
			t.Run(fmt.Sprintf("%s, %d bytes before", name, len(before)), func(t *testing.T) {
				withOpenEnv(t, func(t *testing.T, e *openEnv) {
					if before != "" {
						e.writeRemote("log", before)
					}
					pod := startMountProcess(t, bin, e.dir, nil, "-delaySyncUntilClose=false", "-enablePageCache")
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

// owe makes the pace owe about wait to the next fsync of a small file.
func (e *openEnv) owe(wait time.Duration) {
	p := &e.fs.fsyncPace
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.at, p.balance = e.fs.Clock.Now(), -int64(wait.Seconds()*float64(p.perSecond))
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
		assert.Greater(e.t, <-done, 3*time.Second)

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
		took, err = timed(small.Sync)
		close(held)
		require.NoError(e.t, err)
		assert.Less(e.t, took, 3*time.Second, "another file's fsync")
		require.NoError(e.t, <-large)
	})
}

// Two pods add rows to one log and call fsync after each. HopsFS has no compare-and-swap, so one save can
// take the place of a version that it has not seen. The pod whose saved row went with it is told, and
// every row is in the log or in its conflict file.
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
				split := e.conflictFiles("log")
				there := e.readRemote("log")
				for _, name := range split {
					there += e.readRemote(name)
				}
				told := 0
				for p := range pods {
					if errs[p] != nil {
						require.ErrorIs(t, errs[p], syscall.ESTALE, "pod %d", p)
						told++
					}
					for r := range wrote[p] {
						assert.Contains(t, there, fmt.Sprintf("pod %d row %d\n", p, r))
					}
				}
				assert.Equal(t, len(split), told, "each pod that was split off was told")
				t.Logf("MEASURED %s: rows %v of %d each, conflict files %d", c.name, wrote, c.rows, len(split))
			})
		})
	}
}
