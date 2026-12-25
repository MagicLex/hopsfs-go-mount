// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// A save over a file that HopsFS has is refused, cut or killed halfway: the file keeps its old bytes.
// Against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR).

import (
	"errors"
	"fmt"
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

// cutSaves answers a call of an upload with an error, after HopsFS has the bytes of the calls before. It
// loses the answer of a rename that HopsFS has made.
type cutSaves struct {
	HdfsAccessor
	cut atomic.Pointer[func(call string) error] // call: "create", "write", "close", "closed" or "rename"
}

func (c *cutSaves) at(call string) error {
	if cut := c.cut.Load(); cut != nil {
		return (*cut)(call)
	}
	return nil
}

func (c *cutSaves) CreateFileWithGroup(p string, mode os.FileMode, overwrite bool, group string) (HdfsWriter, error) {
	if err := c.at("create"); err != nil {
		return nil, err
	}
	w, err := c.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
	if err != nil {
		return nil, err
	}
	return &cutWriter{HdfsWriter: w, saves: c}, nil
}

func (c *cutSaves) Rename2(from, to string, options hdfs.RenameOptions) error {
	if err := c.HdfsAccessor.Rename2(from, to, options); err != nil {
		return err
	}
	return c.at("rename")
}

type cutWriter struct {
	HdfsWriter
	saves *cutSaves
}

func (w *cutWriter) Write(b []byte) (int, error) {
	n, err := w.HdfsWriter.Write(b)
	if err == nil {
		err = w.saves.at("write")
	}
	return n, err
}

func (w *cutWriter) Close() error {
	if err := w.saves.at("close"); err != nil {
		w.HdfsWriter.Close()
		return err
	}
	if err := w.HdfsWriter.Close(); err != nil {
		return err
	}
	return w.saves.at("closed")
}

// withCutSaves runs fn once for each change and size, all in one mount and each in a folder of its own.
// A save gets three quick attempts.
func withCutSaves(t *testing.T, fn func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int)) {
	withOpenEnvFS(t, func(t *testing.T, e *openEnv, filesystem *FileSystem) {
		saves := &cutSaves{}
		filesystem.hdfsAccessorsLock.Lock()
		require.Len(t, filesystem.HdfsAccessors, 1)
		saves.HdfsAccessor = filesystem.HdfsAccessors[0]
		filesystem.HdfsAccessors[0] = saves
		filesystem.hdfsAccessorsLock.Unlock()
		filesystem.RetryPolicy = &RetryPolicy{Clock: WallClock{}, MaxAttempts: 3, TimeLimit: time.Minute}
		for name, begin := range changes {
			for _, size := range []int{4096, 100 * 1024} {
				t.Run(fmt.Sprintf("%s/size=%d", name, size), func(t *testing.T) {
					folder := fmt.Sprintf("%.6s-%d", name, size)
					require.NoError(t, e.ext.Mkdir(e.remote(folder), 0755))
					defer saves.cut.Store(nil)
					fn(t, &openEnv{t: t, mnt: e.local(folder), dir: e.remote(folder), ext: e.ext}, saves, begin, size)
				})
			}
		}
	})
}

// A change opens a file that is there and changes it. It gives the open file, not saved yet, and what it
// holds now.
type change func(t *testing.T, name, old string) (*os.File, string)

var changes = map[string]change{
	"written anew": func(t *testing.T, name, old string) (*os.File, string) {
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_TRUNC, 0)
		require.NoError(t, err)
		_, err = f.WriteString(strings.Repeat("n", len(old)))
		require.NoError(t, err)
		return f, strings.Repeat("n", len(old))
	},
	"appended to": func(t *testing.T, name, old string) (*os.File, string) {
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		_, err = f.WriteString("a row\n")
		require.NoError(t, err)
		return f, old + "a row\n"
	},
	"edited in place": func(t *testing.T, name, old string) (*os.File, string) {
		f, err := os.OpenFile(name, os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("edit"), 0)
		require.NoError(t, err)
		return f, "edit" + old[4:]
	},
}

func TestARefusedSaveLeavesTheOldFile(t *testing.T) {
	refusals := map[string]error{
		"quota":           syscall.EDQUOT,
		"no right":        syscall.EACCES,
		"lost connection": errors.New("write tcp: connection reset by peer"),
	}
	for _, call := range []string{"create", "write", "close"} {
		for refusal, answer := range refusals {
			t.Run(fmt.Sprintf("%s at the %s", refusal, call), func(t *testing.T) {
				withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
					old := strings.Repeat("o", size)
					e.writeRemote("f", old)
					f, whole := begin(t, e.local("f"), old)
					defer f.Close()
					refuse := func(at string) error {
						if at == call {
							return answer
						}
						return nil
					}
					saves.cut.Store(&refuse)
					assert.Error(t, f.Sync())
					assertBytes(t, old, e.readRemote("f"), "after the refused save")

					saves.cut.Store(nil)
					require.NoError(t, f.Sync())
					assertBytes(t, whole, e.readRemote("f"), "after the next save")
					assert.Len(t, e.onHopsFS(), 1, "files in the folder")
				})
			})
		}
	}
}

// What another client reads during a save is what a pod leaves that is killed there.
func TestDuringASaveOthersReadTheOldFile(t *testing.T) {
	for _, call := range []string{"write", "close"} {
		t.Run("before the "+call+" ends", func(t *testing.T) {
			withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
				old := strings.Repeat("o", size)
				e.writeRemote("f", old)
				f, whole := begin(t, e.local("f"), old)
				defer f.Close()
				var seen atomic.Pointer[string]
				look := func(at string) error {
					if at == call {
						b, err := e.ext.ReadFile(e.remote("f"))
						s := string(b)
						if err != nil {
							s = err.Error()
						}
						seen.Store(&s)
					}
					return nil
				}
				saves.cut.Store(&look)
				require.NoError(t, f.Sync())
				require.NotNil(t, seen.Load())
				assertBytes(t, old, *seen.Load(), "during the save")
				assertBytes(t, whole, e.readRemote("f"), "after the save")
			})
		})
	}
}

func TestASaveWhoseRenameIsNotAnsweredHasLanded(t *testing.T) {
	withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
		old := strings.Repeat("o", size)
		var renames atomic.Int32
		e.writeRemote("f", old)
		f, whole := begin(t, e.local("f"), old)
		defer f.Close()
		lose := func(at string) error {
			if at != "rename" {
				return nil
			}
			renames.Add(1)
			return errors.New("read tcp: connection reset by peer")
		}
		saves.cut.Store(&lose)
		require.NoError(t, f.Sync())
		assert.EqualValues(t, 1, renames.Load())
		assert.Equal(t, map[string]string{"f": whole}, e.onHopsFS())
	})
}

// setQuota gives the test's folder a storage quota. HOPSFS_TEST_DFSADMIN is the superuser's command for
// it, "hdfs dfsadmin" when unset.
func setQuota(t *testing.T, e *openEnv, size int64) {
	command := strings.Fields(os.Getenv("HOPSFS_TEST_DFSADMIN"))
	if len(command) == 0 {
		command = []string{"hdfs", "dfsadmin"}
	}
	out, err := exec.Command(command[0], append(command[1:], "-setSpaceQuota", fmt.Sprint(size), e.dir)...).CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func TestASaveOverTheQuotaLeavesTheOldFile(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		old := strings.Repeat("o", 1<<20)
		e.writeRemote("f", old)
		setQuota(t, e, 1<<20)
		f, err := os.OpenFile(e.local("f"), os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("new"), 0)
		require.NoError(t, err)
		assert.ErrorIs(t, f.Sync(), syscall.EDQUOT)
		assert.ErrorIs(t, f.Close(), syscall.EDQUOT)
		assertBytes(t, old, e.readRemote("f"), "after the refused save")
		infos, err := e.ext.ReadDir(e.dir)
		require.NoError(t, err)
		assert.Len(t, infos, 1)
	})
}

// hidden is the hidden files in the test's folder.
func (e *openEnv) hidden() (names []string) {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	for _, fi := range infos {
		if hiddenUploadName.MatchString(fi.Name()) {
			names = append(names, fi.Name())
		}
	}
	return names
}

// killedSave has a mount of its own save 400 MB over the file f, and kills it once HopsFS counts used
// bytes. notrunc: dd would save the empty file first, by the close of a copy of its descriptor.
func (e *openEnv) killedSave(bin string, used int64) {
	before := len(e.hidden())
	pod := startMountProcess(e.t, bin, e.dir, nil)
	write := exec.Command("dd", "if=/dev/zero", "of="+path.Join(pod.dir, "f"), "bs=1M", "count=400", "conv=notrunc")
	require.NoError(e.t, write.Start())
	require.Eventually(e.t, func() bool {
		usage, err := e.ext.GetContentSummary(e.dir)
		return err == nil && usage.SizeAfterReplication() >= used && len(e.hidden()) > before
	}, time.Minute, 5*time.Millisecond, "the upload")
	require.NoError(e.t, pod.cmd.Process.Kill())
	<-pod.done
	write.Wait()
	require.Len(e.t, e.hidden(), before+1, "killed during the upload")
}

// A mount is killed in the middle of a save, as with its pod.
func TestAMountThatIsKilledLeavesTheOldFile(t *testing.T) {
	bin := buildMountBinary(t)
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		old := strings.Repeat("o", 1<<20)
		e.writeRemote("f", old)
		e.killedSave(bin, 0)
		assertBytes(t, old, e.readRemote("f"), "after the kill")
		inAnotherPod, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		assertBytes(t, old, string(inAnotherPod), "in another pod")
	})
}

// A pod is killed in its save three times, and what it left uses up the quota. The next one's save lands.
func TestHiddenFilesOfKilledSavesDoNotUseUpTheQuota(t *testing.T) {
	bin := buildMountBinary(t)
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeRemote("f", strings.Repeat("o", 1<<20))
		for killed := range 3 {
			e.killedSave(bin, int64(killed+1)*100<<20)
		}
		usage, err := e.ext.GetContentSummary(e.dir)
		require.NoError(t, err)
		setQuota(t, e, usage.SizeAfterReplication()+1<<20)
		next := strings.Repeat("n", 1<<20) // in blocks: HopsFS keeps a small file in its database
		require.NoError(t, os.WriteFile(e.local("f"), []byte(next), 0644))
		assert.Empty(t, e.hidden())
		assertBytes(t, next, e.readRemote("f"), "the next save")
	})
}

// Another pod's save, or a listing, takes the hidden file of a save that runs for one that was left. The
// save is made again, and lands.
func TestASaveWhoseHiddenFileIsDeletedLands(t *testing.T) {
	for _, call := range []string{"write", "close", "closed"} {
		t.Run(call, func(t *testing.T) {
			withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
				old := strings.Repeat("o", size)
				e.writeRemote("f", old)
				f, whole := begin(t, e.local("f"), old)
				defer f.Close()
				var deletes atomic.Int32
				remove := func(at string) error {
					if at == call && deletes.Add(1) == 1 {
						for _, name := range e.hidden() {
							assert.NoError(t, e.ext.Remove(e.remote(name)))
						}
					}
					return nil
				}
				saves.cut.Store(&remove)
				require.NoError(t, f.Sync())
				assert.Greater(t, deletes.Load(), int32(1), "attempts")
				assert.Equal(t, map[string]string{"f": whole}, e.onHopsFS())
			})
		})
	}
}

// A log is rotated and begun anew while the save of the old one runs. Two files of one name are saved at
// once then. The new one's upload is whole and has no name yet when the old one takes its own. Each
// keeps its bytes.
func TestTwoFilesOfOneNameAreSavedAtOnce(t *testing.T) {
	withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
		old := strings.Repeat("o", size)
		e.writeRemote("log", old)
		first, whole := begin(t, e.local("log"), old)
		uploaded, landed, second := make(chan bool), make(chan bool), make(chan error, 1)
		wait := func(c chan bool, what string) {
			select {
			case <-c:
			case <-time.After(20 * time.Second):
				t.Error("no end of " + what)
			}
		}
		var uploads atomic.Int32
		rotate := func(at string) error {
			if at != "closed" {
				return nil
			}
			switch uploads.Add(1) {
			case 1: // of the old log
				assert.NoError(t, os.Rename(e.local("log"), e.local("log.1")))
				assert.NoError(t, os.WriteFile(e.local("log"), nil, 0644)) // its name on HopsFS: the next save has a hidden file
				f, err := os.OpenFile(e.local("log"), os.O_WRONLY, 0)
				if assert.NoError(t, err) {
					f.WriteString("new")
					go func() { second <- f.Close() }()
					wait(uploaded, "the new log's upload")
				}
			case 3: // of the new one, after that of the empty file
				close(uploaded)
				wait(landed, "the old log's save")
			}
			return nil
		}
		saves.cut.Store(&rotate)
		require.NoError(t, first.Close()) // the kernel lets no rename pass during an fsync
		close(landed)
		require.NoError(t, <-second)
		assert.Equal(t, map[string]string{"log": "new", "log.1": whole}, e.onHopsFS())
	})
}

// rm -r of a folder meets a save in it that takes longer than the delete waits. The folder goes, and the
// save ends.
func TestAFolderIsDeletedDuringASaveInIt(t *testing.T) {
	withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
		old := strings.Repeat("o", size)
		require.NoError(t, e.ext.Mkdir(e.remote("run"), 0755))
		e.writeRemote("run/checkpoint", old)
		f, _ := begin(t, e.local("run/checkpoint"), old)
		deleted := make(chan bool)
		var calls atomic.Int32
		remove := func(at string) error {
			if at == "write" && calls.Add(1) == 1 {
				out, err := exec.Command("rm", "-r", e.local("run")).CombinedOutput()
				assert.NoError(t, err, "%s", out)
				close(deleted)
			}
			return nil
		}
		saves.cut.Store(&remove)
		assert.NoError(t, f.Close())
		<-deleted
		assert.EqualValues(t, 1, calls.Load(), "writes of the upload")
		assert.Empty(t, e.onHopsFS())
	})
}

// A file is deleted while its save runs. The upload ends there, and leaves nothing.
func TestAFileDeletedDuringItsSaveEndsTheUpload(t *testing.T) {
	withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
		old := strings.Repeat("o", max(10*size, 1<<20)) // several writes
		e.writeRemote("f", old)
		f, _ := begin(t, e.local("f"), old)
		var calls atomic.Int32
		remove := func(at string) error {
			if at == "write" && calls.Add(1) == 1 {
				assert.NoError(t, os.Remove(e.local("f")))
			}
			return nil
		}
		saves.cut.Store(&remove)
		assert.NoError(t, f.Close())
		assert.EqualValues(t, 1, calls.Load(), "writes of the upload")
		assert.Empty(t, e.onHopsFS())
	})
}

// superuser runs "hdfs <tool>" as HopsFS' superuser, by the command that the variable names when it is set.
func superuser(t *testing.T, variable, tool string, args ...string) {
	command := strings.Fields(os.Getenv(variable))
	if len(command) == 0 {
		command = []string{"hdfs", tool}
	}
	out, err := exec.Command(command[0], append(command[1:], args...)...).CombinedOutput()
	require.NoError(t, err, "%v: %s", args, out)
}

// Another member of the project owns the file by the time that the save ends, and a listing here has said
// so. The save lands all the same, as this mount's user, who may not give a file away. It takes a
// superuser to make the other owner: HOPSFS_TEST_DFS is the command, "hdfs dfs" when unset.
func TestASaveLandsOverAFileOfAnotherOwner(t *testing.T) {
	withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
		old := strings.Repeat("o", size)
		e.writeRemote("f", old)
		f, whole := begin(t, e.local("f"), old)
		var calls atomic.Int32
		giveAway := func(at string) error {
			if at == "closed" && calls.Add(1) == 1 {
				superuser(t, "HOPSFS_TEST_DFS", "dfs", "-chown", "hdfs", e.remote("f"))
				assert.Equal(t, []string{"f"}, names(t, e.mnt))
			}
			return nil
		}
		saves.cut.Store(&giveAway)
		assert.NoError(t, f.Close())
		assert.EqualValues(t, 1, calls.Load(), "saves")
		assertBytes(t, whole, e.readRemote("f"), "after the save")
		assert.Equal(t, []string{"f"}, names(t, e.mnt))
	})
}

// A program writes a file that another client deletes. A second program's open does not find it, and does
// not take the first one's file out of its folder: there are never two files of one name here.
func TestAnOpenOfADeletedFileLeavesItToItsWriter(t *testing.T) {
	setForTest(t, &CacheAttrsTimeDuration, 500*time.Millisecond)
	for _, flags := range []int{os.O_RDONLY, os.O_RDWR} {
		t.Run(fmt.Sprintf("flags=%d", flags), func(t *testing.T) {
			eachKindOfFile(t, func(t *testing.T, e *openEnv, size int) {
				e.writeRemote("f", strings.Repeat("o", size))
				first, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
				require.NoError(t, err)
				defer first.Close()
				_, err = first.WriteString("first")
				require.NoError(t, err)
				require.NoError(t, e.ext.Remove(e.remote("f")))
				time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond)

				_, err = os.OpenFile(e.local("f"), flags, 0)
				assert.ErrorIs(t, err, os.ErrNotExist)
				if second, err := os.OpenFile(e.local("f"), flags|os.O_CREATE, 0644); err == nil {
					second.Close()
					assert.Fail(t, "a second file has the name of the one that is written")
				}
			})
		})
	}
}

// A program's file goes to another folder while its save runs. It lands there.
func TestAFileMovedToAnotherFolderDuringItsSaveLands(t *testing.T) {
	for _, call := range []string{"write", "closed"} {
		for _, folder := range []string{"", ", whose old folder is renamed", ", whose old folder is another now", ", whose old folder is deleted"} {
			t.Run("before the end of the "+call+folder, func(t *testing.T) {
				withCutSaves(t, func(t *testing.T, e *openEnv, saves *cutSaves, begin change, size int) {
					old := strings.Repeat("o", size)
					for _, dir := range []string{"a", "b"} {
						require.NoError(t, e.ext.Mkdir(e.remote(dir), 0755))
					}
					e.writeRemote("a/f", old)
					f, whole := begin(t, e.local("a/f"), old)
					var calls atomic.Int32
					move := func(at string) error {
						if at != call || calls.Add(1) > 1 {
							return nil
						}
						assert.NoError(t, os.Rename(e.local("a/f"), e.local("b/f")))
						switch folder {
						case ", whose old folder is renamed":
							assert.NoError(t, os.Rename(e.local("a"), e.local("c")))
						case ", whose old folder is another now":
							assert.NoError(t, os.Rename(e.local("a"), e.local("c")))
							assert.NoError(t, os.Mkdir(e.local("a"), 0755))
						case ", whose old folder is deleted":
							assert.NoError(t, os.Remove(e.local("a")))
						}
						return nil
					}
					saves.cut.Store(&move)
					require.NoError(t, f.Close())
					assertBytes(t, whole, e.readRemote("b/f"), "in the new folder")
					for _, dir := range []string{"a", "c"} {
						infos, err := e.ext.ReadDir(e.remote(dir))
						if err == nil {
							assert.Empty(t, infos, dir)
						}
					}
				})
			})
		}
	}
}

func names(t *testing.T, dir string) (names []string) {
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// Hidden files that killed mounts left, of a pod and of a sandbox.
func TestHiddenFilesOfKilledMounts(t *testing.T) {
	left := []string{".hopsfs-0123456789abcdef01234567-0123456789ab", ".hopsfs-0123456789abcdef01234567-01234567-89ab-cdef-0123-456789abcdef"}
	users := ".hopsfs-notes" // of a user
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		leave := func(folder string, age time.Duration, names ...string) {
			require.NoError(t, e.ext.Mkdir(e.remote(folder), 0755))
			for _, name := range names {
				p := path.Join(folder, name)
				e.writeRemote(p, "half")
				require.NoError(t, e.ext.Chtimes(e.remote(p), time.Now(), time.Now().Add(-age)))
			}
		}
		onHopsFS := func(folder string) int {
			infos, err := e.ext.ReadDir(e.remote(folder))
			require.NoError(t, err)
			return len(infos)
		}

		leave("young", 0, append(left, "f")...)
		assert.Equal(t, []string{"f"}, names(t, e.local("young")))
		require.NoError(t, os.Remove(e.local("young/f")))
		assert.ErrorIs(t, os.Remove(e.local("young")), syscall.ENOTEMPTY, "a pod may still write them")
		assert.Equal(t, 2, onHopsFS("young"))

		leave("hour", time.Hour, append(left, "f")...)
		assert.ErrorIs(t, os.Remove(e.local("hour")), syscall.ENOTEMPTY)
		assert.Equal(t, 3, onHopsFS("hour"), "f holds the folder")
		out, err := exec.Command("rm", "-r", e.local("hour")).CombinedOutput()
		assert.NoError(t, err, "%s", out)
		_, err = e.ext.Stat(e.remote("hour"))
		assert.ErrorIs(t, err, os.ErrNotExist)

		leave("listed", time.Hour, append(left, "f", users)...)
		assert.Equal(t, []string{users, "f"}, names(t, e.local("listed")))
		assert.Eventually(t, func() bool { return onHopsFS("listed") == 2 }, 10*time.Second, 50*time.Millisecond, "a listing deletes the old ones")

		// A slow upload of a living mount is old too, and still open.
		require.NoError(t, e.ext.Mkdir(e.remote("slow"), 0755))
		w, err := e.ext.Create(e.remote("slow/" + left[0]))
		require.NoError(t, err)
		require.NoError(t, e.ext.Chtimes(e.remote("slow/"+left[0]), time.Now(), time.Now().Add(-time.Hour)))
		assert.Empty(t, names(t, e.local("slow")))
		assert.ErrorIs(t, os.Remove(e.local("slow")), syscall.ENOTEMPTY)
		time.Sleep(time.Second)
		assert.Equal(t, 1, onHopsFS("slow"))
		require.NoError(t, w.Close())
	})
}

func assertBytes(t *testing.T, want, got, when string) {
	t.Helper()
	if want != got {
		t.Errorf("%s: %d bytes, first %.12q, and not %d, first %.12q", when, len(got), got, len(want), want)
	}
}
