// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of the project's quota on a kernel mount against a real HopsFS (NAMENODE_ADDRESS,
// HOPSFS_TEST_DIR). Each test mounts a folder of its own with a quota of its own, which takes a
// superuser: HOPSFS_TEST_DFSADMIN is the command that sets it, "hdfs dfsadmin" when unset.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type quotaEnv struct {
	t   *testing.T
	mnt string // the mount of dir
	dir string // this test's HopsFS folder, which has the quota
	fs  *FileSystem
	ext *hdfs.Client
}

func (e *quotaEnv) local(name string) string  { return path.Join(e.mnt, name) }
func (e *quotaEnv) remote(name string) string { return path.Join(e.dir, name) }

func dfsadmin(t *testing.T, args ...string) { startDfsadmin(t, args...)() }

func startDfsadmin(t *testing.T, args ...string) func() {
	return superuser(t, "HOPSFS_TEST_DFSADMIN", "dfsadmin", args...)
}

// superuser starts "hdfs <tool>" as HopsFS' superuser, by the command that the variable names when it is
// set, and gives the function that waits for its end.
func superuser(t *testing.T, variable, tool string, args ...string) func() {
	command := strings.Fields(os.Getenv(variable))
	if len(command) == 0 {
		command = []string{"hdfs", tool}
	}
	var out strings.Builder
	cmd := exec.Command(command[0], append(command[1:], args...)...)
	cmd.Stdout, cmd.Stderr = &out, &out
	require.NoError(t, cmd.Start())
	return func() { require.NoError(t, cmd.Wait(), "%v: %s", args, &out) }
}

func externalClient(t *testing.T) *hdfs.Client {
	require.NoError(t, InitConnectionUser())
	tlsEnabled, err := testTLSEnabled()
	require.NoError(t, err)
	acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(t, err)
	require.NoError(t, acc.EnsureConnected())
	return acc.(*HdfsAccessorImpl).MetadataClient
}

// withQuota mounts a new folder whose quota counts for the mount. prepare fills it and sets its quota
// once it is mounted, since a test mount creates a file of its own there first. The mount then forgets
// what it was told before, as if it had not asked yet.
func withQuota(t *testing.T, prepare func(e *quotaEnv), fn func(e *quotaEnv)) {
	base := strings.TrimSpace(os.Getenv("HOPSFS_TEST_DIR"))
	require.NotEmpty(t, base, "HOPSFS_TEST_DIR names a HopsFS directory below /Projects the test user may write")
	depth := QuotaFolderDepth
	t.Cleanup(func() { QuotaFolderDepth = depth })

	e := &quotaEnv{t: t, ext: externalClient(t), dir: path.Join(base, uniqueTestName("quota"))}
	QuotaFolderDepth = len(strings.Split(strings.Trim(e.dir, "/"), "/"))
	require.NoError(t, e.ext.Mkdir(e.dir, 0755))
	t.Cleanup(func() { e.ext.RemoveAll(e.dir) })
	withMountAndPrefixesFS(t, e.dir, false, []string{"*"}, func(mnt string, _ HdfsAccessor, fileSystem *FileSystem) {
		e.mnt, e.fs = mnt, fileSystem
		prepare(e)
		e.askAgain()
		fn(e)
	})
}

func (e *quotaEnv) put(name string, size int) {
	w, err := e.ext.Create(e.remote(name))
	require.NoError(e.t, err)
	_, err = w.Write([]byte(strings.Repeat("q", size)))
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

func (e *quotaEnv) usage() *hdfs.LastUpdatedContentSummary {
	u, err := e.ext.GetLastUpdatedContentSummary(e.dir)
	require.NoError(e.t, err)
	return u
}

// recorded waits until HopsFS has added at least bytes to the folder's used space. HopsFS counts
// what a folder had when its quota was set some time later, half a minute on a busy cluster.
func (e *quotaEnv) recorded(bytes int64) int64 {
	require.Eventually(e.t, func() bool { return e.usage().SpaceConsumed() >= bytes }, 2*time.Minute, 100*time.Millisecond)
	return e.usage().SpaceConsumed()
}

const (
	oldSize  = 2 << 20
	keepSize = 1 << 20

	blockSize = 128 << 20 // of HopsFS here: it holds one for each block of an upload
)

// nothingLeft gives the folder two files and a space quota of exactly what they use.
func nothingLeft(e *quotaEnv) {
	dfsadmin(e.t, "-setSpaceQuota", "1g", e.dir)
	e.put("old", oldSize)
	e.put("keep", keepSize)
	used := e.recorded(oldSize + keepSize)
	dfsadmin(e.t, "-setSpaceQuota", strconv.FormatInt(used, 10), e.dir)
}

// refused is a create the mount answers with EDQUOT, so it knows that nothing is left.
func (e *quotaEnv) refused() {
	_, err := os.OpenFile(e.local("new"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	require.ErrorIs(e.t, err, syscall.EDQUOT, "create with nothing left")
}

func statfs(t *testing.T, p string) syscall.Statfs_t {
	var st syscall.Statfs_t
	require.NoError(t, syscall.Statfs(p, &st))
	return st
}

func TestDfShowsTheQuota(t *testing.T) {
	const space, names = 1 << 30, 1000
	var used, count int64
	withQuota(t, func(e *quotaEnv) {
		dfsadmin(t, "-setSpaceQuota", strconv.Itoa(space), e.dir)
		dfsadmin(t, "-setQuota", strconv.Itoa(names), e.dir)
		e.put("keep", keepSize)
		used = e.recorded(keepSize)
		infos, err := e.ext.ReadDir(e.dir)
		require.NoError(t, err)
		count = int64(len(infos)) + 1 // the folder itself
		require.Eventually(t, func() bool { return e.usage().FileAndDirectoryCount() == count }, time.Minute, 100*time.Millisecond)
	}, func(e *quotaEnv) {
		st := statfs(t, e.mnt)
		assert.EqualValues(t, space, st.Blocks*uint64(st.Bsize), "size")
		assert.EqualValues(t, space-used, st.Bavail*uint64(st.Bsize), "free")
		assert.EqualValues(t, names, st.Files, "names")
		assert.EqualValues(t, names-count, st.Ffree, "names left")
	})
}

func TestDfHasNothingFreeAboveTheQuota(t *testing.T) {
	withQuota(t, func(e *quotaEnv) {
		dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
		e.put("keep", keepSize)
		e.recorded(keepSize)
		dfsadmin(t, "-setSpaceQuota", strconv.Itoa(keepSize/2), e.dir)
		dfsadmin(t, "-setQuota", "1", e.dir)
	}, func(e *quotaEnv) {
		st := statfs(t, e.mnt)
		assert.EqualValues(t, keepSize/2, st.Blocks*uint64(st.Bsize), "size")
		assert.Zero(t, st.Bfree)
		assert.Zero(t, st.Bavail)
		assert.EqualValues(t, 1, st.Files)
		assert.Zero(t, st.Ffree)
	})
}

func TestACreateWithNothingLeftIsEDQUOT(t *testing.T) {
	withQuota(t, nothingLeft, func(e *quotaEnv) {
		e.refused()
		_, err := e.ext.Stat(e.remote("new"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
}

func TestAnAppendWithNothingLeftIsEDQUOT(t *testing.T) {
	withQuota(t, nothingLeft, func(e *quotaEnv) {
		f, err := os.OpenFile(e.local("keep"), os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err, "the open passes")
		_, err = f.WriteString("more")
		assert.ErrorIs(t, err, syscall.EDQUOT)
		assert.NoError(t, f.Close())
		fi, err := e.ext.Stat(e.remote("keep"))
		require.NoError(t, err)
		assert.EqualValues(t, keepSize, fi.Size())
	})
}

func TestAFileCanBeEmptiedWithNothingLeft(t *testing.T) {
	withQuota(t, nothingLeft, func(e *quotaEnv) {
		e.refused()
		f, err := os.OpenFile(e.local("old"), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644) // : > old
		require.NoError(t, err)
		require.NoError(t, f.Close())
		require.Eventually(t, func() bool {
			fi, err := e.ext.Stat(e.remote("old"))
			return err == nil && fi.Size() == 0
		}, 30*time.Second, 100*time.Millisecond)
	})
}

func TestAWriteInsideTheLengthPassesWithNothingLeft(t *testing.T) {
	withQuota(t, nothingLeft, func(e *quotaEnv) {
		e.refused()
		f, err := os.OpenFile(e.local("keep"), os.O_WRONLY, 0)
		require.NoError(t, err)
		defer f.Close()
		_, err = f.WriteAt([]byte("inside"), 10)
		assert.NoError(t, err)
	})
}

func TestAReadThroughAnOpenForWritingPassesWithNothingLeft(t *testing.T) {
	withQuota(t, nothingLeft, func(e *quotaEnv) {
		e.refused()
		f, err := os.OpenFile(e.local("keep"), os.O_RDWR, 0) // open("r+")
		require.NoError(t, err)
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Len(t, b, keepSize)
		assert.NoError(t, f.Close())
	})
}

// HopsFS takes a delete, and the end of a file that got shorter, off the folder's used space some
// seconds later. A save in the next line passes all the same, and lands.
func TestASaveRightAfterSpaceWasFreedLands(t *testing.T) {
	for name, free := range map[string]func(e *quotaEnv) error{
		"rm":       func(e *quotaEnv) error { return os.Remove(e.local("big")) },
		"mv over":  func(e *quotaEnv) error { return os.Rename(e.local("keep"), e.local("big")) },
		"truncate": func(e *quotaEnv) error { return os.WriteFile(e.local("big"), nil, 0644) },
	} {
		t.Run(name, func(t *testing.T) {
			withQuota(t, func(e *quotaEnv) {
				dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
				e.put("big", blockSize)
				e.put("keep", keepSize)
				used := e.recorded(blockSize + keepSize)
				dfsadmin(t, "-setSpaceQuota", strconv.FormatInt(used, 10), e.dir)
			}, func(e *quotaEnv) {
				e.refused()
				require.NoError(t, free(e))
				saved := strings.Repeat("s", keepSize)
				require.NoError(t, os.WriteFile(e.local("new"), []byte(saved), 0644))
				b, err := e.ext.ReadFile(e.remote("new"))
				require.NoError(t, err)
				assert.True(t, saved == string(b))
			})
		})
	}
}

// A download is larger than what is left. The program hears it at the write that does not fit, and not
// after the whole of it.
func TestAFileThatDoesNotFitIsRefusedAtTheWrite(t *testing.T) {
	withQuota(t, func(e *quotaEnv) { dfsadmin(e.t, "-setSpaceQuota", strconv.Itoa(blockSize+blockSize/2), e.dir) }, func(e *quotaEnv) {
		f, err := os.Create(e.local("photo"))
		require.NoError(t, err)
		part, written := make([]byte, 1<<20), 0
		for err == nil && written < 2*blockSize {
			var n int
			n, err = f.Write(part)
			written += n
		}
		assert.ErrorIs(t, err, syscall.EDQUOT)
		assert.Equal(t, blockSize, written, "one block fits")
		require.NoError(t, f.Truncate(0))
		assert.NoError(t, f.Close())
	})
}

// awayQuota answers a question for the quota once it may.
type awayQuota struct {
	HdfsAccessor
	back chan struct{}
}

func (a awayQuota) Quota(p string) (DirQuota, error) {
	<-a.back
	return a.HdfsAccessor.Quota(p)
}

func TestAWriteDoesNotWaitForTheQuota(t *testing.T) {
	withQuota(t, func(e *quotaEnv) { dfsadmin(e.t, "-setSpaceQuota", "1g", e.dir) }, func(e *quotaEnv) {
		statfs(t, e.mnt)
		back := make(chan struct{})
		defer close(back)
		e.fs.hdfsAccessorsLock.Lock()
		e.fs.HdfsAccessors[0] = awayQuota{e.fs.HdfsAccessors[0], back}
		e.fs.hdfsAccessorsLock.Unlock()
		e.fs.quota.mu.Lock()
		e.fs.quota.till = time.Time{}
		e.fs.quota.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- os.WriteFile(e.local("f"), []byte(strings.Repeat("x", keepSize)), 0644) }()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Error("the write waits for the answer")
		}
	})
}

// The kept answer still has room when another client has taken it, so the mount lets the file in and
// HopsFS refuses its upload.
func TestAnUploadRefusedByTheQuotaIsEDQUOT(t *testing.T) {
	prepare := func(e *quotaEnv) { dfsadmin(t, "-setSpaceQuota", "1g", e.dir) }
	write := func(e *quotaEnv, name string) *os.File {
		statfs(t, e.mnt)
		dfsadmin(t, "-setSpaceQuota", "10m", e.dir)
		f, err := os.Create(e.local(name))
		require.NoError(t, err)
		_, err = f.WriteString(strings.Repeat("x", keepSize))
		require.NoError(t, err)
		return f
	}
	withQuota(t, prepare, func(e *quotaEnv) { assert.ErrorIs(t, write(e, "f").Close(), syscall.EDQUOT) })
}

// The program gets an error number. The mount's log has what the save needs and what is free, or that the
// project has too many files.
func TestARefusedSaveNamesItsSizeInTheLog(t *testing.T) {
	prepare := func(e *quotaEnv) {
		dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
		e.put("f", keepSize)
		e.recorded(keepSize)
	}
	refused := func(e *quotaEnv, limit ...string) string {
		statfs(t, e.mnt) // the mount still goes by this answer at the write
		dfsadmin(t, append(limit, e.dir)...)
		f, err := os.OpenFile(e.local("f"), os.O_WRONLY|os.O_TRUNC, 0)
		require.NoError(t, err)
		_, err = f.WriteString(strings.Repeat("x", keepSize))
		require.NoError(t, err)
		log := logtest.NewGlobal()
		defer logrus.StandardLogger().ReplaceHooks(logrus.LevelHooks{})
		require.ErrorIs(t, f.Close(), syscall.EDQUOT)
		var lines []string
		for _, entry := range log.AllEntries() {
			lines = append(lines, entry.Message)
		}
		return strings.Join(lines, "\n")
	}
	t.Run("bytes", func(t *testing.T) {
		withQuota(t, prepare, func(e *quotaEnv) {
			log, q := refused(e, "-setSpaceQuota", "10m"), e.fs.dirQuota()
			assert.Contains(t, log, fmt.Sprintf("this file of %d bytes: HopsFS counts whole blocks during a save, here %d bytes, and %d of %d are free", keepSize, blockSize*q.Replication, 10<<20-q.SpaceUsed, 10<<20))
		})
	})
	t.Run("files", func(t *testing.T) {
		withQuota(t, prepare, func(e *quotaEnv) {
			names := e.fs.dirQuota().Names
			log := refused(e, "-setQuota", strconv.FormatInt(names, 10))
			assert.Contains(t, log, fmt.Sprintf("it has %d files and folders of %d", names, names))
		})
	})
}

// A program writes a file anew, and the new version does not fit. The one on HopsFS stays whole, whether
// the new one is longer or shorter than it. Once there is room, the next try lands.
func TestARefusedRewriteLeavesTheFileOnHopsFS(t *testing.T) {
	for name, old := range map[string]int{"larger than what is left": 2 * blockSize, "smaller": keepSize} {
		t.Run(name, func(t *testing.T) {
			prepare := func(e *quotaEnv) {
				dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
				e.put("data", old)
				used := e.recorded(int64(old))
				dfsadmin(t, "-setSpaceQuota", strconv.FormatInt(used+blockSize+blockSize/2, 10), e.dir)
			}
			withQuota(t, prepare, func(e *quotaEnv) {
				rewrite := func() (int, error, error, error) {
					f, err := os.OpenFile(e.local("data"), os.O_WRONLY|os.O_TRUNC, 0)
					require.NoError(t, err)
					part, written := []byte(strings.Repeat("n", 1<<20)), 0
					for err == nil && written < 2*blockSize {
						var n int
						n, err = f.Write(part)
						written += n
					}
					synced := f.Sync()
					return written, err, synced, f.Close()
				}
				written, refused, synced, closed := rewrite()
				r, err := e.ext.Open(e.remote("data"))
				require.NoError(t, err)
				defer r.Close()
				assert.EqualValues(t, old, r.Stat().Size(), "on HopsFS")
				start := make([]byte, 1024)
				_, err = io.ReadFull(r, start)
				require.NoError(t, err)
				assert.Equal(t, strings.Repeat("q", 1024), string(start))
				assert.Equal(t, blockSize, written)
				assert.ErrorIs(t, refused, syscall.EDQUOT)
				assert.ErrorIs(t, synced, syscall.EDQUOT)
				assert.ErrorIs(t, closed, syscall.EDQUOT)

				dfsadmin(t, "-setSpaceQuota", "4g", e.dir)
				time.Sleep(quotaKept + time.Second)
				statfs(t, e.mnt)
				written, refused, synced, closed = rewrite()
				assert.NoError(t, refused)
				assert.NoError(t, synced)
				require.NoError(t, closed)
				fi, err := e.ext.Stat(e.remote("data"))
				require.NoError(t, err)
				assert.EqualValues(t, written, fi.Size())
			})
		})
	}
}

// A program replaces a small file again and again. That frees next to nothing, so a file that does not
// fit is refused at its write, and an upload that HopsFS refuses comes to its end.
func TestSmallFilesThatAreReplacedMakeNoRoom(t *testing.T) {
	withQuota(t, func(e *quotaEnv) { dfsadmin(e.t, "-setSpaceQuota", "1g", e.dir) }, func(e *quotaEnv) {
		statfs(t, e.mnt)
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				select {
				case <-stop:
					return
				case <-time.After(300 * time.Millisecond):
					os.WriteFile(e.local("metrics.tmp"), []byte("{}"), 0644)
					os.Rename(e.local("metrics.tmp"), e.local("metrics.json"))
				}
			}
		}()
		defer func() { close(stop); <-stopped }()
		time.Sleep(time.Second)

		dfsadmin(t, "-setSpaceQuota", "10m", e.dir) // the kept answer has room for the write
		f, err := os.Create(e.local("late"))
		require.NoError(t, err)
		_, err = f.WriteString(strings.Repeat("x", keepSize))
		require.NoError(t, err)
		start := time.Now()
		assert.ErrorIs(t, f.Sync(), syscall.EDQUOT)
		assert.Less(t, time.Since(start), 30*time.Second, "the refused upload")
		f.Close()

		require.Eventually(t, func() bool { // once the mount has asked again
			f, err := os.Create(e.local("large"))
			if err != nil {
				return false
			}
			defer f.Close()
			_, err = f.WriteString(strings.Repeat("x", keepSize))
			return err != nil && errors.Is(err, syscall.EDQUOT)
		}, quotaKeptFar+10*time.Second, 2*time.Second)
	})
}

// HopsFS refuses an upload at its second block. The first one does not stay, where the quota counts it
// and no listing shows it.
func TestARefusedUploadLeavesNoHiddenFile(t *testing.T) {
	withQuota(t, func(e *quotaEnv) { dfsadmin(e.t, "-setSpaceQuota", "1g", e.dir) }, func(e *quotaEnv) {
		statfs(t, e.mnt)
		dfsadmin(t, "-setSpaceQuota", strconv.Itoa(blockSize+blockSize/2), e.dir)
		f, err := os.Create(e.local("f"))
		require.NoError(t, err)
		part := make([]byte, 1<<20)
		for range 4 * blockSize >> 20 { // HopsFS counts a block a moment after it is written
			_, err = f.Write(part)
			require.NoError(t, err)
		}
		assert.ErrorIs(t, f.Sync(), syscall.EDQUOT)
		f.Close()
		infos, err := e.ext.ReadDir(e.dir)
		require.NoError(t, err)
		for _, fi := range infos {
			assert.False(t, strings.HasPrefix(fi.Name(), ".hopsfs-"), "%s, %d bytes", fi.Name(), fi.Size())
		}
	})
}

func TestAProjectWithoutAQuotaRefusesNothing(t *testing.T) {
	withQuota(t, func(e *quotaEnv) {}, func(e *quotaEnv) {
		var st syscall.Statfs_t
		require.NoError(t, syscall.Statfs(e.mnt, &st))
		space, err := e.fs.getDFSConnector().StatFs()
		require.NoError(t, err)
		assert.InDelta(t, float64(space.capacity), float64(st.Blocks*uint64(st.Bsize)), 1024)
		require.NoError(t, os.WriteFile(e.local("f"), []byte(strings.Repeat("x", keepSize)), 0644))
	})
}

// A program saves a file over itself again and again, and what is left has room for one upload. HopsFS
// still counts the copy before the last one then.
func TestSavesInTurnPassBesideTheQuota(t *testing.T) {
	withQuota(t, func(e *quotaEnv) {
		dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
		e.put("f", keepSize)
		used := e.recorded(keepSize)
		dfsadmin(t, "-setSpaceQuota", strconv.FormatInt(used+blockSize, 10), e.dir)
	}, func(e *quotaEnv) {
		for i := range 8 {
			content := strings.Repeat(strconv.Itoa(i), keepSize)
			require.NoError(t, os.WriteFile(e.local("f"), []byte(content), 0644), "save %d", i)
			b, err := e.ext.ReadFile(e.remote("f"))
			require.NoError(t, err)
			require.True(t, content == string(b), "save %d", i)
		}
	})
}

// A save that cannot fit is uploaded once, and not again and again beside what was freed.
func TestASaveThatCannotFitIsUploadedOnce(t *testing.T) {
	for name, flags := range map[string]int{"appended to": os.O_APPEND, "written anew": os.O_TRUNC} {
		t.Run(name, func(t *testing.T) { aSaveThatCannotFitIsUploadedOnce(t, flags) })
	}
}

func aSaveThatCannotFitIsUploadedOnce(t *testing.T, flags int) {
	withQuota(t, func(e *quotaEnv) { dfsadmin(t, "-setSpaceQuota", "1g", e.dir) }, func(e *quotaEnv) {
		statfs(t, e.mnt)
		e.put("small", keepSize)
		dfsadmin(t, "-setSpaceQuota", strconv.Itoa(blockSize/2), e.dir)
		e.fs.hdfsAccessorsLock.Lock()
		creates := &uploadHooks{HdfsAccessor: e.fs.HdfsAccessors[0]}
		e.fs.HdfsAccessors[0] = creates
		e.fs.hdfsAccessorsLock.Unlock()
		f, err := os.OpenFile(e.local("small"), os.O_WRONLY|flags, 0)
		require.NoError(t, err)
		_, err = f.WriteString(strings.Repeat("m", keepSize))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(e.local("other"), []byte("x"), 0644))
		require.NoError(t, os.Remove(e.local("other")))
		before := creates.creates.Load()
		assert.ErrorIs(t, f.Close(), syscall.EDQUOT)
		assert.EqualValues(t, 1, creates.creates.Load()-before, "uploads")
	})
}

// A log is written over the one of the run before, and the quota refuses one of its lines. The program goes
// on once there is room, or tries the line again. The log that it has written is saved. One with a gap,
// where a program wrote on behind the refused bytes, is not, and the older log stays.
func TestAProgramThatGoesOnAfterARefusedWriteIsSaved(t *testing.T) {
	for name, c := range map[string]struct {
		next string
		at   int64
		want string
	}{
		"goes on":          {"line 2\n", 7, "line 0\nline 2\n"},
		"goes on, shorter": {"2\n", 7, "line 0\n2\n"},
		"tries again":      {"line one\n", 7, "line 0\nline one\n"},
		"leaves a gap":     {"line 2\n", 16, ""},
	} {
		t.Run(name, func(t *testing.T) {
			withQuota(t, nothingLeft, func(e *quotaEnv) {
				old, err := e.ext.ReadFile(e.remote("keep"))
				require.NoError(t, err)
				used := e.usage().SpaceConsumed()
				dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
				e.askAgain()
				statfs(t, e.mnt) // there is room, for a minute
				// Started before the file is open: a child closes its own copy of the file, which saves it.
				full := startDfsadmin(t, "-setSpaceQuota", strconv.FormatInt(used-1, 10), e.dir)
				f, err := os.OpenFile(e.local("keep"), os.O_WRONLY|os.O_TRUNC, 0)
				require.NoError(t, err)
				defer f.Close()
				_, err = f.WriteString("line 0\n")
				require.NoError(t, err)
				full()
				e.askAgain()
				_, err = f.WriteString("line one\n")
				require.ErrorIs(t, err, syscall.EDQUOT)
				assert.ErrorIs(t, f.Sync(), syscall.EDQUOT, "with a line missing")

				dfsadmin(t, "-setSpaceQuota", "1g", e.dir)
				e.askAgain()
				_, err = f.WriteAt([]byte(c.next), c.at)
				require.NoError(t, err)
				want := c.want
				if want == "" {
					want = string(old)
					assert.ErrorIs(t, f.Sync(), syscall.EDQUOT)
				} else {
					assert.NoError(t, f.Sync())
				}
				f.Close()
				b, err := e.ext.ReadFile(e.remote("keep"))
				require.NoError(t, err)
				assert.True(t, want == string(b), "on HopsFS: %d bytes, first %.20q", len(b), b)
			})
		})
	}
}

// askAgain has the mount forget the quota it knows.
func (e *quotaEnv) askAgain() {
	e.fs.quota.mu.Lock()
	defer e.fs.quota.mu.Unlock()
	e.fs.quota.askedAt, e.fs.quota.till, e.fs.quota.freed, e.fs.quota.waited = time.Time{}, time.Time{}, nil, false
}
