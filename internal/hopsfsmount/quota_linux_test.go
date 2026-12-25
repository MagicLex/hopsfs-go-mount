// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of the project's quota on a kernel mount against a real HopsFS (NAMENODE_ADDRESS,
// HOPSFS_TEST_DIR). Each test mounts a folder of its own with a quota of its own, which takes a
// superuser: HOPSFS_TEST_DFSADMIN is the command that sets it, "hdfs dfsadmin" when unset.

import (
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

func dfsadmin(t *testing.T, args ...string) {
	command := strings.Fields(os.Getenv("HOPSFS_TEST_DFSADMIN"))
	if len(command) == 0 {
		command = []string{"hdfs", "dfsadmin"}
	}
	out, err := exec.Command(command[0], append(command[1:], args...)...).CombinedOutput()
	require.NoError(t, err, "%v: %s", args, out)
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
		e.fs.quota.mu.Lock()
		e.fs.quota.askedAt, e.fs.quota.till, e.fs.quota.freedAt = time.Time{}, time.Time{}, time.Time{}
		e.fs.quota.mu.Unlock()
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

// HopsFS takes a delete, and the end of a file that got shorter, off the folder's used space up to 3 s
// later. A save in the next line passes all the same, and lands.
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
	withQuota(t, func(e *quotaEnv) { dfsadmin(t, "-setSpaceQuota", "1g", e.dir) }, func(e *quotaEnv) {
		statfs(t, e.mnt)
		e.put("small", keepSize)
		dfsadmin(t, "-setSpaceQuota", strconv.Itoa(blockSize/2), e.dir)
		e.fs.hdfsAccessorsLock.Lock()
		creates := &uploadHooks{HdfsAccessor: e.fs.HdfsAccessors[0]}
		e.fs.HdfsAccessors[0] = creates
		e.fs.hdfsAccessorsLock.Unlock()
		f, err := os.OpenFile(e.local("small"), os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		_, err = f.WriteString("more")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(e.local("other"), []byte("x"), 0644))
		require.NoError(t, os.Remove(e.local("other")))
		before := creates.creates.Load()
		assert.ErrorIs(t, f.Close(), syscall.EDQUOT)
		assert.EqualValues(t, 1, creates.creates.Load()-before, "uploads")
	})
}
