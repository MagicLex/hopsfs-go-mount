// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests, against a real HopsFS as the write-behind tests, of what stat answers for a
// file once its upload has landed: git records inode, mtime and ctime right after a write.

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withShortAttrs runs fn on a write-behind mount whose attributes expire fast.
func withShortAttrs(t *testing.T, fn func(e *wbEnv)) {
	d := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = 300 * time.Millisecond
	t.Cleanup(func() { CacheAttrsTimeDuration = d })
	withWriteBehind(t, fn)
}

// settled returns once every upload has landed and the kernel and the mount ask HopsFS again.
func (e *wbEnv) settled() {
	require.Empty(e.t, e.drain())
	time.Sleep(3 * CacheAttrsTimeDuration)
}

type identity struct {
	ino          uint64
	mtime, ctime syscall.Timespec
}

func (e *wbEnv) identity(name string) identity {
	var st syscall.Stat_t
	require.NoError(e.t, syscall.Stat(e.local(name), &st))
	return identity{st.Ino, st.Mtim, st.Ctim}
}

func gitOut(t *testing.T, args ...string) string {
	cmd := exec.Command("git", append([]string{"-c", "safe.directory=*", "-c", "user.name=t", "-c", "user.email=t@example.com"}, args...)...)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v: %s", args, out)
	return strings.TrimSpace(string(out))
}

func TestCloneIsCleanAfterItsUploadsLand(t *testing.T) {
	src := t.TempDir()
	gitOut(t, "init", "-q", src)
	for _, name := range []string{"a.py", "b.py", "c.py", "d.py"} {
		require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("x = '"+name+"'\n"), 0644))
	}
	gitOut(t, "-C", src, "add", "-A")
	gitOut(t, "-C", src, "commit", "-qm", "t")
	withShortAttrs(t, func(e *wbEnv) {
		gitOut(t, "clone", "-q", src, e.local("repo"))
		e.settled()
		assert.Empty(t, gitOut(t, "-C", e.local("repo"), "diff-files", "--name-only"), "no file differs from git's index")
	})
}

func TestStatStaysTheSameWhenTheUploadLands(t *testing.T) {
	for _, mode := range []os.FileMode{0644, 0444} {
		t.Run(mode.String(), func(t *testing.T) {
			withShortAttrs(t, func(e *wbEnv) {
				at, release := e.hold("before-publish", "f")
				require.NoError(t, os.WriteFile(e.local("f"), []byte("one"), mode))
				waitFor(t, at)
				before := e.identity("f")
				release()
				e.settled()
				assert.Equal(t, before, e.identity("f"))
				assert.Equal(t, "one", e.readRemote("f"))
			})
		})
	}
}

func TestAnotherClientsVersionShowsItsOwnIdentity(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		e.writeLocal("f", "one")
		e.settled()
		time.Sleep(1100 * time.Millisecond)
		e.writeExternal("f", "two")
		time.Sleep(3 * CacheAttrsTimeDuration)
		theirs, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		shown := e.identity("f")
		assert.Equal(t, theirs.(*hdfs.FileInfo).FileId(), shown.ino)
		assert.Equal(t, theirs.ModTime().Unix(), shown.mtime.Sec)
	})
}

func TestAnEditOfAKeptFileStillConflictsWithAnotherClients(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		e.writeLocal("f", "one")
		e.settled()
		h, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer h.Close()
		time.Sleep(1100 * time.Millisecond)
		e.writeExternal("f", "two")
		_, err = h.WriteAt([]byte("ONE"), 0)
		require.NoError(t, err)
		require.NoError(t, h.Close())
		assert.Len(t, e.drain(), 1)
		assert.Equal(t, "two", e.readRemote("f"))
		assert.Len(t, e.conflictFiles("f"), 1)
	})
}

// HopsFS is not told the time, so it shows until the cached attributes expire.
func TestStatShowsTheTimeUtimesSet(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.writeLocal("f", "one")
		require.Empty(t, e.drain())
		e.identity("f") // caches the attributes HopsFS has now
		set := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
		require.NoError(t, os.Chtimes(e.local("f"), set, set))
		assert.Equal(t, set.Unix(), e.identity("f").mtime.Sec)
	})
}

// No stat runs between the second write and its landing: the time must be the write's, not the
// last one stat gave. The write is in place, since a truncate makes the kernel take the time.
func TestSameSizeWriteShowsAsChanged(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("repo"), 0755))
		gitOut(t, "init", "-q", e.local("repo"))
		e.writeLocal("repo/f", "one")
		gitOut(t, "-C", e.local("repo"), "add", "f")
		e.settled()
		first := e.identity("repo/f")
		require.Empty(t, gitOut(t, "-C", e.local("repo"), "diff-files", "--name-only"))
		time.Sleep(1100 * time.Millisecond)
		f, err := os.OpenFile(e.local("repo/f"), os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("two"), 0)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		e.settled()
		assert.NotEqual(t, first.mtime, e.identity("repo/f").mtime)
		assert.Equal(t, "f", gitOut(t, "-C", e.local("repo"), "diff-files", "--name-only"))
	})
}

func TestRenameKeepsTheIdentity(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		at, release := e.hold("before-publish", "a")
		e.writeLocal("a", "one")
		waitFor(t, at)
		before := e.identity("a")
		release()
		e.settled()
		require.NoError(t, os.Rename(e.local("a"), e.local("b")))
		time.Sleep(3 * CacheAttrsTimeDuration)
		assert.Equal(t, before, e.identity("b"))
		time.Sleep(61 * time.Second) // the kernel holds a name for 60 s, then it looks it up again
		assert.Equal(t, before, e.identity("b"), "looked up again")
	})
}

// Editors and atomic saves write every file under one temporary name and rename it.
func TestFilesMadeUnderOneNameHaveTheirOwnInodes(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		for _, name := range []string{"a", "b"} {
			e.writeLocal("tmp", name)
			require.NoError(t, os.Rename(e.local("tmp"), e.local(name)))
		}
		assert.NotEqual(t, e.identity("a").ino, e.identity("b").ino)
	})
}
