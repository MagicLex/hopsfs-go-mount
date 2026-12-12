// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a size change that names no open handle (truncate(2), and the truncate
// of an open with O_TRUNC), against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR), with
// write-behind and without. Results are read back through a second client.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// withAndWithoutWriteBehind runs fn on a mount with write-behind and on one without.
func withAndWithoutWriteBehind(t *testing.T, fn func(t *testing.T, e *wbEnv)) {
	t.Run("write-behind", func(t *testing.T) {
		withWriteBehind(t, func(e *wbEnv) { fn(t, e) })
	})
	t.Run("synchronous", func(t *testing.T) {
		base := os.Getenv("HOPSFS_TEST_DIR")
		require.NotEmpty(t, base, "HOPSFS_TEST_DIR names a HopsFS directory the test user may write")
		ext := externalClient(t)
		dir := base + "/" + uniqueTestName("sync")
		require.NoError(t, ext.Mkdir(dir, 0755))
		t.Cleanup(func() { ext.RemoveAll(dir) })
		withMountFS(t, "/", false, func(mnt string, _ HdfsAccessor, fileSystem *FileSystem) {
			require.Nil(t, fileSystem.WB, "write-behind is off")
			fn(t, &wbEnv{t: t, mnt: mnt, dir: dir, fs: fileSystem, ext: ext})
		})
	})
}

// landed waits for write-behind's uploads; a synchronous mount has none.
func (e *wbEnv) landed() {
	if e.fs.WB != nil {
		assert.Empty(e.t, e.drain())
	}
}

func within(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen within 10 s", what)
	}
}

func splitPath(p string) []string {
	var out []string
	for _, name := range strings.Split(p, "/") {
		if name != "" {
			out = append(out, name)
		}
	}
	return out
}

// dirNode is the mount's node of the test directory.
func dirNode(e *wbEnv) *DirINode {
	_, err := os.Stat(e.mnt + e.dir)
	require.NoError(e.t, err)
	root, err := e.fs.Root()
	require.NoError(e.t, err)
	var node fs.Node = root
	for _, name := range splitPath(e.dir) {
		node = node.(*DirINode).getChildInode("test", name)
		require.NotNil(e.t, node, name)
	}
	return node.(*DirINode)
}

// openHandles is the number of handles the mount holds on name.
func openHandles(e *wbEnv, name string) int {
	node := dirNode(e).getChildInode("test", name)
	require.NotNil(e.t, node, name)
	return node.(*FileINode).countActiveHandles()
}

func (e *wbEnv) mountSize(name string) int64 {
	st, err := os.Stat(e.local(name))
	require.NoError(e.t, err)
	return st.Size()
}

// With no handle open, truncate(2) changes the file.
func TestTruncateByPathWithNoHandleOpen(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		for _, name := range []string{"zero.txt", "cut.txt", "grow.txt"} {
			e.writeExternal(name, "0123456789")
		}
		require.NoError(t, os.Truncate(e.local("zero.txt"), 0))
		require.NoError(t, os.Truncate(e.local("cut.txt"), 4))
		require.NoError(t, os.Truncate(e.local("grow.txt"), 14))
		assert.Equal(t, int64(0), e.mountSize("zero.txt"))
		assert.Equal(t, int64(4), e.mountSize("cut.txt"))
		assert.Equal(t, int64(14), e.mountSize("grow.txt"))

		e.landed()
		assert.Equal(t, "", e.readRemote("zero.txt"))
		assert.Equal(t, "0123", e.readRemote("cut.txt"))
		assert.Equal(t, "0123456789\x00\x00\x00\x00", e.readRemote("grow.txt"))
		for _, name := range []string{"zero.txt", "cut.txt", "grow.txt"} {
			assert.Empty(t, e.conflictFiles(name))
			assert.Equal(t, 0, openHandles(e, name))
		}

		err := os.Truncate(e.local("missing.txt"), 0)
		assert.True(t, os.IsNotExist(err), "truncate of a missing file: %v", err)
	})
}

// A read handle held open does not keep a truncate by path from HopsFS.
func TestTruncateByPathWhileAReadHandleIsHeld(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("r.txt", "0123456789")
		r, err := os.Open(e.local("r.txt"))
		require.NoError(t, err)
		defer r.Close()
		head := make([]byte, 2)
		_, err = r.ReadAt(head, 0)
		require.NoError(t, err)

		require.NoError(t, os.Truncate(e.local("r.txt"), 4))
		e.landed()
		assert.Equal(t, "0123", e.readRemote("r.txt"))
		assert.Equal(t, 1, openHandles(e, "r.txt"), "the reader's handle, and no other")
	})
}

// A size change through one handle does not leave the other handles owing a FLUSH: with a
// reader still open, a later truncate by path is published.
func TestTruncateByPathAfterAnFtruncateBesideAReader(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("m.txt", "0123456789")
		r, err := os.Open(e.local("m.txt"))
		require.NoError(t, err)
		defer r.Close()

		w, err := os.OpenFile(e.local("m.txt"), os.O_RDWR, 0)
		require.NoError(t, err)
		require.NoError(t, w.Truncate(8))
		require.NoError(t, w.Close())
		e.landed()
		assert.Equal(t, "01234567", e.readRemote("m.txt"))

		require.NoError(t, os.Truncate(e.local("m.txt"), 4))
		e.landed()
		assert.Equal(t, "0123", e.readRemote("m.txt"), "HopsFS with the reader still open")
	})
}

// Write, close, truncate by path with nothing between: the handle is closed for the caller
// while the mount may still hold it.
func TestTruncateByPathRightAfterAClose(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		const files = 20
		for i := 0; i < files; i++ {
			name := fmt.Sprintf("h%d.txt", i)
			require.NoError(t, os.WriteFile(e.local(name), []byte(strings.Repeat("y", 5000)), 0644))
			require.NoError(t, os.Truncate(e.local(name), 7))
		}
		e.landed()
		for i := 0; i < files; i++ {
			assert.Equal(t, "yyyyyyy", e.readRemote(fmt.Sprintf("h%d.txt", i)))
		}
	})
}

// An open with O_TRUNC publishes nothing at its truncate: HopsFS keeps the old content until
// the writer closes, and gets the new content in one upload.
func TestOpenWithTruncatePublishesAtItsClose(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("o.txt", "old content")
		var uploads atomic.Int32
		wbStageHook = func(stage, p string) {
			if stage == "temp-complete" && p == e.remote("o.txt") {
				uploads.Add(1)
			}
		}
		defer func() { wbStageHook = nil }()

		overwrite := func(was, content string) {
			f, err := os.OpenFile(e.local("o.txt"), os.O_WRONLY|os.O_TRUNC, 0)
			require.NoError(t, err)
			e.landed()
			assert.Equal(t, was, e.readRemote("o.txt"), "HopsFS while the truncating open is held")
			_, err = f.Write([]byte(content))
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}
		overwrite("old content", "new")
		e.landed()
		assert.Equal(t, "new", e.readRemote("o.txt"))
		if e.fs.WB != nil {
			assert.Equal(t, int32(1), uploads.Load(), "uploads of the overwrite")
		}

		// Again right after the close, while the mount may still hold the closed handle.
		overwrite("new", "newer")
		e.landed()
		assert.Equal(t, "newer", e.readRemote("o.txt"))
		assert.Empty(t, e.conflictFiles("o.txt"))
	})
}

// A truncate by path while a handle that can write is open: HopsFS gets the size at that
// handle's close, with its bytes.
func TestTruncateByPathWhileAWriteHandleIsHeld(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("w.txt", "0123456789")
		w, err := os.OpenFile(e.local("w.txt"), os.O_WRONLY, 0)
		require.NoError(t, err)
		defer w.Close()

		require.NoError(t, os.Truncate(e.local("w.txt"), 4))
		assert.Equal(t, int64(4), e.mountSize("w.txt"))
		e.landed()
		assert.Equal(t, "0123456789", e.readRemote("w.txt"), "HopsFS while the writer is open")

		_, err = w.WriteAt([]byte("Z"), 0)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		e.landed()
		assert.Equal(t, "Z123", e.readRemote("w.txt"))
		assert.Empty(t, e.conflictFiles("w.txt"))
	})
}

// A write handle the kernel released with no FLUSH owes none: it does not hold back a later
// truncate by path.
func TestTruncateByPathAfterAWriteHandleReleasedWithNoFlush(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("a.txt", "0123456789")
		node := dirNodeChild(e, "a.txt")
		node.lockFile()
		abandoned, err := node.NewFileHandle(true, 1) // O_WRONLY
		node.unlockFile()
		require.NoError(t, err)
		require.NoError(t, abandoned.Release(nil, nil))

		require.NoError(t, os.Truncate(e.local("a.txt"), 4))
		e.landed()
		assert.Equal(t, "0123", e.readRemote("a.txt"))
	})
}

func dirNodeChild(e *wbEnv, name string) *FileINode {
	_, err := os.Stat(e.local(name))
	require.NoError(e.t, err)
	node := dirNode(e).getChildInode("test", name)
	require.NotNil(e.t, node, name)
	return node.(*FileINode)
}

// A truncate by path that fails once its own handle exists releases that handle, and a retry
// lands: here the staged copy of a file over the download limit cannot be made.
func TestFailedTruncateByPathLeavesNoHandle(t *testing.T) {
	limit := StagingCacheMaxDownloadSize
	StagingCacheMaxDownloadSize = 4
	t.Cleanup(func() { StagingCacheMaxDownloadSize = limit })
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("f.txt", "0123456789")
		dir := StagingDir
		StagingDir = "/nonexistent-staging-dir"
		err := os.Truncate(e.local("f.txt"), 4)
		StagingDir = dir
		require.Error(t, err)
		assert.Equal(t, 0, openHandles(e, "f.txt"))
		e.landed()
		assert.Equal(t, "0123456789", e.readRemote("f.txt"))

		require.NoError(t, os.Truncate(e.local("f.txt"), 4))
		e.landed()
		assert.Equal(t, "0123", e.readRemote("f.txt"))
		assert.Equal(t, 0, openHandles(e, "f.txt"))
	})
}

// A full write-behind queue fails the truncate after the cut: EIO, no handle left, HopsFS
// unchanged, and a retry lands.
func TestTruncateByPathOnAFullQueue(t *testing.T) {
	maxFiles, wait := WriteBehindMaxFiles, WriteBehindWait
	t.Cleanup(func() { WriteBehindMaxFiles, WriteBehindWait = maxFiles, wait })
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("q.txt", "0123456789")
		WriteBehindMaxFiles, WriteBehindWait = 1, 300*time.Millisecond
		reached, release := e.hold("before-publish", "other.txt")
		var once sync.Once
		releaseOnce := func() { once.Do(release) }
		defer releaseOnce()
		e.writeLocal("other.txt", "holds the only place in the queue")
		waitFor(t, reached)

		err := os.Truncate(e.local("q.txt"), 4)
		assert.True(t, errors.Is(err, syscall.EIO), "truncate on a full queue: %v", err)
		assert.Equal(t, 0, openHandles(e, "q.txt"))
		staged, err := dirNodeChild(e, "q.txt").stagedSize()
		require.NoError(t, err)
		assert.Equal(t, int64(4), staged, "the staged copy is cut")
		assert.Equal(t, "0123456789", e.readRemote("q.txt"))

		releaseOnce()
		WriteBehindMaxFiles, WriteBehindWait = maxFiles, wait
		require.NoError(t, os.Truncate(e.local("q.txt"), 4))
		assert.Empty(t, e.drain())
		assert.Equal(t, "0123", e.readRemote("q.txt"))
		assert.Equal(t, 0, openHandles(e, "q.txt"))
	})
}

// Refusals: a stopped mount, and a size write-behind can never queue. HopsFS keeps the file.
func TestTruncateByPathRefusedBeforeItStarts(t *testing.T) {
	maxBytes := WriteBehindMaxBytes
	t.Cleanup(func() { WriteBehindMaxBytes = maxBytes })
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("b.txt", "0123456789")
		WriteBehindMaxBytes = 100
		err := os.Truncate(e.local("b.txt"), 1000)
		assert.True(t, errors.Is(err, syscall.EFBIG), "truncate past the queue's bytes: %v", err)
		WriteBehindMaxBytes = maxBytes

		out, timedOut := e.fs.WB.Stop(30 * time.Second)
		require.False(t, timedOut)
		require.Empty(t, out)
		err = os.Truncate(e.local("b.txt"), 4)
		assert.True(t, errors.Is(err, syscall.EROFS), "truncate on a stopped mount: %v", err)
		assert.Equal(t, "0123456789", e.readRemote("b.txt"))
	})
}

// A truncate by path of a file whose upload is running, and of a new file HopsFS does not have
// yet: the last size is what HopsFS gets.
func TestTruncateByPathOfAFileNotLandedYet(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		reached, release := e.hold("temp-complete", "u.txt")
		e.writeLocal("u.txt", "0123456789")
		waitFor(t, reached)
		done := make(chan error, 1)
		go func() { done <- os.Truncate(e.local("u.txt"), 4) }()
		// The upload holds the file; the truncate waits for it.
		select {
		case err := <-done:
			t.Fatalf("the truncate returned during the upload: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		release()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("the truncate did not return after the upload")
		}
		wbStageHook = nil

		e.writeLocal("n.txt", "0123456789")
		require.NoError(t, os.Truncate(e.local("n.txt"), 4))

		assert.Empty(t, e.drain())
		assert.Equal(t, "0123", e.readRemote("u.txt"))
		assert.Equal(t, "0123", e.readRemote("n.txt"))
		assert.Empty(t, e.conflictFiles("u.txt"))
		assert.Empty(t, e.conflictFiles("n.txt"))
	})
}

// An external write between the truncate's load and its publish is a conflict: theirs stays.
func TestTruncateByPathConflictsWithAnExternalWrite(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("x.txt", "0123456789")
		reached, release := e.hold("before-publish", "x.txt")
		require.NoError(t, os.Truncate(e.local("x.txt"), 4))
		waitFor(t, reached)
		e.writeExternal("x.txt", "theirs, written before our publish")
		release()

		require.Len(t, e.drain(), 1)
		assert.Equal(t, "theirs, written before our publish", e.readRemote("x.txt"))
		conflicts := e.conflictFiles("x.txt")
		require.Len(t, conflicts, 1)
		assert.Equal(t, "0123", e.readRemote(conflicts[0]))
	})
}

// Which size changes the kernel sends with a file handle: ftruncate does; truncate(2) and the
// truncate of an open with O_TRUNC do not. Read from the mount's own log line.
func TestWhichSizeChangesCarryAFileHandle(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		for _, name := range []string{"ft.txt", "tr.txt", "ot.txt"} {
			e.writeExternal(name, "0123456789")
		}
		logFile := filepath.Join(t.TempDir(), "mount.log")
		logger.InitLogger("info", false, logFile)
		defer logger.InitLogger("error", false, "")

		f, err := os.OpenFile(e.local("ft.txt"), os.O_RDWR, 0)
		require.NoError(t, err)
		require.NoError(t, f.Truncate(4))
		require.NoError(t, f.Close())
		require.NoError(t, os.Truncate(e.local("tr.txt"), 4))
		g, err := os.OpenFile(e.local("ot.txt"), os.O_WRONLY|os.O_TRUNC, 0)
		require.NoError(t, err)
		require.NoError(t, g.Close())
		e.landed()
		logger.InitLogger("error", false, "")

		logged, err := os.ReadFile(logFile)
		require.NoError(t, err)
		kind := map[string]string{}
		for _, line := range strings.Split(string(logged), "\n") {
			for _, name := range []string{"ft.txt", "tr.txt", "ot.txt"} {
				if !strings.Contains(line, e.remote(name)) {
					continue
				}
				if strings.Contains(line, "Truncate on a file handle") {
					kind[name] += "handle "
				}
				if strings.Contains(line, "Truncate without a file handle") {
					kind[name] += "none "
				}
			}
		}
		assert.Equal(t, "handle ", kind["ft.txt"], "ftruncate")
		assert.Equal(t, "none ", kind["tr.txt"], "truncate(2)")
		assert.Equal(t, "none ", kind["ot.txt"], "open with O_TRUNC")
		assert.Equal(t, "0123", e.readRemote("ft.txt"))
		assert.Equal(t, "0123", e.readRemote("tr.txt"))
		assert.Equal(t, "", e.readRemote("ot.txt"))
	})
}
