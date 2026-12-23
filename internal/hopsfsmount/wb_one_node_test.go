// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// One node per path while write-behind holds an entry for it, and a new file
// that has not landed read back from its staged copy. Write-behind runs with
// no workers, as in node_tracker_wb_test.go. Where a test needs the backend to
// fail, the file system gets a real HopsFS client whose namenode address
// refuses connections, as in an outage: every backend call fails.

func (f *trackerFixture) unreachableBackend(t *testing.T) {
	connector, err := NewHdfsAccessor("127.0.0.1:1", f.clock, TLSConfig{})
	require.NoError(t, err)
	f.fs.HdfsAccessors = []HdfsAccessor{connector}
}

// localStaging puts staging files in a directory of the test and turns the
// staging cache off.
func localStaging(t *testing.T) {
	dir, cache := StagingDir, StagingCache
	t.Cleanup(func() { StagingDir, StagingCache = dir, cache })
	StagingDir, StagingCache = t.TempDir(), nil
}

// createdAndClosed creates name in dir through the mount, writes content and
// closes it: its upload is queued and HopsFS does not have the file.
func (f *trackerFixture) createdAndClosed(t *testing.T, dir *DirINode, name, content string) *FileINode {
	ctx := context.Background()
	dir.writeAccess.pass(f.fs, dir.AbsolutePath()) // the fixture has no HopsFS to ask
	req := &fuse.CreateRequest{Name: name, Flags: fuse.OpenReadWrite | fuse.OpenCreate, Mode: 0644,
		Header: fuse.Header{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}}
	node, handle, err := dir.Create(ctx, req, &fuse.CreateResponse{})
	require.NoError(t, err)
	file := node.(*FileINode)
	require.True(t, file.Register())
	fh := handle.(*FileHandle)
	require.NoError(t, fh.Write(ctx, &fuse.WriteRequest{Data: []byte(content)}, &fuse.WriteResponse{}))
	require.NoError(t, fh.Flush(ctx, &fuse.FlushRequest{}))
	require.NoError(t, fh.Release(ctx, &fuse.ReleaseRequest{}))
	wb := f.fs.WB
	wb.mu.Lock()
	e := wb.entries[file.AbsolutePath()]
	wb.mu.Unlock()
	require.NotNil(t, e)
	require.True(t, e.base == nil && e.landed == 0 && e.state == wbQueued, "HopsFS does not have the file, and its upload is queued")
	return file
}

func TestFailedStatOfDirectoryAbovePendingUploadKeepsItsNode(t *testing.T) {
	f := newWBTrackerFixture(t)
	f.unreachableBackend(t)
	dir := f.dir(f.root, "a")
	file := f.staged(t, dir, "b.py")
	other := f.dir(f.root, "other")
	ctx := context.Background()

	// An entry made below a directory makes its next Attr stat HopsFS.
	other.entriesChanged.Store(true)
	assert.Error(t, other.Attr(ctx, &fuse.Attr{}))
	assert.Nil(t, f.root.getChildInode("test", "other"), "the stat failed, and a directory with nothing pending leaves the map")

	dir.entriesChanged.Store(true)
	err := dir.Attr(ctx, &fuse.Attr{})
	assert.Error(t, err, "the failed stat is still returned")
	assert.False(t, nodeIsDead(dir))
	lookup(t, f.root, "a", dir)
	lookup(t, dir, "b.py", file)
}

func TestFailedStatOfVirtualLeafAbovePendingUploadKeepsItsNode(t *testing.T) {
	f := newWBTrackerFixture(t)
	f.unreachableBackend(t)
	WithVirtualDirectory("share", []string{"other/shared"}, "/Projects")(f.fs)
	require.NoError(t, f.fs.normalizeVirtualDirectoryConfig())
	config, ok := f.fs.virtualDirectoryConfigByName("share")
	require.True(t, ok)

	// The synthetic directory for "other", as the lookup below the virtual root makes it.
	branch := &VirtualDirINode{
		baseDirNode: baseDirNode{FileSystem: f.fs, attrCache: attrCache{attr: Attrs{Name: "other", Mode: os.ModeDir | 0755}, parentPather: f.root}},
		config:      config,
		relPath:     "other",
	}
	branch.trackedNode.init(branch, f.root, "other")
	leaf := branch.addOrUpdateChildInodeAttrs(Lookup, "shared", Attrs{Name: "shared", Mode: os.ModeDir | 0755, Expires: f.clock.Now()}).(*DirINode)
	require.True(t, leaf.Register())
	file := f.staged(t, leaf, "x.py")
	require.Equal(t, "/Projects/other/shared/x.py", file.AbsolutePath())

	f.clock.NotifyTimeElapsed(time.Hour)
	_, err := branch.lookupVirtualDirectoryChild(Lookup, "shared")
	assert.Error(t, err, "the leaf's attributes expired, and its stat fails")
	assert.False(t, nodeIsDead(leaf))
	node := branch.getChildInode("test", "shared")
	require.NotNil(t, node, "the leaf keeps its node")
	assert.Same(t, leaf, node)
	lookup(t, leaf, "x.py", file)
}

func TestWriteBehindRefusesASecondNodeForAPendingPath(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "d")
	n1 := f.staged(t, dir, "f")
	// A second node for the path, as a failed stat or a FORGET left the kernel to make.
	n2 := newFileINode(f.fs, dir, Attrs{Name: "f", Mode: 0644})
	p := n1.AbsolutePath()
	require.Equal(t, p, n2.AbsolutePath())

	wb := f.fs.WB
	type state struct {
		entry        *wbEntry
		fields       wbEntry
		files, queue int
		bytes        int64
	}
	snapshot := func() state {
		wb.mu.Lock()
		defer wb.mu.Unlock()
		e := wb.entries[p]
		return state{e, *e, wb.files, len(wb.queue), wb.bytes}
	}
	before := snapshot()
	require.Same(t, n1, before.fields.file)

	for _, c := range []struct {
		name string
		call func() error
	}{
		{"created", func() error { return wb.created(n2) }},
		{"admit", func() error { return wb.admit(n2) }},
		{"enqueueBy", func() error {
			_, err := wb.enqueueBy(n2, 7, time.Now().Add(time.Second), false)
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, syscall.EIO, c.call())
			after := snapshot()
			assert.Same(t, before.entry, after.entry, "the entry is not replaced")
			assert.Same(t, n1, after.fields.file, "the entry still uploads the first node")
			assert.Equal(t, before, after, "the entry, its counts and the queue are unchanged")
		})
	}
}

// A rename onto a path whose node a writer still holds open moves the source's
// entry onto the path: that writer's next write stays local, and its close
// queues nothing.
func TestRenameOntoAPathAWriterHoldsOpenUploadsNothingOfThatWriter(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "d")
	src := f.staged(t, dir, "src")
	dst := f.file(dir, "dst")
	wb := f.fs.WB
	require.NoError(t, wb.admit(dst), "the writer of dst is admitted before the rename")

	// renameInt's steps once HopsFS renamed src onto dst.
	oldPath, newPath := src.AbsolutePath(), dst.AbsolutePath()
	dst.lockData()
	dst.unlink(newPath, true)
	dst.unlockData()
	wb.renamed(oldPath, newPath, func() {})
	dir.removeChildIfSame("src", src)
	dir.removeChildInode(Rename, "dst")
	src.move(dir, "dst")
	f.tracker.moved(&src.trackedNode, &dir.baseDirNode, "dst")
	dir.adoptChildInode(Rename, "dst", src)
	require.Equal(t, newPath, dst.AbsolutePath(), "the open writer's node keeps the path")

	assert.NoError(t, wb.admit(dst), "the writer's next write")
	dst.lockData()
	dst.markDirty()
	assert.NoError(t, dst.flushToDFS(Flush), "the writer's close")
	dst.unlockData()
	wb.mu.Lock()
	e := wb.entries[newPath]
	wb.mu.Unlock()
	require.NotNil(t, e)
	assert.Same(t, src, e.file, "the path still uploads the renamed file")
	assert.Equal(t, uint64(1), e.staged, "the renamed file's one close, and nothing of the writer")
}

func TestPendingNewFileOpensForReadingFromItsStagedCopy(t *testing.T) {
	f := newWBTrackerFixture(t)
	// A namenode call, as the read access check makes, fails here.
	f.unreachableBackend(t)
	localStaging(t)
	dir := f.dir(f.root, "d")
	file := f.createdAndClosed(t, dir, "new.txt", "hi\n")
	ctx := context.Background()

	handle, err := file.Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadOnly}, &fuse.OpenResponse{})
	if assert.NoError(t, err, "a pending new file opens for reading") {
		resp := &fuse.ReadResponse{Data: make([]byte, 64)}
		require.NoError(t, handle.(*FileHandle).Read(ctx, &fuse.ReadRequest{Size: 64}, resp))
		assert.Equal(t, "hi\n", string(resp.Data), "from its staged copy")
		require.NoError(t, handle.(*FileHandle).Release(ctx, &fuse.ReleaseRequest{}))
	}

	require.NoError(t, file.truncateWithoutHandle(ctx, 0), "truncate(2) of a pending new file")
	size, err := file.stagedSize()
	require.NoError(t, err)
	assert.Equal(t, int64(0), size)
	wb := f.fs.WB
	wb.mu.Lock()
	e := wb.entries[file.AbsolutePath()]
	wb.mu.Unlock()
	assert.Equal(t, uint64(2), e.staged, "the truncate is queued as the next generation")

	// An overwrite of a file HopsFS has still asks the namenode.
	e.base = &Attrs{Name: "new.txt"}
	_, err = file.Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadOnly}, &fuse.OpenResponse{})
	assert.Error(t, err, "the read access check runs for a file with a base")
}

func TestUnlinkOfPendingNewFileClosesItsStagedCopy(t *testing.T) {
	f := newWBTrackerFixture(t)
	localStaging(t)
	dir := f.dir(f.root, "d")
	file := f.createdAndClosed(t, dir, "new.txt", "hi\n")
	staged := file.fileProxy.(*LocalRWFileProxy).localFile

	require.NoError(t, dir.Remove(context.Background(), &fuse.RemoveRequest{Name: "new.txt"}))
	assert.False(t, f.fs.WB.pending(file.AbsolutePath()))
	assert.Nil(t, file.fileProxy, "the node has no staged copy")
	_, err := staged.Stat()
	assert.True(t, errors.Is(err, os.ErrClosed), "the staged file is closed: %v", err)
}
