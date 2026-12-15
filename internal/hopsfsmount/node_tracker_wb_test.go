// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"testing"

	"bazil.org/fuse/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Nodes of files with a pending write-behind upload, against the tracker and a
// write-behind with no workers, so every upload stays held until the test
// lands it. No HopsFS is needed: nothing here reaches the backend.

const stagedSize = 42

func newWBTrackerFixture(t *testing.T) *trackerFixture {
	f := newTrackerFixture(t)
	workers := WriteBehindWorkers
	WriteBehindWorkers = 0
	f.fs.WB = NewWriteBehind(f.fs)
	WriteBehindWorkers = workers
	return f
}

// staged creates name in dir and closes it the way write-behind does: the
// file is registered, its staged size is in its attributes and its upload is
// queued.
func (f *trackerFixture) staged(t *testing.T, dir *DirINode, name string) *FileINode {
	file := f.file(dir, name)
	require.NoError(t, f.fs.WB.created(file))
	file.updateAttrs(func(a *Attrs) { a.Size = stagedSize })
	_, err := f.fs.WB.enqueue(file, stagedSize)
	require.NoError(t, err)
	return file
}

// land ends file's upload as a landed one does (upload, then releaseIfClean).
func (f *trackerFixture) land(file *FileINode) {
	wb := f.fs.WB
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e := wb.entries[file.AbsolutePath()]
	e.state, e.landed = wbLocal, e.staged
	wb.uncount(e)
	delete(wb.entries, e.path)
}

// lookup runs the lookup the kernel sends, once the node is known to be in
// the children map: a miss would go to the backend, which this file system
// does not have.
func lookup(t *testing.T, dir *DirINode, name string, want fs.Node) {
	cached := dir.getChildInode("test", name)
	require.NotNil(t, cached, "%s has no node: a lookup would go to HopsFS", name)
	require.Same(t, want, cached)
	node, err := dir.LookupInt(Lookup, name)
	require.NoError(t, err)
	assert.Same(t, want, node)
}

func TestForgottenFileWithPendingUploadKeepsItsNode(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "a")
	file := f.staged(t, dir, "b.py")

	file.Unregister()
	f.pass()
	assert.False(t, nodeIsDead(file), "a forgotten file with a pending upload is kept")
	lookup(t, dir, "b.py", file)
	assert.Equal(t, uint64(stagedSize), file.attrs().Size, "the lookup answers with the staged size")

	f.land(file)
	f.pass()
	assert.True(t, nodeIsDead(file))
	assert.Nil(t, dir.getChildInode("test", "b.py"), "once landed, a lookup goes to HopsFS")
	assert.False(t, file.Register())
}

func TestEvictionSkipsAFileWithPendingUpload(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "dir")
	f.staged(t, dir, "pending")
	f.file(dir, "closed")

	f.heapLive = 66
	f.pass()
	assert.Equal(t, []invalidation{{dir, "closed"}}, f.invalidated, "the pending file is not evicted")
}

func TestKeptNodeLookedUpAgainRegisters(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "a")
	file := f.staged(t, dir, "b.py")
	assert.Equal(t, 1, f.tracker.dirs, "a is referenced; the root is never registered")

	file.Unregister()
	dir.Unregister()
	f.pass()
	assert.Equal(t, 0, f.tracker.dirs, "a kept directory is no longer referenced")
	assert.Equal(t, 0, f.tracker.files.len)

	assert.True(t, dir.Register(), "a kept directory registers again")
	assert.True(t, file.Register(), "a kept file registers again")
	assert.True(t, file.is(nodeReferenced))
	assert.True(t, dir.is(nodeReferenced))
	assert.Same(t, &f.tracker.files, file.list, "the file is back on the files list and on no other")
	assert.Nil(t, dir.list, "the directory is on no list")
	assert.Equal(t, 1, f.tracker.files.len)
	assert.Equal(t, 1, f.tracker.dirs, "the directory counts once again")

	// Kept again, then retired by a remove: the directory left dirs at its
	// FORGET and is not counted off a second time.
	dir.Unregister()
	assert.Equal(t, 0, f.tracker.dirs)
	f.root.removeChildInode("test", "a")
	assert.True(t, dir.is(nodeDead))
	assert.Nil(t, dir.list)
	f.pass()
	assert.Equal(t, 0, f.tracker.dirs, "and the pass does not count it off either")
}

func TestForgottenDirectoryAbovePendingUploadKeepsItsNode(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "a")
	file := f.staged(t, dir, "b.py")
	other := f.dir(f.root, "other")

	file.Unregister()
	dir.Unregister()
	other.Unregister()
	f.pass()
	assert.Nil(t, f.root.getChildInode("test", "other"), "a directory with nothing pending is detached")
	lookup(t, f.root, "a", dir)
	lookup(t, dir, "b.py", file)
	assert.Equal(t, uint64(stagedSize), file.attrs().Size)

	f.land(file)
	f.pass()
	assert.True(t, nodeIsDead(dir))
	assert.True(t, nodeIsDead(file))
	assert.Nil(t, f.root.getChildInode("test", "a"))
	assert.Nil(t, dir.getChildInode("test", "b.py"))
}

func TestWithoutWriteBehindAForgottenFileIsDetached(t *testing.T) {
	f := newTrackerFixture(t)
	dir := f.dir(f.root, "a")
	file := f.file(dir, "b.py")

	file.Unregister()
	dir.Unregister()
	f.pass()
	assert.Nil(t, f.root.getChildInode("test", "a"))
	assert.Nil(t, dir.getChildInode("test", "b.py"))
	assert.Equal(t, 0, f.tracker.dirs)
	assert.Equal(t, 0, f.tracker.files.len)
}
