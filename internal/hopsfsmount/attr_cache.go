// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"sync"
	"time"
)

// attrCache holds a node's cached attributes and its parent, which with the
// attributes' Name give the node's path. It is embedded in FileINode and
// baseDirNode, and only these methods touch its fields.
//
// attrMu is the last lock taken: whatever a caller holds, no other lock is
// taken and no NameNode call is made while it is held, so it adds no lock
// order. A caller that reads, calls the NameNode and writes back holds it
// for neither step.
type attrCache struct {
	attrMu       sync.Mutex
	attr         Attrs
	parentPather Pather // nil for the mount root
	kept         *keptIdentity
}

// keptIdentity is what stat answers for a file this mount uploaded: the inode and times it had
// before the upload landed. HopsFS gives the landed file its own, and a program that recorded
// the first ones, as git's index does, would take every file for changed.
type keptIdentity struct {
	landed       Attrs // the version it holds for: inode, size and mtime in HopsFS
	inode        uint64
	mtime, ctime time.Time
}

func (c *attrCache) attrs() Attrs {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.attr
}

// shownAttrs is what stat answers: the cached attributes, with the kept identity while HopsFS
// has the version it was kept for. Any other version shows its own values.
func (c *attrCache) shownAttrs() Attrs {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.shownLocked()
}

func (c *attrCache) shownLocked() Attrs {
	a, k := c.attr, c.kept
	// Attr copies the staged file's mtime while a local copy is open.
	if k != nil && a.Inode == k.landed.Inode && a.Size == k.landed.Size && (a.Mtime.Equal(k.landed.Mtime) || a.Mtime.Equal(k.mtime)) {
		a.Inode, a.Mtime, a.Ctime = k.inode, k.mtime, k.ctime
	}
	return a
}

// landed records that HopsFS has the staged content as version. stagedMtime is the staged file's
// own, not the last one stat gave: a write since then must show.
func (c *attrCache) landed(version Attrs, stagedMtime time.Time) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	shown := c.shownLocked()
	c.kept = &keptIdentity{landed: version, inode: shown.Inode, mtime: stagedMtime, ctime: shown.Ctime}
	c.attr.Inode, c.attr.Size, c.attr.Mtime = version.Inode, version.Size, version.Mtime
}

func (c *attrCache) setAttrs(a Attrs) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.attr = a
}

// updateAttrs changes some of the attributes in place. update runs with
// attrMu held, so it may only assign fields.
func (c *attrCache) updateAttrs(update func(*Attrs)) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	update(&c.attr)
}

func (c *attrCache) nameAndParent() (string, Pather) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.attr.Name, c.parentPather
}

func (c *attrCache) isRoot() bool {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.parentPather == nil
}

// move records a rename of the node.
func (c *attrCache) move(parent Pather, name string) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.parentPather = parent
	c.attr.Name = name
}
