// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"path"
	"syscall"
	"time"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// knownNames is what the last listing of a directory says HopsFS holds there. Until it ends, a
// lookup of a name that is neither in it nor cached is answered as absent with no call.
//
// Only a listing makes one, and it ends CacheAttrsTimeDuration after that listing began, so a
// name another client adds is denied no longer than a single "not found" is. The mount's own
// changes never extend it.
type knownNames struct {
	dir    *baseDirNode
	names  map[string]struct{} // what HopsFS has, or may have: these are asked for
	until  time.Time
	drains uint64 // FileSystem.drains when the listing began
}

// listing is one listing of a directory on its way: what has to hold for its answer to be used.
type listing struct {
	began    time.Time
	drains   uint64
	dirMoves uint64
}

// absentMark is taken before a call that can answer "not found", and compared after it.
type absentMark struct{ drains, appeared uint64 }

func (dir *baseDirNode) markAbsent() absentMark {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	return absentMark{dir.FileSystem.drains.Load(), dir.appeared}
}

// beginListing starts the record of names that change while HopsFS is listed. The caller holds
// dirMutex, or listMutex with dirMutex shared, so one listing of a directory runs at a time. The
// caller takes the directory's path after this call, so that a rename in between shows (moved).
func (dir *baseDirNode) beginListing() listing {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	dir.changed = map[string]bool{}
	return listing{dir.FileSystem.Clock.Now(), dir.FileSystem.drains.Load(), dir.FileSystem.dirMoves.Load()}
}

// moved reports whether a directory moved since the listing began. The answer can then be that of
// another directory, made at the path since: mv a a.old && mkdir a, beside a listing of a.
func (dir *baseDirNode) moved(l listing) bool {
	return dir.FileSystem.dirMoves.Load() != l.dirMoves
}

// endListing records the names a listing returned, when it is small enough. A name that left the
// cache meanwhile may still be on HopsFS: it is asked for. A drain since the listing began ends the
// record at once (knownLocked).
func (dir *baseDirNode) endListing(l listing, attrs []Attrs, err error) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	changed := dir.changed
	dir.changed, dir.known, dir.absences = nil, nil, 0
	if err != nil || dir.moved(l) {
		return
	}
	dir.updateAttrs(func(a *Attrs) { a.Entries, a.EntriesKnown = len(attrs), true })
	if len(attrs) > KnownNamesMaxEntries {
		return
	}
	names := make(map[string]struct{}, len(attrs)+len(changed))
	for _, a := range attrs {
		names[a.Name] = struct{}{}
	}
	for name := range changed {
		names[name] = struct{}{}
	}
	dir.known = &knownNames{dir: dir, names: names, until: l.began.Add(CacheAttrsTimeDuration), drains: l.drains}
	dir.FileSystem.tracker.recorded(dir.known)
}

// forgetRecord ends k, unless a later listing has replaced it.
func (dir *baseDirNode) forgetRecord(k *knownNames) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	if dir.known == k {
		dir.known = nil
	}
}

// knownLocked returns the record while it holds, and drops it once it does not.
func (dir *baseDirNode) knownLocked() *knownNames {
	if k := dir.known; k != nil && (k.drains != dir.FileSystem.drains.Load() || dir.FileSystem.Clock.Now().After(k.until)) {
		dir.known = nil
	}
	return dir.known
}

// knownAbsent reports whether a listing says HopsFS has no name.
func (dir *baseDirNode) knownAbsent(name string) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	k := dir.knownLocked()
	if k == nil || dir.children[name] != nil {
		return false
	}
	_, may := k.names[name]
	return !may
}

// nameChangedLocked records that name may be on HopsFS whatever a listing said. gone: what a
// listing still on its way says about name is out of date, so it is not applied.
func (dir *baseDirNode) nameChangedLocked(name string, gone bool) {
	if dir.known != nil {
		dir.known.names[name] = struct{}{}
	}
	if dir.changed != nil {
		dir.changed[name] = dir.changed[name] || gone
	}
}

// nameChanged records a change of name on HopsFS. It is called before the change is applied to
// the node, so a listing that began earlier is either applied first or not at all.
func (dir *baseDirNode) nameChanged(name string) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	dir.nameChangedLocked(name, true)
}

// nameAppeared records that HopsFS has name, or may have it, with no node for it here: a rename
// of an entry that was not cached, a conflict file, or a change whose answer was an error.
func (dir *baseDirNode) nameAppeared(name string) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	dir.nameChangedLocked(name, true)
	dir.appeared++
	delete(dir.negativeCache, name)
}

// nameRemoved records that this mount took name off HopsFS.
func (dir *baseDirNode) nameRemoved(name string) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	if dir.known != nil {
		delete(dir.known.names, name)
	}
}

// countAbsence counts a name HopsFS did not have, towards the directory's next own listing.
func (dir *baseDirNode) countAbsence() {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	if dir.knownLocked() == nil {
		dir.absences++
	}
}

// changing tells the node's directory that the node is about to take newer attributes than a
// listing on its way can have.
func (c *attrCache) changing() {
	name, parent := c.nameAndParent()
	if dir := baseOf(parent); dir != nil {
		dir.nameChanged(name)
	}
}

// ownListingDue reports whether the next name nobody has cached is worth a listing. A listing is
// two calls and a stat is one, so one absent name is not: the second since the last listing is.
func (dir *DirINode) ownListingDue() bool {
	if a := dir.attrs(); !a.EntriesKnown || a.Entries > KnownNamesMaxEntries || CacheAttrsTimeDuration <= 0 {
		return false
	}
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()
	return dir.absences > 0 && !dir.unlistable && dir.knownLocked() == nil
}

// absentByListing lists a small directory when that is due, and reports whether HopsFS has no
// name. It makes no nodes and changes none. Lookups that meet a running listing wait for it.
func (dir *DirINode) absentByListing(name string) bool {
	if !dir.ownListingDue() {
		return false
	}
	dir.listMutex.Lock()
	defer dir.listMutex.Unlock()
	if dir.ownListingDue() {
		l := dir.beginListing()
		absolutePath := dir.AbsolutePath()
		attrs, err := dir.FileSystem.getDFSConnector().ReadDir(absolutePath)
		dir.endListing(l, attrs, err)
		logger.Info("Listed a directory for its absent names", logger.Fields{Operation: Lookup, Path: absolutePath, Entries: len(attrs), Error: err})
		if err == syscall.EPERM || err == syscall.EACCES {
			dir.lockChildrenMutex()
			dir.unlistable = true
			dir.unlockChildrenMutex()
		}
	}
	return dir.knownAbsent(name)
}

// forgetAbsentNames ends every record of names HopsFS does not have, in all directories: other
// clients may have added them. It takes no lock and walks nothing.
func (filesystem *FileSystem) forgetAbsentNames() {
	filesystem.drains.Add(1)
}

// conflictFileMade tells p's directory of a file of ours that HopsFS has beside p.
func (file *FileINode) conflictFileMade(conflict string) {
	_, parent := file.nameAndParent()
	if dir := baseOf(parent); dir != nil {
		dir.nameAppeared(path.Base(conflict))
	}
}
