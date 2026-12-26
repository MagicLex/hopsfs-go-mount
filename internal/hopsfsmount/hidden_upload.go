// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// A save over a file that HopsFS has goes to a hidden file in the same folder, which takes the file's
// name at the end. A save that is refused, cut or killed halfway leaves the old file as it was, and
// other clients read the old file until the new one is whole.
//
// A mount that is killed leaves its hidden file on HopsFS, where the quota counts it. Listings hide such
// files and delete those that no mount writes any more. So does an rmdir that HopsFS refuses for them
// alone, and a save that the quota refuses. To delete one that a living mount still writes costs that
// mount an attempt of its save, and no saved byte.

// A living mount has a few calls between the close of its hidden file and the rename. The time is that
// of HopsFS against this machine's clock.
const hiddenUploadAge = 15 * time.Minute

const (
	hiddenUploadChecks = 16          // files of one listing that are asked for
	hiddenUploadPause  = time.Minute // between two listings of a folder that ask
)

// The names are those of a sandbox's uploads (sandbox/hopsfs-mount.py of Hopsable): 16 digits of the hash
// of the file's name, 8 more, and the mount's own tag, a UUID or 12 digits.
var hiddenUploadName = regexp.MustCompile(`^\.hopsfs-[0-9a-f]{24}-(?:[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{12})$`)

func isHiddenUpload(a Attrs) bool { return a.Mode.IsRegular() && hiddenUploadName.MatchString(a.Name) }

var mountTag = sync.OnceValue(func() string {
	tag := make([]byte, 6)
	rand.Read(tag)
	return fmt.Sprintf("%x", tag)
})

var savedNodes atomic.Uint32

// hiddenPrefix begins the names of the hidden files for the file called name, of every mount.
func hiddenPrefix(name string) string {
	sum := sha256.Sum256([]byte(name))
	return fmt.Sprintf(".hopsfs-%x", sum[:8])
}

// hiddenUpload is the file that one save writes.
type hiddenUpload struct {
	folder Pather // as the mount knows it: a rename of the folder here takes the file along
	name   string
	made   Attrs  // with their mode, owner and group
	marked mark   // on the version that it replaces; empty: none
	more   string // the hidden file that has the mark, moreMarks; "": the replaced file itself
	place  int    // of the mark there
	moreID uint64 // of the file moreMarks whose places this save reads
}

// modeAndOwner is what a program here changed: a nil or empty one was left alone.
type modeAndOwner struct {
	mode        *os.FileMode
	user, group string
}

func (h *hiddenUpload) path() string { return path.Join(h.folder.AbsolutePath(), h.name) }

// createHidden makes the hidden file of this file's next save. Its name has a number of the node, as
// two files here can have one name while they are saved: one that was renamed, and the next one. An
// attempt writes over what the one before could not delete, unless a mark names that one: then it gets a
// number of its own, so that nobody takes it for the marked one.
// Must be called with dataMutex held
func (file *FileINode) createHidden() (*hiddenUpload, HdfsWriter, error) {
	file.nameMutex.Lock()
	defer file.nameMutex.Unlock()
	if file.unlinked.Load() {
		return nil, nil, syscall.ENOENT
	}
	defer file.holdPath()()
	if file.saveNumber == 0 {
		file.saveNumber = savedNodes.Add(1)
	}
	name, folder := file.nameAndParent()
	cached := file.attrs()
	file.setSince = modeAndOwner{}
	h := &hiddenUpload{folder: folder, made: cached, name: fmt.Sprintf("%s%08x-%s", hiddenPrefix(name), file.saveNumber, mountTag())}
	create := func() (HdfsWriter, error) {
		return file.FileSystem.getDFSConnector().CreateFileWithGroup(h.path(), cached.Mode, true, cached.DFSGroupName)
	}
	w, err := create()
	if err == syscall.EPERM && file.FileSystem.getDFSConnector().Remove(h.path()) == nil {
		w, err = create() // one of mode 444 was left: HopsFS overwrites none that its owner may not write
	}
	return h, w, err
}

// takeName gives the hidden file that w has ended with written bytes the file's name, which may have changed since the
// upload began. It waits while another mount's save holds the mark (mark.go). Must be called with dataMutex held
func (file *FileINode) takeName(h *hiddenUpload, w HdfsWriter, written uint64) error {
	for next := 0; ; {
		holder, after, err := file.tryName(h, w, written, next)
		if holder == "" {
			return err
		}
		if err := file.waitForHolder(holder); err != nil {
			return err
		}
		next = after
	}
}

// tryName is one try of takeName, from the attribute next on. It returns the hidden file of a save that holds the
// mark, with the attribute to try after it.
func (file *FileINode) tryName(h *hiddenUpload, w HdfsWriter, written uint64, next int) (holder string, after int, err error) {
	file.nameMutex.Lock()
	defer file.nameMutex.Unlock()
	if file.unlinked.Load() {
		return "", 0, syscall.ENOENT
	}
	defer file.holdPath()()
	connector := file.FileSystem.getDFSConnector
	// Only what was changed here since, on the name's old file. The cached attributes can be those of
	// another client's file, and only a superuser gives a file to another owner.
	set := file.setSince
	if set.mode != nil && *set.mode != h.made.Mode {
		if err := connector().Chmod(h.path(), *set.mode); err != nil {
			return "", 0, uploadGone(err)
		}
	}
	user, group := cmp.Or(set.user, GetConnectionUser()), cmp.Or(set.group, h.made.DFSGroupName)
	if user != GetConnectionUser() || group != h.made.DFSGroupName {
		if err := connector().Chown(h.path(), user, group); err != nil {
			return "", 0, uploadGone(err)
		}
	}
	name, hidden := file.AbsolutePath(), h.path()
	if file.copyOf.id != 0 && (path.Dir(hidden) != path.Dir(name) || h.marked.hidden != "" && h.marked.hidden != hidden) {
		file.removeHidden(h, nil) // the file or its folder was renamed here since: nobody waits for this save, mark.holder
		return "", 0, errTakenOver
	}
	if h.marked.hidden == "" && file.copyOf.id != 0 {
		if holder, after, err := file.markVersion(h, next); err != nil || holder != "" {
			return holder, after, err
		}
	}
	if other, err := file.hasOtherVersion(name); err != nil {
		return "", 0, err
	} else if other {
		return "", 0, errOtherVersion
	}
	if lost, err := file.markLost(h); err != nil {
		return "", 0, err
	} else if lost {
		file.removeHidden(h, nil)
		return "", 0, errTakenOver
	}
	switch err := connector().RenameOnce(hidden, name); {
	case err == nil:
	case h.marked.hidden != "" && err == syscall.ENOENT:
		file.removeTomb(tombOf(hidden))
		return "", 0, errTakenOver
	case err != syscall.ENOENT && err != io.EOF && (IsSuccessOrNonRetriableError(err) || !needsReconnect(err)):
		return "", 0, err // HopsFS refused it. EOF is a namenode that closed the connection, and no answer
	default:
		file.doubt = unanswered{version{w.FileID(), int64(written)}, hidden}
		if err := file.settle(); err != nil {
			return "", 0, err
		}
	}
	if file.copyOf.size > 0 { // what the old file held
		file.FileSystem.quota.free(file.FileSystem.Clock.Now(), file.copyOf.size, 0)
	}
	return "", 0, nil
}

// uploadGone has the save start again when its hidden file is gone, as after another client's rename of
// the folder. When the folder itself is gone, the next create says so.
func uploadGone(err error) error {
	if err == syscall.ENOENT {
		return syscall.EBUSY
	}
	return err
}

// removeHidden deletes the hidden file of a save that failed with cause, or its tomb when another mount took it over.
// HopsFS is not asked when it did
// not answer the save: the next attempt writes over the file, or a listing deletes it one day.
func (file *FileINode) removeHidden(h *hiddenUpload, cause error) {
	if !IsSuccessOrNonRetriableError(cause) && needsReconnect(cause) {
		return
	}
	if err := file.FileSystem.getDFSConnector().Remove(h.path()); err == syscall.ENOENT && h.marked.hidden != "" {
		file.removeTomb(tombOf(h.marked.hidden))
	} else if err != nil && err != syscall.ENOENT {
		logger.Warn("The hidden file of a failed save stays", file.logInfo(logger.Fields{Operation: Flush, To: h.path(), Error: err}))
	}
}

// removeLeft deletes the hidden files among entries of the folder dir that mounts left: they are closed
// and older than hiddenUploadAge. One of a killed mount is open until HopsFS ends its lease, an hour
// later at most. It asks for so many of them, and returns how many are gone.
func (filesystem *FileSystem) removeLeft(dir string, entries []Attrs, atMost int) (gone int) {
	connector, checks := filesystem.getDFSConnector, 0
	for _, a := range entries {
		if !isHiddenUpload(a) || filesystem.Clock.Now().Sub(a.Mtime) < hiddenUploadAge {
			continue
		}
		if checks++; checks > atMost {
			break
		}
		open, err := connector().UnderConstruction(path.Join(dir, a.Name))
		if err == nil && !open && filesystem.removeHiddenFile(dir, a) || err == syscall.ENOENT {
			gone++
		}
	}
	return gone
}

// removeHiddenFile deletes a hidden file that a mount left, when it is still the one that was listed:
// HopsFS deletes by name, and a mount uses a name again. A new time says that it has a new mark, moreMarks.
func (filesystem *FileSystem) removeHiddenFile(dir string, a Attrs) bool {
	p := path.Join(dir, a.Name)
	current, err := filesystem.getDFSConnector().Stat(p)
	if err == nil {
		if current.FileID != a.FileID || !current.Mtime.Equal(a.Mtime) {
			return false
		}
		err = filesystem.getDFSConnector().Remove(p)
	}
	if err != nil && err != syscall.ENOENT {
		logger.Warn("A hidden file that no save needs stays", logger.Fields{Operation: Remove, Path: p, Error: err})
		return false
	}
	logger.Info("Deleted a hidden file that no save needs", logger.Fields{Operation: Remove, Path: p, FileSize: a.Size})
	return true
}

// hasVisibleChild tells from what the mount knows that the directory holds something other than hidden
// files, without a listing: git asks to delete a folder after each file that it deletes there. A child
// whose attributes have expired may be gone, so HopsFS is asked for one of those. dir may be nil.
func (dir *DirINode) hasVisibleChild() bool {
	if dir == nil {
		return false
	}
	now, older := dir.FileSystem.Clock.Now(), ""
	dir.lockChildrenMutex()
	for name, node := range dir.children {
		var a Attrs
		switch n := node.(type) {
		case *FileINode:
			a = n.attrs()
		case *DirINode:
			a = n.attrs()
		}
		if nodeIsDead(node) || hiddenUploadName.MatchString(name) {
			continue
		}
		if older = name; a.Expires.After(now) {
			dir.unlockChildrenMutex()
			return true
		}
	}
	dir.unlockChildrenMutex()
	if older == "" {
		return false
	}
	_, err := dir.FileSystem.getDFSConnector().Stat(dir.AbsolutePathForChild(older))
	return err == nil
}

// emptyOfHidden deletes what mounts left in the folder dir when it holds nothing else, and tells whether
// it is empty now. This mount's own go at any age: their files were deleted, and their saves end, or have
// moved to another folder, and their saves start again.
func (filesystem *FileSystem) emptyOfHidden(dir string) bool {
	entries, err := filesystem.getDFSConnector().ReadDir(dir)
	if err != nil {
		return false
	}
	for _, a := range entries {
		if !isHiddenUpload(a) {
			return false
		}
	}
	all := len(entries)
	gone, others := 0, entries[:0]
	for _, a := range entries {
		if !strings.HasSuffix(a.Name, "-"+mountTag()) {
			others = append(others, a)
		} else if filesystem.removeHiddenFile(dir, a) {
			gone++
		}
	}
	return gone+filesystem.removeLeft(dir, others, len(others)) == all
}

// makeRoom deletes hidden files beside a file whose save the quota refused, and tells whether there were
// any: what mounts left, and those of other mounts for this same file, whatever their age. A pod that is
// killed in a save and starts again finds its own there, and HopsFS holds it open for up to an hour.
// Must be called with dataMutex held
func (file *FileINode) makeRoom() bool {
	name, folder := file.nameAndParent()
	dir := folder.AbsolutePath()
	entries, err := file.FileSystem.getDFSConnector().ReadDir(dir)
	if err != nil {
		return false
	}
	gone, others := 0, entries[:0]
	for _, a := range entries {
		if isHiddenUpload(a) && strings.HasPrefix(a.Name, hiddenPrefix(name)) && !strings.HasSuffix(a.Name, "-"+mountTag()) {
			if file.FileSystem.removeHiddenFile(dir, a) {
				gone++
			}
			continue
		}
		others = append(others, a)
	}
	return gone+file.FileSystem.removeLeft(dir, others, hiddenUploadChecks) > 0
}
