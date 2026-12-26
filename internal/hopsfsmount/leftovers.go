// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"crypto/rand"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// A mount that is killed, or stopped before its uploads ended, leaves its hidden upload temps on
// HopsFS. Listings hide them, so nobody can empty their folder. When HopsFS refuses to delete a folder
// that holds nothing else, this mount deletes the temps of mounts that are gone, and then the folder.

const wbTagForm = `([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{12})` // a UUID or 12 hex digits, as sandbox/hopsfs-mount.py gives it

var (
	wbTagOnly = regexp.MustCompile(`^` + wbTagForm + `$`)
	wbTemp    = regexp.MustCompile(`(?s)^(?:\.hopsfs-[0-9a-f]{24}|\..+\.hopsfs)-` + wbTagForm + `$`) // the second form until sandbox round r104
)

// A living mount has a few calls between the close of a temp and its rename, each with minutes of
// retries, so this makes a wrong delete rare and not impossible. The upload then finds its folder gone
// too, as when another client deletes the folder before the upload began. It fails, and drains name it.
const wbLeftoverAge = 15 * time.Minute

var wbMaxOtherLeftovers = 64 // temps of other mounts checked for one delete

// wbTempTag returns the tag in the name of an upload temp, or "" for any other name.
func wbTempTag(name string) string {
	m := wbTemp.FindStringSubmatch(name)
	if m == nil || !strings.HasPrefix(name, ".hopsfs-") && !strings.ContainsAny(m[1], "abcdef") {
		return "" // .env.hopsfs-202612231200 is a user's backup with a time
	}
	return m[1]
}

// An upload temp of any mount: listings hide it.
func isWBTemp(a Attrs) bool {
	return a.Mode.IsRegular() && (wbTempTag(a.Name) != "" ||
		strings.HasPrefix(a.Name, ".hopsfs-") && len(a.Name) == len(wbTempName("", 0)) && strings.HasSuffix(a.Name, "-"+WriteBehindTempTag))
}

// hasVisibleChild tells from what the mount knows that the directory holds something other than upload
// temps, without a listing: git asks to delete a folder after each file that it deletes there. A child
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
		if nodeIsDead(node) || wbTempTag(name) != "" {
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

// dropDeadUploads deletes the hidden uploads that earlier runs of this mount left in dir. A run that was killed during
// an upload leaves one, as large as the file, and no later upload writes over it. It runs before the first upload to a
// folder, and lists it once. No other living mount has the tag. Were that wrong, the other save finds its hidden file
// gone and uploads again. A cleanup never fails a save.
func (wb *WriteBehind) dropDeadUploads(dir string) {
	wb.mu.Lock()
	done := wb.ownTag == "" || wb.looked[dir]
	wb.looked[dir] = true
	wb.mu.Unlock()
	if done {
		return
	}
	entries, err := wb.fs.getDFSConnector().ReadDir(dir)
	for _, a := range entries {
		if !a.Mode.IsRegular() || wbTempTag(a.Name) != wb.ownTag || wb.ofThisRun(a.Name) {
			continue
		}
		p := path.Join(dir, a.Name)
		if rmErr := wb.removeTemp(p); rmErr == nil {
			logger.Warn("Deleted the hidden upload file of an earlier run of this mount", logger.Fields{Operation: Flush, Path: p, FileSize: a.Size, ModTime: a.Mtime.UTC().Format(time.RFC3339)})
		} else if hopsFSAway(rmErr) {
			err = rmErr
			break
		}
	}
	if hopsFSAway(err) { // the next upload looks again
		wb.mu.Lock()
		delete(wb.looked, dir)
		wb.mu.Unlock()
	}
}

// madeHere: the folder is new, so no earlier run left a file there.
func (wb *WriteBehind) madeHere(dir string) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	wb.looked[dir] = true
}

// ofThisRun: the hidden file has a number that this mount has given to an upload.
func (wb *WriteBehind) ofThisRun(name string) bool {
	const from = len(".hopsfs-") + 16 // the hash of the file's name, see wbTempName
	if !strings.HasPrefix(name, ".hopsfs-") || len(name) < from+8 {
		return false
	}
	n, err := strconv.ParseUint(name[from:from+8], 16, 32)
	return err == nil && uint32(n)-wb.begin <= wb.uploads.Load()-wb.begin // the numbers go on after the largest one
}

// removeLeftovers deletes the upload temps of mounts that are gone from the directory dir, when it
// holds nothing else. It returns whether the directory may be deleted now.
func (wb *WriteBehind) removeLeftovers(dir string) bool {
	if wb.pendingUnder(dir) {
		return false // the user's own file, open or not landed
	}
	keep := func(why string, name string) bool {
		logger.Warn("A folder keeps its hidden upload files: "+why, logger.Fields{Operation: Remove, Path: path.Join(dir, name)})
		return false
	}
	entries, err := wb.fs.getDFSConnector().ReadDir(dir)
	if err != nil {
		return false
	}
	var others []Attrs
	for _, a := range entries {
		tag := wbTempTag(a.Name)
		if tag == "" || !a.Mode.IsRegular() {
			return false
		}
		if tag != wb.ownTag {
			others = append(others, a)
		}
	}
	if len(others) > wbMaxOtherLeftovers {
		return keep(fmt.Sprintf("%d are of other mounts, and at most %d are checked", len(others), wbMaxOtherLeftovers), "")
	}
	for _, a := range others {
		if open, err := wb.fs.getDFSConnector().UnderConstruction(path.Join(dir, a.Name)); err != nil || open {
			return keep(fmt.Sprintf("another mount may write this one (open %v, error %v)", open, err), a.Name)
		}
	}
	if len(others) > 0 {
		now, err := wb.hopsFSTime(dir)
		if err != nil {
			return keep(fmt.Sprintf("the time on HopsFS is not known: %v", err), "")
		}
		for _, a := range others {
			// The time has to be HopsFS' own, from the close of the temp. A time that a program
			// sets may go on the file only after the rename.
			if now.Sub(a.Mtime) < wbLeftoverAge {
				return keep("another mount closed this one a short time ago", a.Name)
			}
		}
	}
	for _, a := range entries {
		// HopsFS deletes by name, and an older mount uses the same name again for the same file.
		p := path.Join(dir, a.Name)
		current, err := wb.fs.getDFSConnector().Stat(p)
		if err == syscall.ENOENT {
			continue
		}
		if err != nil || !sameVersion(current, a) {
			return keep(fmt.Sprintf("this one changed since the check (error %v)", err), a.Name)
		}
		if err := wb.fs.getDFSConnector().Remove(p); err != nil && err != syscall.ENOENT {
			return keep(fmt.Sprintf("HopsFS refused the delete of this one: %v", err), a.Name)
		}
		logger.Warn("Deleted the hidden upload file of a mount that is gone", logger.Fields{Operation: Remove, Path: p, FileSize: a.Size, ModTime: a.Mtime.UTC().Format(time.RFC3339), Tag: wbTempTag(a.Name)})
	}
	return true
}

// hopsFSTime reads the time on HopsFS from a file that it makes in dir and deletes again. The clock of
// this machine may be wrong. The file's name is random, so no upload has it.
func (wb *WriteBehind) hopsFSTime(dir string) (time.Time, error) {
	var b [18]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Time{}, err
	}
	tag := wb.ownTag
	if tag == "" {
		tag = fmt.Sprintf("%x", b[12:])
	}
	p := path.Join(dir, fmt.Sprintf(".hopsfs-%x-%s", b[:12], tag))
	w, err := wb.fs.getDFSConnector().CreateFile(p, 0600, false)
	if err != nil {
		return time.Time{}, err
	}
	err = w.Close()
	var a Attrs
	if err == nil {
		a, err = wb.fs.getDFSConnector().Stat(p)
	}
	if rmErr := wb.fs.getDFSConnector().Remove(p); err == nil {
		err = rmErr
	}
	return a.Mtime, err
}
