// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Two mounts save one file at the same moment. Each looks whether the name still has the version that its
// copy is of, and then gives its hidden file the name. When both look before either renames, the second one
// replaces a save that the first one was told is there. So a save marks the version that it replaces:
//
//  1. It sets the attribute 0 on the file that has the name, with the id of the version that it knows and the
//     path of its hidden file H. HopsFS refuses an attribute that is there.
//  2. It looks: the name has that version still.
//  3. It renames H over the name. The mark goes with the file that is replaced.
//
// One with the same id has a holder: when it does not end, its H is moved away to a tomb, and then the next
// attribute is tried. A holder whose H is gone cannot rename any more. So of all mounts that saw the version after
// their mark, one at most can still replace it, however slow one of them is. An attribute with another id was set by a
// mount that knew an older version, and has no holder. No attribute is ever taken away, so whoever sets one has read
// all before it.
//
// Anybody who may write the file can set such an attribute, so what it says is not believed: only a hidden file in
// the folder of the name is ever moved. When that one belongs to a save of another file, the save starts again.
//
// These are not held up by a mark, and look and rename as before: an older mount, hdfs, the REST API, a mount whose
// user may write the folder and not the file, and a save that does not know the version its copy is of. Two mounts
// can also miss each other when somebody takes another attribute off a file that has all its places in use.
//
// The hidden file with the further places goes when a listing finds it old. A save asks whether it is still the one
// whose places it has read, and right before the rename whether its mark still stands there. So a listing would have
// to delete it after that, and another mount make its whole save, before the rename.

const (
	markKey  = "user.hopsfs-save."
	maxMarks = 32 // the attributes that HopsFS allows on a file; as many more go to a hidden file, moreMarks
)

// How long a save waits for the holder of a mark before it takes over. Too short costs the holder a second
// upload, and never a row. The looks begin close together, so that the save that waited has its turn.
var markWait = 10 * time.Second // a variable for the tests

const (
	firstPause = 5 * time.Millisecond
	mostPause  = 100 * time.Millisecond
)

var errTakenOver = errors.New("another mount moved the hidden file of this save away") // the save starts again

// mark is what an attribute says.
type mark struct {
	id     uint64 // of the version that the save replaces
	hidden string // the path of its hidden file
}

func (m mark) String() string { return fmt.Sprintf("%d %s", m.id, m.hidden) }

func parseMark(s string) mark {
	id, hidden, _ := strings.Cut(s, " ")
	n, _ := strconv.ParseUint(id, 10, 64)
	return mark{n, hidden}
}

// tombOf is where the hidden file of a save that was taken over goes.
func tombOf(hidden string) string { return hiddenBeside(hidden, "tomb of "+path.Base(hidden)) }

// hiddenBeside is a path in the folder of p. It has the form of every hidden file, so that listings hide it and
// delete it one day, and does not begin with the hash of a file's name, so that no mount that needs room deletes
// it before.
func hiddenBeside(p, what string) string {
	sum := sha256.Sum256([]byte(what))
	return path.Join(path.Dir(p), fmt.Sprintf(".hopsfs-%x-%x", sum[:12], sum[12:18]))
}

// holder is the path of the hidden file that may still replace the version id of the file name, "" when there is none.
// A hidden file in another folder is none: its mount starts that save again and does not rename it to this name, tryName.
func (m mark) holder(name string, id uint64) string {
	base := path.Base(m.hidden)
	if m.id != id || m.hidden != path.Join(path.Dir(name), base) || !hiddenUploadName.MatchString(base) {
		return ""
	}
	return m.hidden
}

// markVersion marks the version that the name has for h, from the attribute j on. It returns the hidden file of a
// save that holds a mark, with the attribute to try after that one. h stays unmarked when HopsFS does not let this
// user set one. A save that comes too late leaves no mark on the version that it finds.
// Caller holds dataMutex, nameMutex and the path.
func (file *FileINode) markVersion(h *hiddenUpload, j int) (holder string, next int, err error) {
	name, connector := file.AbsolutePath(), file.FileSystem.getDFSConnector
	if j == 0 {
		if other, err := file.hasOtherVersion(name); err != nil {
			return "", 0, err
		} else if other {
			return "", 0, errOtherVersion
		}
	}
	ours := mark{file.copyOf.id, h.path()}
	file.saveNumber = 0 // from here on a mark can name this hidden file
	file.marked = append(file.marked, ours.hidden)
	for more := moreMarks(name, ours.id); j < 2*maxMarks; j++ {
		on, k := name, j
		if j >= maxMarks {
			on, k = more, j-maxMarks
		}
		if on == more && k == 0 {
			if h.moreID, err = file.idOf(more); err != nil {
				return "", 0, err
			}
		}
		err := connector().SetMark(on, k, ours.String())
		if err == syscall.EEXIST {
			var there string
			if there, err = connector().Mark(on, k); err == nil && there != "" && there != ours.String() {
				if holder := parseMark(there).holder(name, ours.id); holder != "" {
					return holder, j + 1, nil
				}
				continue
			} else if err == nil && there == "" {
				err = syscall.ENOENT // the name went to another file since
			}
		}
		if err == nil && on == more { // a listing deletes an old one
			err = connector().Chtimes(more, file.FileSystem.Clock.Now())
		}
		if err == nil && on == more && k > 0 {
			if id, statErr := file.idOf(more); statErr != nil {
				return "", 0, statErr
			} else if id != h.moreID { // made anew since: its places before this one were not read
				j = maxMarks - 1
				continue
			}
		}
		switch {
		case err == nil:
			h.marked = ours
			if on == more {
				h.more, h.place = more, k
			}
			return "", 0, nil
		case err == syscall.ENOENT && on == name:
			return "", 0, errOtherVersion
		case err == syscall.ENOENT:
			w, err := connector().CreateFileWithGroup(more, 0666, false, file.attrs().DFSGroupName)
			if err == nil {
				err = w.Close()
			}
			if err != nil && err != syscall.EEXIST {
				return "", 0, err
			}
			j = maxMarks - 1
		case err == syscall.ENOSPC: // other attributes of the file take places too
			j += maxMarks - k - 1
		case err == syscall.EPERM:
			return "", 0, nil
		default:
			return "", 0, err
		}
	}
	file.joins = joinsOfSmall // no place is left until a listing deletes the hidden file: a conflict file, at once
	return "", 0, errOtherVersion
}

// moreMarks is a hidden file with as many attributes more for the version id: the marks of saves that failed stay on a
// file that nobody replaces, and take its places.
func moreMarks(name string, id uint64) string {
	return hiddenBeside(name, fmt.Sprintf("marks of %d", id))
}

// idOf is the id of the file p, 0 when there is none.
func (file *FileINode) idOf(p string) (uint64, error) {
	a, err := file.FileSystem.getDFSConnector().Stat(p)
	if err == syscall.ENOENT {
		return 0, nil
	}
	return a.FileID, err
}

// markLost: the mark of h does not hold others back any more, since a listing has deleted moreMarks.
func (file *FileINode) markLost(h *hiddenUpload) (bool, error) {
	if h.more == "" {
		return false, nil
	}
	there, err := file.FileSystem.getDFSConnector().Mark(h.more, h.place)
	if err != nil && err != syscall.ENOENT {
		return false, err
	}
	return there != h.marked.String(), nil
}

// firstMarkBytes is the largest file whose save sets its mark before the upload: others wait that long.
const firstMarkBytes = 8 << 20

// marksFirst: a save that has lost its turn has to fetch the other version and upload again, and the winner only has
// to upload. So the same mount would win each time. Such a save sets its mark before it uploads. One that was taken
// over, or whose upload failed, does so no more: others would wait for it in vain again.
func (file *FileINode) marksFirst() bool {
	return file.joins > 0 && !file.uploadFirst && file.copyOf.id != 0 && file.copyOf.size <= firstMarkBytes && file.mayJoin()
}

// markFirst marks the version that the name has for the hidden file h, which is empty yet. Caller holds dataMutex.
func (file *FileINode) markFirst(h *hiddenUpload) error {
	try := func(next int) (holder string, after int, err error) {
		file.nameMutex.Lock()
		defer file.nameMutex.Unlock()
		if file.unlinked.Load() {
			return "", 0, syscall.ENOENT
		}
		defer file.holdPath()()
		return file.markVersion(h, next)
	}
	for next := 0; ; {
		holder, after, err := try(next)
		if err != nil {
			return err
		}
		if holder == "" {
			break
		}
		if err := file.waitForHolder(holder); err != nil {
			return err
		}
		next = after
	}
	if other, err := file.hasOtherVersion(file.AbsolutePath()); err != nil {
		return err
	} else if other {
		return errOtherVersion
	}
	return nil
}

// waitForHolder returns once the save that holds a mark has ended, or can no longer end: its hidden file was
// moved away after markWait of looks that HopsFS answered. Caller holds dataMutex, and no lock on the path, as a rename of
// a folder would wait.
func (file *FileINode) waitForHolder(hidden string) error {
	connector := file.FileSystem.getDFSConnector
	if slices.Contains(file.marked, hidden) { // of an attempt of ours that has ended, with no rename in doubt
		if err := connector().Remove(hidden); err != nil && err != syscall.ENOENT {
			return err
		}
		return nil
	}
	for waited, pause := time.Duration(0), firstPause; ; pause = min(2*pause, mostPause) {
		if file.unlinked.Load() {
			return syscall.ENOENT
		}
		if other, err := file.hasOtherVersion(file.AbsolutePath()); err != nil {
			return err
		} else if other {
			return errOtherVersion
		}
		if _, err := connector().Stat(hidden); err == syscall.ENOENT {
			return nil // it was taken over, or its mount gave up
		} else if err != nil {
			return err
		}
		if waited >= markWait {
			break
		}
		time.Sleep(pause)
		waited += pause
	}
	if err := connector().Rename2(hidden, tombOf(hidden), hdfs.RENAME_OPTION_NONE); err != nil && err != syscall.ENOENT &&
		(err != syscall.EPERM || file.ownerMayReplace(hidden)) {
		return err
	}
	logger.Warn("Took over from another mount's save of this file that did not end", file.logInfo(logger.Fields{Operation: Flush, From: hidden}))
	return nil
}

// ownerMayReplace: in a sticky folder a hidden file of another user stays where it is. It holds nobody up when its owner
// owns neither the folder nor the saved file, since HopsFS lets such a user replace neither.
func (file *FileINode) ownerMayReplace(hidden string) bool {
	connector, name := file.FileSystem.getDFSConnector, file.AbsolutePath()
	h, err := connector().Stat(hidden)
	if err != nil {
		return true
	}
	for _, p := range []string{path.Dir(name), name} {
		if a, err := connector().Stat(p); err != nil || a.DFSUserName == h.DFSUserName {
			return true
		}
	}
	return false
}

// unanswered is a save whose rename may have run, or may still run. hidden "": there is none.
type unanswered struct {
	version
	hidden string
}

// settle ends the doubt about an earlier save. Its hidden file is moved away first, so that a rename that
// arrives late finds nothing. nil: there was no doubt, or that save has landed. errTakenOver: it has not, and
// the save starts again. Any other error leaves the doubt. Caller holds dataMutex, nameMutex and the path.
func (file *FileINode) settle() error {
	d := file.doubt
	if d.hidden == "" {
		return nil
	}
	connector, tomb := file.FileSystem.getDFSConnector, tombOf(d.hidden)
	switch err := connector().Rename2(d.hidden, tomb, hdfs.RENAME_OPTION_NONE); err {
	case nil:
		file.doubt = unanswered{}
		file.removeTomb(tomb)
		return errTakenOver
	case syscall.ENOENT:
	default:
		return err
	}
	current, err := connector().Stat(file.AbsolutePath())
	if err != nil && err != syscall.ENOENT {
		return err
	}
	if err == nil && current.FileID == d.id {
		file.savedAs(d.id, uint64(d.size)) // another client may have appended to it since
		return nil
	}
	_, err = connector().Stat(tomb)
	if err != nil && err != syscall.ENOENT {
		return err
	}
	if file.doubt = (unanswered{}); err == nil {
		file.removeTomb(tomb)
	} else {
		// It landed and was replaced, or an older mount deleted its hidden file. Our rows may be in the
		// other version or not, so nothing is joined.
		file.edited = true
	}
	return errTakenOver
}

// settleFirst is settle for a save that begins. Caller holds dataMutex.
func (file *FileINode) settleFirst() error {
	file.nameMutex.Lock()
	defer file.nameMutex.Unlock()
	if file.unlinked.Load() {
		return syscall.ENOENT
	}
	defer file.holdPath()()
	return file.settle()
}

func (file *FileINode) removeTomb(tomb string) {
	if err := file.FileSystem.getDFSConnector().Remove(tomb); err != nil && err != syscall.ENOENT {
		logger.Warn("The hidden file of a save that was taken over stays", file.logInfo(logger.Fields{Operation: Flush, To: tomb, Error: err}))
	}
}
