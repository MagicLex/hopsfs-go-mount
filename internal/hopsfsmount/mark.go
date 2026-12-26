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
// These are not held up by a mark, and look and rename as before: an older mount, hdfs, the REST API, and a mount whose
// user may write the folder and not the file. Two mounts can also miss each other when somebody takes another
// attribute off a file that has all its places in use.
//
// The hidden file with the further places goes when a pod's listing finds it old. A save asks whether it is still the
// one whose places it has read, and right before the rename whether its mark still stands there. So a listing would
// have to delete it after that, and another mount make its whole save, before the rename.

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

var errOtherVersion = errors.New("the path has another version than the local copy is of")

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

// holder is the path of the hidden file that may still replace the version id of the path p, "" when there is none.
// A hidden file in another folder is none: its mount starts that save again and does not rename it to this path.
func (m mark) holder(p string, id uint64) string {
	base := path.Base(m.hidden)
	if m.id != id || m.hidden != path.Join(path.Dir(p), base) || wbTempTag(base) == "" {
		return ""
	}
	return m.hidden
}

// placed is a mark that stands. hidden "": HopsFS does not let this user set one.
type placed struct {
	mark
	more string // the hidden file that has it, moreMarks; "": the replaced file itself
	at   int
}

// setMark marks the version base that the path p has for the hidden file, from the attribute j on. It returns the
// hidden file of a save that holds a mark, with the attribute to try after that one. moreID keeps the id of the file
// moreMarks whose places this save reads.
func (wb *WriteBehind) setMark(p, group string, base Attrs, hidden string, j int, moreID *uint64) (holder string, next int, set placed, err error) {
	connector, ours := wb.fs.getDFSConnector, mark{base.Inode, hidden}
	for more := moreMarks(p, ours.id); j < 2*maxMarks; j++ {
		on, k := p, j
		if j >= maxMarks {
			on, k = more, j-maxMarks
		}
		if on == more && k == 0 {
			if *moreID, err = wb.idOf(more); err != nil {
				return "", 0, placed{}, err
			}
		}
		err := connector().SetMark(on, k, ours.String())
		if err == syscall.EEXIST {
			var there string
			if there, err = connector().Mark(on, k); err == nil && there != "" && there != ours.String() {
				if holder := parseMark(there).holder(p, ours.id); holder != "" {
					return holder, j + 1, placed{}, nil
				}
				continue
			} else if err == nil && there == "" {
				err = syscall.ENOENT // the name went to another file since
			}
		}
		if err == nil && on == more { // a listing of a pod's mount deletes an old one
			err = connector().Chtimes(more, wb.fs.Clock.Now())
		}
		if err == nil && on == more && k > 0 {
			if id, statErr := wb.idOf(more); statErr != nil {
				return "", 0, placed{}, statErr
			} else if id != *moreID { // made anew since: its places before this one were not read
				j = maxMarks - 1
				continue
			}
		}
		switch {
		case err == nil:
			if set = (placed{mark: ours}); on == more {
				set.more, set.at = more, k
			}
			return "", 0, set, nil
		case err == syscall.ENOENT && on == p:
			return "", 0, placed{}, errOtherVersion
		case err == syscall.ENOENT:
			w, err := connector().CreateFileWithGroup(more, 0666, false, group)
			if err == nil {
				err = w.Close()
			}
			if err != nil && err != syscall.EEXIST {
				return "", 0, placed{}, err
			}
			j = maxMarks - 1
		case err == syscall.ENOSPC: // other attributes of the file take places too
			j += maxMarks - k - 1
		case err == syscall.EPERM:
			return "", 0, placed{}, nil
		default:
			return "", 0, placed{}, err
		}
	}
	return "", 0, placed{}, errNoPlace
}

// errNoPlace: no place is left for a mark until a pod's listing deletes the hidden file. The save goes to a conflict file.
var errNoPlace = errors.New("the file has no place for one more mark")

// moreMarks is a hidden file with as many attributes more for the version id: the marks of saves that failed stay on a
// file that nobody replaces, and take its places.
func moreMarks(name string, id uint64) string {
	return hiddenBeside(name, fmt.Sprintf("marks of %d", id))
}

// idOf is the id of the file p, 0 when there is none.
func (wb *WriteBehind) idOf(p string) (uint64, error) {
	a, err := wb.fs.getDFSConnector().Stat(p)
	if err == syscall.ENOENT {
		return 0, nil
	}
	return a.Inode, err
}

// markLost: the mark does not hold others back any more, since a listing has deleted moreMarks.
func (wb *WriteBehind) markLost(set placed) (bool, error) {
	if set.more == "" {
		return false, nil
	}
	there, err := wb.fs.getDFSConnector().Mark(set.more, set.at)
	if err != nil && err != syscall.ENOENT {
		return false, err
	}
	return there != set.String(), nil
}

// firstMarkBytes is the largest file whose save sets its mark before the upload: others wait that long.
const firstMarkBytes = 8 << 20

// markVersion marks base for the hidden file and waits while another mount's save holds the mark. errOtherVersion: the
// path has another version now. From here on a mark can name the hidden file, so the next upload has another one.
// Caller holds file.dataMutex.
func (wb *WriteBehind) markVersion(e *wbEntry, p, group string, base Attrs, hidden string) (set placed, err error) {
	e.upload = 0
	e.marked = append(e.marked, hidden)
	var moreID uint64
	for next := 0; ; {
		var holder string
		if holder, next, set, err = wb.setMark(p, group, base, hidden, next, &moreID); err != nil || holder == "" {
			break
		}
		if err = wb.waitForHolder(p, base, holder); err != nil {
			return placed{}, err
		}
	}
	if err == nil {
		err = wb.stillThere(p, base)
	}
	return set, err
}

// stillThere is nil while the path has the version base, and errOtherVersion when it has another one, or none.
func (wb *WriteBehind) stillThere(p string, base Attrs) error {
	current, err := wb.fs.getDFSConnector().Stat(p)
	if err == syscall.ENOENT || err == nil && !sameVersion(current, base) {
		return errOtherVersion
	}
	return err
}

// waitForHolder returns once the save that holds a mark has ended, or can no longer end: its hidden file was moved away
// after markWait of looks that HopsFS answered.
func (wb *WriteBehind) waitForHolder(p string, base Attrs, hidden string) error {
	connector := wb.fs.getDFSConnector
	for waited, pause := time.Duration(0), firstPause; ; pause = min(2*pause, mostPause) {
		if err := wb.stillThere(p, base); err != nil {
			return err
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
	if err := connector().Rename2(hidden, tombOf(hidden), hdfs.RENAME_OPTION_NONE); err != nil && err != syscall.ENOENT {
		return err
	}
	logger.Warn("Took over from another mount's save of this file that did not end", logger.Fields{Operation: Flush, Path: p, From: hidden})
	return nil
}

// dropMarked deletes the hidden files of uploads that did not land and that a mark can name: no later upload writes over
// them. One of them may be a tomb by now, or have gone along when its folder was renamed here. What HopsFS does not
// delete now is tried again at the next upload. Caller holds file.dataMutex.
func (wb *WriteBehind) dropMarked(e *wbEntry) {
	if len(e.marked) == 0 {
		return
	}
	wb.mu.Lock()
	dir, moving := path.Dir(e.path), wb.onTheMove(e.path)
	wb.mu.Unlock()
	e.marked = slices.DeleteFunc(e.marked, func(hidden string) bool {
		if hidden == e.doubtTemp {
			return false // settleDoubt looks for it
		}
		moved := path.Join(dir, path.Base(hidden))
		for _, p := range []string{hidden, tombOf(hidden), moved, tombOf(moved)} {
			if err := wb.removeTemp(p); err != syscall.ENOENT {
				return err == nil
			}
		}
		return !moving // it may be in the folder's new place, which e does not know yet
	})
}

// dropLeft deletes the hidden files of an entry that nobody saves again: it was dropped from the entries. Caller holds
// file.dataMutex.
func (wb *WriteBehind) dropLeft(e *wbEntry) {
	wb.mu.Lock()
	if e.doubt != nil {
		e.marked = append(e.marked, e.doubtTemp) // its rename, when it still comes, finds nothing
		e.doubt, e.doubtTemp = nil, ""
	}
	if e.state == wbFailed && e.upload != 0 {
		e.marked = append(e.marked, path.Join(path.Dir(e.path), wbTempName(path.Base(e.path), e.upload)))
	}
	wb.mu.Unlock()
	wb.dropMarked(e)
}

// removeTemp deletes the hidden file of an upload that did not land.
func (wb *WriteBehind) removeTemp(temp string) error {
	err := wb.fs.getDFSConnector().Remove(temp)
	if err != nil && err != syscall.ENOENT {
		logger.Warn("The hidden file of a save that did not land stays", logger.Fields{Operation: Flush, Path: temp, Error: err})
	}
	return err
}
