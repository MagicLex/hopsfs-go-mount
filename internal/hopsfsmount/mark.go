// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"path"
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
// An attribute with another id was set by a mount that knew an older version. It has no holder, and the next
// one is tried. No attribute is ever taken away, so whoever sets one has read all before it. One with the same id has a holder: when it does not end, its H is moved away to a tomb, and
// then the next attribute is tried. A holder whose H is gone cannot rename any more. So of all mounts that saw
// the version after their mark, one at most can still replace it, however slow one of them is.
//
// A client without the mark is not held up by it: an older mount, hdfs, the REST API, and a mount whose user
// may write the folder and not the file.

const (
	markKey  = "user.hopsfs-save."
	maxMarks = 32 // the attributes that HopsFS allows on a file; more go to a hidden file, moreMarks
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

// setMark marks the version base that the path p has for the hidden file, from the attribute j on. It returns the
// hidden file of a save that holds a mark, with the attribute to try after that one. marked is false when HopsFS does
// not let this user set one.
func (wb *WriteBehind) setMark(p, group string, base Attrs, hidden string, j int) (holder string, next int, marked bool, err error) {
	connector, ours := wb.fs.getDFSConnector, mark{base.Inode, hidden}
	for ; ; j++ {
		on, k := p, j%maxMarks
		if j >= maxMarks {
			on = moreMarks(p, ours.id, j/maxMarks)
		}
		err, there := connector().SetMark(on, k, ours.String()), ""
		if err == syscall.EEXIST {
			if there, err = connector().Mark(on, k); err == nil && there != "" {
				switch m := parseMark(there); {
				case m == ours: // a repeated call
					return "", j, true, nil
				case m.id == ours.id:
					return m.hidden, j + 1, false, nil
				}
				continue
			} else if err == nil {
				err = syscall.ENOENT // the name went to another file since
			}
		}
		switch {
		case err == nil:
			return "", j, true, nil
		case err == syscall.ENOENT && on == p:
			return "", j, false, errOtherVersion
		case err == syscall.ENOENT:
			w, err := connector().CreateFileWithGroup(on, 0666, false, group)
			if err == nil {
				err = w.Close()
			}
			if err != nil && err != syscall.EEXIST {
				return "", j, false, err
			}
			j--
		case err == syscall.ENOSPC: // other attributes of the file take places too
			j += maxMarks - k - 1
		case err == syscall.EPERM:
			return "", j, false, nil
		default:
			return "", j, false, err
		}
	}
}

// moreMarks is a hidden file that has the attributes from n times maxMarks on for the version id: the marks of
// older versions stay on a file that nobody replaces, and take its places.
func moreMarks(name string, id uint64, n int) string {
	return hiddenBeside(name, fmt.Sprintf("marks %d of %d", n, id))
}

// firstMarkBytes is the largest file whose save sets its mark before the upload: others wait that long.
const firstMarkBytes = 8 << 20

// markVersion marks base for the hidden file and waits while another mount's save holds the mark. errOtherVersion: the
// path has another version now. marked is false when HopsFS does not let this user set one.
func (wb *WriteBehind) markVersion(p, group string, base Attrs, hidden string) (marked bool, err error) {
	for next := 0; ; {
		var holder string
		if holder, next, marked, err = wb.setMark(p, group, base, hidden, next); err != nil || holder == "" {
			return marked, err
		}
		if err = wb.waitForHolder(p, base, holder); err != nil {
			return false, err
		}
	}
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

func (wb *WriteBehind) removeTomb(tomb string) {
	if err := wb.fs.getDFSConnector().Remove(tomb); err != nil && err != syscall.ENOENT {
		logger.Warn("The hidden file of a save that was taken over stays", logger.Fields{Operation: Flush, To: tomb, Error: err})
	}
}
