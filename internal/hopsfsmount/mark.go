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

// setMark marks the version that the name has for the hidden file, from the attribute j on. It returns the
// hidden file of a save that holds a mark, with the attribute to try after that one. marked is false when
// HopsFS does not let this user set one. Caller holds nameMutex and the path.
func (file *FileINode) setMark(name, hidden string, j int) (holder string, next int, marked bool, err error) {
	connector, ours := file.FileSystem.getDFSConnector, mark{file.copyOf.id, hidden}
	for ; ; j++ {
		on, k := name, j%maxMarks
		if j >= maxMarks {
			on = moreMarks(name, ours.id, j/maxMarks)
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
		case err == syscall.ENOENT && on == name:
			return "", j, false, errOtherVersion
		case err == syscall.ENOENT:
			w, err := connector().CreateFileWithGroup(on, 0666, false, file.attrs().DFSGroupName)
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

// marksFirst: a save that has lost its turn has to fetch the other version and upload again, and the winner only has
// to upload. So the same mount would win each time. Such a save sets its mark before it uploads.
func (file *FileINode) marksFirst() bool {
	return file.joins > 0 && file.copyOf.id != 0 && file.copyOf.size <= firstMarkBytes && file.mayJoin()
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
		file.saveNumber = 0
		hidden, marked := h.path(), false
		if holder, after, marked, err = file.setMark(file.AbsolutePath(), hidden, next); marked {
			h.marked = hidden
		}
		return holder, after, err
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
// moved away after markWait of looks that HopsFS answered. Caller holds dataMutex, and no lock on the path, as a rename of a folder
// would wait.
func (file *FileINode) waitForHolder(hidden string) error {
	connector := file.FileSystem.getDFSConnector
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
	if err := connector().Rename2(hidden, tombOf(hidden), hdfs.RENAME_OPTION_NONE); err != nil && err != syscall.ENOENT {
		return err
	}
	logger.Warn("Took over from another mount's save of this file that did not end", file.logInfo(logger.Fields{Operation: Flush, From: hidden}))
	return nil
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
