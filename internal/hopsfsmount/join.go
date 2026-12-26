// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"syscall"
	"unicode/utf8"

	"bazil.org/fuse"
	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// A program keeps a file open and another client saves it. The save here finds another version under the
// name than the one its local copy is of, and never writes over it:
//
//   - Rows that were only added here, as to a log, go behind the other version, and both sides' rows
//     stay. Only where no program here loses its footing: every handle that can write was opened to
//     append, since another one may hold pages of the file in its memory, as a database does. And only
//     where the other version begins with what the copy has on HopsFS, so that no row saved here before
//     is missing in it and no reader finds other bytes.
//   - Any other copy goes to <name>.conflict-<UTC time>, and the save answers ESTALE.
//
// Two mounts that save at the same moment cannot replace each other's save: mark.go. A client without the mark
// can still replace one, or have its own replaced, between the check and the rename: HopsFS has no
// compare-and-swap.

// joinMaxBytes is the largest version that is joined: the whole file is fetched for it, and saved again.
var joinMaxBytes uint64 = 64 << 20 // a variable for the tests

// One save starts again because the file changed once more meanwhile: joinsPerSave times, and a small file up to
// joinsOfSmall times, as long as that sends no more than joinMaxBytes and joinUntil has not passed. So two mounts
// that save one log all the time both have their turns: markFirst.
const joinsPerSave = 2

var joinsOfSmall = 60 // a variable for the tests

func (file *FileINode) mayJoin() bool {
	return !file.noMoreJoins && (file.joins < joinsPerSave || file.joins < joinsOfSmall && uint64(file.joins)*uint64(max(file.copyOf.size, 0)) < joinMaxBytes &&
		file.FileSystem.Clock.Now().Before(file.joinUntil))
}

// joinOther joins another client's version in a save. errJoined: the save starts again. nil: our copy cannot go behind
// that version. Any other error: HopsFS is away, and the next save joins. Caller holds dataMutex.
func (file *FileINode) joinOther(lrwfp *LocalRWFileProxy) error {
	if !file.mayJoin() {
		return nil
	}
	err := file.join(lrwfp)
	if err == nil {
		file.joins++
		return errJoined
	}
	if err != errNotJoined && err != syscall.EFBIG {
		if _, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath()); err != nil && err != syscall.ENOENT {
			return err
		}
	}
	return nil
}

var (
	errNotJoined    = errors.New("the file is held in a way that keeps it as it is") // a program here would find another file under its handle
	errJoined       = errors.New("another client's version was joined")              // the save starts again from there
	errOtherVersion = errors.New("the name has another version than the local copy is of")
)

// version is a file's content on HopsFS: a file keeps its id and changes its size in an append. A time
// that somebody set changes neither.
type version struct {
	id   uint64 // 0: not known
	size int64  // -1: any, of a file that this mount has just made
}

func (v version) is(a Attrs) bool { return v.id == a.FileID && (v.size < 0 || v.size == int64(a.Size)) }

// setLocalCopy makes stagingFile the file's local copy, as HopsFS has it. Caller holds fileHandleMutex.
func (file *FileINode) setLocalCopy(stagingFile *os.File) error {
	st, err := stagingFile.Stat()
	if err != nil {
		return err
	}
	file.fileProxy = &LocalRWFileProxy{localFile: stagingFile, file: file}
	switch {
	case file.pendingDFSWriter != nil:
		file.copyOf = version{file.pendingDFSWriter.FileID(), -1}
	case file.loadedBase != nil:
		file.copyOf = version{file.loadedBase.FileID, int64(file.loadedBase.Size)}
	default:
		file.copyOf = version{}
	}
	file.onHopsFS, file.edited, file.conflictPath, file.doubt = st.Size(), false, "", unanswered{}
	file.again = st.Size()
	file.cut, file.refused, file.marked = false, span{}, nil
	return nil
}

// savedAs records that the whole copy, written bytes, is on HopsFS as the file id. Caller holds dataMutex.
func (file *FileINode) savedAs(id uint64, written uint64) {
	file.copyOf = version{id, int64(written)}
	file.again = int64(written)
	file.onHopsFS, file.edited, file.cut, file.conflictPath, file.doubt, file.marked = int64(written), false, false, "", unanswered{}, nil
}

// hasOtherVersion reports whether the name holds another version than the copy is of, or none any more:
// a name that somebody deleted does not come back. Caller holds dataMutex.
func (file *FileINode) hasOtherVersion(name string) (bool, error) {
	if file.copyOf.id == 0 {
		return false, nil
	}
	current, err := file.FileSystem.getDFSConnector().Stat(name)
	if err == syscall.ENOENT {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return !file.copyOf.is(current), nil
}

// saveBesideOther saves the copy, which the hidden file h holds, beside another client's version: that
// one is joined and the save starts again, or h becomes the conflict file. Caller holds dataMutex.
func (file *FileINode) saveBesideOther(h *hiddenUpload, id uint64, lrwfp *LocalRWFileProxy) error {
	if err := file.joinOther(lrwfp); err != nil {
		if err == errJoined && file.saveNumber == 0 { // a mark can name h, so the next attempt does not write over it
			file.removeHidden(h, nil)
		}
		return err
	}

	file.nameMutex.Lock()
	defer file.nameMutex.Unlock()
	if file.unlinked.Load() {
		return syscall.ENOENT
	}
	defer file.holdPath()()
	// A later save of the same change replaces its conflict file, unless somebody has worked in it since.
	connector, name := file.FileSystem.getDFSConnector, file.AbsolutePath()
	conflict, options := file.conflictPath, hdfs.RenameOptions(hdfs.RENAME_OPTION_NONE)
	if conflict != "" {
		current, err := connector().Stat(conflict)
		if err != nil && err != syscall.ENOENT {
			return err
		}
		if err == syscall.ENOENT || current.FileID != file.conflictID {
			conflict = ""
		}
	}
	if conflict == "" {
		suffix := fmt.Sprintf(".conflict-%s-%x", file.FileSystem.Clock.Now().UTC().Format("20060102T150405.000Z"), id)
		conflict, options = file.FileSystem.conflictName(name, suffix), hdfs.RENAME_NOREPLACE
	}
	if err := connector().Rename2(h.path(), conflict, options); err != nil {
		if made, statErr := connector().Stat(conflict); statErr != nil || made.FileID != id {
			return err
		}
	}
	file.conflictPath, file.conflictID = conflict, id
	file.edited = true // its rows are in the conflict file, and never in both
	logger.Error("HopsFS keeps another client's version of the file, and ours is in the conflict file", logger.Fields{Operation: Flush, Path: name, To: conflict})
	return syscall.ESTALE
}

// tellWriter gives the ESTALE of a conflict to every close and fsync of a handle that can write, as long as
// the bytes are in the conflict file: a child process that closes its copy of the handle may hear it first.
// A program that only read has done nothing wrong. Caller holds dataMutex.
func (fh *FileHandle) tellWriter(err error) error {
	switch {
	case fh.fileFlags.IsReadOnly() && err == syscall.ESTALE:
		return nil
	case !fh.fileFlags.IsReadOnly() && err == nil && fh.File.conflictPath != "":
		return syscall.ESTALE
	}
	return err
}

// join makes the version that HopsFS has now the file's local copy, with the bytes behind onHopsFS put
// after it. Every handle reads the new copy from here on. Nothing changes when it fails.
// Caller holds dataMutex.
func (file *FileINode) join(lrwfp *LocalRWFileProxy) error {
	file.lockFileHandles()
	appenders := file.onlyAppenders()
	file.unlockFileHandles()
	if file.edited || !appenders {
		return errNotJoined
	}
	file.FileSystem.joinMutex.Lock()
	defer file.FileSystem.joinMutex.Unlock()
	reader, err := file.FileSystem.getDFSConnector().OpenRead(file.AbsolutePath())
	if err != nil {
		return err
	}
	defer reader.Close()
	theirs := statusOf(reader)
	if theirs.FileID == 0 {
		return errNotJoined
	}
	if theirs.Size > joinMaxBytes {
		return syscall.EFBIG
	}
	if err := file.checkDiskSpace(); err != nil {
		return err
	}
	st, err := lrwfp.localFile.Stat()
	if err != nil {
		return err
	}
	joined, err := os.CreateTemp(StagingDir, "stage")
	if err != nil {
		return err
	}
	os.Remove(joined.Name())
	n, err := copyWhole(joined, reader)
	if err == nil {
		err = beginsWith(joined, lrwfp.localFile, file.onHopsFS)
	}
	added := st.Size() - file.onHopsFS
	if err == nil {
		_, err = io.Copy(joined, io.NewSectionReader(lrwfp.localFile, file.onHopsFS, added))
	}
	if err != nil {
		joined.Close()
		return err
	}

	file.lockFileHandles()
	if !file.onlyAppenders() { // one was opened since
		file.unlockFileHandles()
		joined.Close()
		return errNotJoined
	}
	old := lrwfp.localFile
	lrwfp.localFile = joined
	file.loadedBase = &theirs
	file.savedAs(theirs.FileID, theirs.Size)
	file.unlockFileHandles()
	old.Close()
	if added == 0 {
		file.changedHere.Store(false)
	}
	file.updateAttrs(func(a *Attrs) {
		a.Mode, a.DFSUserName, a.DFSGroupName, a.Uid, a.Gid = theirs.Mode, theirs.DFSUserName, theirs.DFSGroupName, theirs.Uid, theirs.Gid
		a.Mtime, a.FileID, a.Size = theirs.Mtime, theirs.FileID, uint64(n+added)
	})
	if file.FileSystem.invalidateData != nil {
		go file.FileSystem.invalidateData(file) // it waits for pages in use, so not inside a request
	}
	logger.Info("Another client's version was joined with the rows added here", file.logInfo(logger.Fields{Operation: Flush, Bytes: added, FileSize: theirs.Size}))
	return nil
}

// onlyAddedTo reports whether no program here reads the file, and those that write it only add to its end.
// Caller holds fileHandleMutex.
func (file *FileINode) onlyAddedTo() bool {
	for _, h := range file.activeHandles {
		if !h.fileFlags.IsWriteOnly() || h.fileFlags&fuse.OpenAppend == 0 {
			return false
		}
	}
	return true
}

// noReader reports whether a truncate to 0 takes the file from nobody here: no handle beside the one that
// truncates can read. Caller holds fileHandleMutex.
func (file *FileINode) noReader() bool {
	if len(file.activeHandles) == 1 {
		return true
	}
	for _, h := range file.activeHandles {
		if !h.fileFlags.IsWriteOnly() {
			return false
		}
	}
	return true
}

// onlyAppenders: every handle that can write was opened to append. Caller holds fileHandleMutex.
func (file *FileINode) onlyAppenders() bool {
	for _, h := range file.activeHandles {
		if !h.fileFlags.IsReadOnly() && h.fileFlags&fuse.OpenAppend == 0 {
			return false
		}
	}
	return true
}

// beginsWith is errNotJoined unless the first n bytes of both are the same.
func beginsWith(longer, file *os.File, n int64) error {
	a, b := make([]byte, 1<<16), make([]byte, 1<<16)
	for off := int64(0); off < n; {
		part := min(n-off, int64(len(a)))
		if m, err := longer.ReadAt(a[:part], off); int64(m) < part {
			if err == io.EOF {
				return errNotJoined
			}
			return err
		}
		if m, err := file.ReadAt(b[:part], off); int64(m) < part {
			return err
		}
		if !bytes.Equal(a[:part], b[:part]) {
			return errNotJoined
		}
		off += part
	}
	return nil
}

// joinBesideWriter runs before an open of a file that a program here holds for writing: when another
// client has saved it, and the program has only added rows, the shared copy takes that version first. At
// most one status every CacheAttrsTimeDuration, and none while an upload or a write of the file runs.
// Lock order: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) joinBesideWriter() {
	file.lockFileHandles()
	lrwfp, local := file.fileProxy.(*LocalRWFileProxy)
	now := file.FileSystem.Clock.Now()
	due := local && file.onlyAppenders() && file.heldForWriting() && now.After(file.sharedUntil)
	file.unlockFileHandles()
	if !due || file.unlinked.Load() || !file.dataMutex.TryLock() {
		return
	}
	defer file.unlockData()
	file.lockFileHandles()
	same := file.fileProxy == FileProxy(lrwfp)
	file.unlockFileHandles()
	if file.edited || file.copyOf.id == 0 || file.doubt.hidden != "" || !same || file.pendingDFSWriter != nil {
		return
	}
	current, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath())
	if err != nil {
		return // the open itself, or the next save, deals with it
	}
	file.lockFileHandles()
	file.sharedUntil = now.Add(CacheAttrsTimeDuration)
	file.unlockFileHandles()
	if file.copyOf.is(current) || current.Size > joinMaxBytes {
		return
	}
	if err := file.join(lrwfp); err != nil && err != errNotJoined {
		logger.Warn("Another client's version was not joined at an open", file.logInfo(logger.Fields{Operation: Open, Error: err}))
	}
}

// heldForWriting reports a handle that can write. Caller holds fileHandleMutex.
func (file *FileINode) heldForWriting() bool {
	for _, h := range file.activeHandles {
		if !h.fileFlags.IsReadOnly() {
			return true
		}
	}
	return false
}

// conflictName is where a version goes that could not be saved over another client's. In a folder that
// holds the parts of a table a tool reads every file, but none whose name begins with "_".
func (filesystem *FileSystem) conflictName(p, suffix string) string {
	dir, name := path.Dir(p), path.Base(p)
	if filesystem.holdsParts(dir) {
		name = "_" + name
	}
	if keep := maxNameBytes - len(suffix); len(name) > keep {
		for keep > 0 && !utf8.RuneStart(name[keep]) {
			keep--
		}
		name = name[:keep]
	}
	return path.Join(dir, name+suffix)
}

func (filesystem *FileSystem) holdsParts(dir string) bool {
	for _, part := range strings.Split(dir, "/") {
		if i := strings.Index(part, "="); i > 0 {
			return true
		}
	}
	for _, mark := range []string{"_delta_log", "_SUCCESS"} {
		if _, err := filesystem.getDFSConnector().Stat(path.Join(dir, mark)); err == nil {
			return true
		}
	}
	return false
}
