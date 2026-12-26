// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"bazil.org/fuse"
	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// A program that keeps a file open and only adds rows to it, such as a log, and another client that
// saves the same file: both sides' rows stay. The mount takes the other client's version as its local
// copy and puts the rows that are not on HopsFS yet behind it. It does so only where no program here
// loses its footing, as every handle that can write was opened to append: another one may hold pages of
// the file in its memory, as a database does. And only where their version begins with what the copy has
// on HopsFS, so that no row saved here before is missing in it and no reader finds other bytes. Else the
// save is a conflict, and both versions stay.

// joinMaxBytes is the largest version that is joined: the whole file is fetched for it, and saved again.
var joinMaxBytes uint64 = 64 << 20 // a variable for the tests

// One save starts again because the file changed once more meanwhile: joinsPerSave times, and a small file up to
// joinsOfSmall times, as long as that sends no more than joinMaxBytes and ends in time. So two mounts that save one
// log all the time both have their turns.
const joinsPerSave = 2

var joinsOfSmall = 60 // a variable for the tests

// wbTurns is what a save has met: how often it started again behind another client's version, whether another mount took
// it over, and until when it goes on beyond joinsPerSave.
type wbTurns struct {
	joins     int
	takenOver bool
	until     time.Time
}

func (wb *WriteBehind) mayJoin(turns wbTurns, base *Attrs) bool {
	return turns.joins < joinsPerSave || turns.joins < joinsOfSmall && base != nil && uint64(turns.joins)*base.Size < joinMaxBytes &&
		wb.fs.Clock.Now().Before(turns.until)
}

// errNotJoined: a program here would find another file under its handle.
var errNotJoined = errors.New("the file is held in a way that keeps it as it is")

// errJoined: the local copy is of a newer version now, and the save starts again from there.
var errJoined = errors.New("another client's version was joined")

// setLocalCopy makes stagingFile the file's local copy, as HopsFS has it. Caller holds fileHandleMutex.
func (file *FileINode) setLocalCopy(stagingFile *os.File) error {
	st, err := stagingFile.Stat()
	if err != nil {
		return err
	}
	file.fileProxy = &LocalRWFileProxy{localFile: stagingFile, file: file}
	file.onHopsFS, file.edited, file.cut, file.refused = st.Size(), false, false, span{}
	return nil
}

// join makes the version of p that HopsFS has now the file's local copy, with the bytes behind onHopsFS
// put after it. Every handle reads the new copy from here on. Nothing changes when it fails.
// Caller holds dataMutex.
func (file *FileINode) join(p string, lrwfp *LocalRWFileProxy) (Attrs, error) {
	file.lockFileHandles()
	appenders := file.onlyAppenders()
	file.unlockFileHandles()
	if file.edited || !appenders {
		return Attrs{}, errNotJoined
	}
	file.FileSystem.joinMutex.Lock()
	defer file.FileSystem.joinMutex.Unlock()
	reader, err := file.FileSystem.getDFSConnector().OpenRead(p)
	if err != nil {
		return Attrs{}, err
	}
	defer reader.Close()
	sr, ok := reader.(statusReader)
	if !ok {
		return Attrs{}, syscall.ENOTSUP
	}
	theirs := sr.Status()
	if theirs.Size > joinMaxBytes {
		return Attrs{}, syscall.EFBIG
	}
	if err := file.checkDiskSpace(); err != nil {
		return Attrs{}, err
	}
	st, err := lrwfp.localFile.Stat()
	if err != nil {
		return Attrs{}, err
	}
	joined, err := file.newStagingFile(Flush, false, 0)
	if err != nil {
		return Attrs{}, err
	}
	n, err := copyWhole(joined, reader)
	if err == nil {
		err = beginsWith(joined, lrwfp.localFile, file.onHopsFS)
	}
	if err == nil {
		_, err = io.Copy(joined, io.NewSectionReader(lrwfp.localFile, file.onHopsFS, st.Size()-file.onHopsFS))
	}
	if err != nil {
		joined.Close()
		return Attrs{}, err
	}

	file.lockFileHandles()
	if !file.onlyAppenders() { // one was opened since
		file.unlockFileHandles()
		joined.Close()
		return Attrs{}, errNotJoined
	}
	old := lrwfp.localFile
	lrwfp.localFile = joined
	file.loadedBase = &theirs
	file.proxyInode.Store(0)
	file.unlockFileHandles()
	old.Close()
	added := st.Size() - file.onHopsFS
	file.onHopsFS = n
	if wb := file.FileSystem.WB; wb != nil {
		wb.joined(p, file, theirs, n+added)
	}
	file.updateAttrs(func(a *Attrs) {
		name, expires := a.Name, a.Expires
		*a = theirs
		a.Name, a.Expires, a.Size = name, expires, uint64(n+added)
	})
	if file.FileSystem.invalidateData != nil {
		go file.FileSystem.invalidateData(file) // it waits for pages in use, so not inside a request
	}
	logger.Info("Another client's version was joined with the rows added here", file.logInfo(logger.Fields{Operation: Flush, Bytes: added, FileSize: theirs.Size}))
	return theirs, nil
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

// noReader reports whether a truncate to 0 takes the file from nobody here: each program that has it open can
// write, and none can read, or there is only the one that truncates. Caller holds fileHandleMutex.
func (file *FileINode) noReader() bool {
	programs, reads := 0, false
	for _, h := range file.activeHandles {
		if h.mounts {
			continue
		}
		if h.fileFlags.IsReadOnly() {
			return false
		}
		programs++
		reads = reads || !h.fileFlags.IsWriteOnly()
	}
	return !reads || programs == 1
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

// joined gives p's entry the version its local copy is of now.
func (wb *WriteBehind) joined(p string, file *FileINode, theirs Attrs, size int64) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	if e, ok := wb.entries[p]; ok && e.file == file {
		e.base = &theirs
		if e.counted {
			wb.count(e, size)
		}
	}
}

// inDoubt: a save of p was sent to HopsFS, and nobody knows whether it ran.
func (wb *WriteBehind) inDoubt(p string) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e, ok := wb.entries[p]
	return ok && e.doubt != nil
}

// settleDoubt ends the doubt about the version whose rename may have run. Its hidden file is moved away first, so that
// a rename that arrives late finds nothing. When that works, or another mount had moved it, the save has not landed.
// When the path holds the version, it has. Else it landed and was replaced, or an older mount deleted its hidden
// file: our rows may be in the other version or not, so nothing is joined, and the conflict file takes ours.
// Caller holds file.dataMutex.
func (wb *WriteBehind) settleDoubt(e *wbEntry, p string, base *Attrs) (*Attrs, error) {
	doubt, file, tomb := e.doubt, e.file, tombOf(e.doubtTemp)
	if doubt == nil {
		return base, nil
	}
	moved := wb.fs.getDFSConnector().Rename2(e.doubtTemp, tomb, hdfs.RENAME_OPTION_NONE)
	if moved != nil && moved != syscall.ENOENT {
		return base, moved
	}
	current, err := wb.fs.getDFSConnector().Stat(p)
	if err != nil && err != syscall.ENOENT {
		return base, err
	}
	landed := moved != nil && err == nil && current.Inode == doubt.Inode
	if moved != nil && !landed {
		if _, moved = wb.fs.getDFSConnector().Stat(tomb); moved != nil && moved != syscall.ENOENT {
			return base, moved
		}
	}
	switch {
	case landed:
		base = doubt
		file.lockFileHandles()
		file.loadedBase = doubt
		file.unlockFileHandles()
		file.onHopsFS = int64(doubt.Size)
	case moved == nil:
		wb.removeTemp(tomb)
	default:
		file.edited = true
	}
	wb.mu.Lock()
	e.doubt, e.doubtTemp, e.base = nil, "", base
	wb.mu.Unlock()
	return base, nil
}

// hopsFSAway reports an error that says nothing of the file: the same call may pass at the next save.
func hopsFSAway(err error) bool {
	var cf *connectionFailure
	return errors.As(err, &cf) || err == syscall.EBUSY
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
	if !due || file.FileSystem.WB == nil || file.unlinked.Load() || !file.dataMutex.TryLock() {
		return
	}
	defer file.unlockData()
	file.lockFileHandles()
	base, same := file.loadedBase, file.fileProxy == lrwfp
	file.unlockFileHandles()
	if file.edited || base == nil || !same {
		return
	}
	p := file.AbsolutePath()
	if file.FileSystem.WB.inDoubt(p) {
		return // the version there may be our own: the next save finds out
	}
	current, err := file.FileSystem.getDFSConnector().Stat(p)
	if err != nil {
		return // the open itself, or the next save, deals with it
	}
	file.lockFileHandles()
	file.sharedUntil = now.Add(CacheAttrsTimeDuration)
	file.unlockFileHandles()
	if sameVersion(current, *base) || current.Size > joinMaxBytes {
		return
	}
	if _, err := file.join(p, lrwfp); err != nil && err != errNotJoined {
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

// savedByAnother reports whether another client has saved the file since the copy that its handles share
// was taken. Only for a file that is held for reading alone: they keep their file, and the open gets the
// new one through a new node. At most one status every CacheAttrsTimeDuration. Caller holds fileHandleMutex.
func (file *FileINode) savedByAnother(writes bool) bool {
	now := file.FileSystem.Clock.Now()
	if file.unlinked.Load() || !writes && !now.After(file.sharedUntil) || len(file.activeHandles) == 0 || file.heldForWriting() {
		return false
	}
	p := file.AbsolutePath()
	if wb := file.FileSystem.WB; wb != nil && wb.pending(p) {
		return false // our own save is on its way
	}
	var held Attrs
	switch proxy := file.fileProxy.(type) {
	case *RemoteROFileProxy:
		if sr, ok := proxy.hdfsReader.(statusReader); ok {
			held = sr.Status()
		}
	case *LocalRWFileProxy:
		if file.loadedBase != nil {
			held = *file.loadedBase
		}
	}
	if held.Inode == 0 {
		return false
	}
	current, err := file.FileSystem.getDFSConnector().Stat(p)
	if err != nil {
		return err == syscall.ENOENT
	}
	if !sameVersion(current, held) {
		return true
	}
	file.sharedUntil = now.Add(CacheAttrsTimeDuration)
	return false
}

// conflictName is where a version goes that could not be saved over another client's. In a folder that
// holds the parts of a table a tool reads every file, but none whose name begins with "_".
func (wb *WriteBehind) conflictName(p, suffix string) string {
	dir, name := path.Dir(p), path.Base(p)
	if wb.holdsParts(dir) {
		name = "_" + name
	}
	return path.Join(dir, nameWithSuffix(name, suffix))
}

func (wb *WriteBehind) holdsParts(dir string) bool {
	for _, part := range strings.Split(dir, "/") {
		if i := strings.Index(part, "="); i > 0 {
			return true
		}
	}
	for _, mark := range []string{"_delta_log", "_SUCCESS"} {
		if _, err := wb.fs.getDFSConnector().Stat(path.Join(dir, mark)); err == nil {
			return true
		}
	}
	return false
}
