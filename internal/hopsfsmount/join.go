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

	"bazil.org/fuse"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// A program that keeps a file open and only adds rows to it, such as a log, and another client that
// saves the same file: both sides' rows stay. The mount takes the other client's version as its local
// copy and puts the rows that are not on HopsFS yet behind it. It does so only where no program here
// loses its footing: every handle that can write was opened to append, since another one may hold
// pages of the file in its memory, as a database does; and where a handle can read, their version has to
// begin with what the copy had from HopsFS. Else the save is a conflict, and both versions stay.

// joinMaxBytes is the largest version that is joined: the whole file is fetched for it, and saved again.
var joinMaxBytes uint64 = 64 << 20 // a variable for the tests

// joinsPerSave bounds how often one save starts again because the file changed once more meanwhile.
const joinsPerSave = 2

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
	file.onHopsFS, file.edited = st.Size(), false
	return nil
}

// join makes the version of p that HopsFS has now the file's local copy, with the bytes behind onHopsFS
// put after it. Every handle reads the new copy from here on. Nothing changes when it fails.
// Caller holds dataMutex.
func (file *FileINode) join(p string, lrwfp *LocalRWFileProxy) (Attrs, error) {
	file.lockFileHandles()
	appenders, readers := file.holders()
	file.unlockFileHandles()
	if file.edited || !appenders {
		return Attrs{}, errNotJoined
	}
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
	if err == nil && readers {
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
	if a, r := file.holders(); !a || r && !readers { // opened since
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

// holders tells whether every handle that can write was opened to append, and whether one can read.
// Caller holds fileHandleMutex.
func (file *FileINode) holders() (appenders, readers bool) {
	appenders = true
	for _, h := range file.activeHandles {
		appenders = appenders && (h.fileFlags.IsReadOnly() || h.fileFlags&fuse.OpenAppend != 0)
		readers = readers || !h.fileFlags.IsWriteOnly()
	}
	return appenders, readers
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

// joinBesideWriter runs before an open of a file that a program here holds for writing: when another
// client has saved it, and the program has only added rows, the shared copy takes that version first. At
// most one status every CacheAttrsTimeDuration, and none while an upload or a write of the file runs.
// Lock order: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) joinBesideWriter() {
	file.lockFileHandles()
	lrwfp, local := file.fileProxy.(*LocalRWFileProxy)
	now := file.FileSystem.Clock.Now()
	appenders, _ := file.holders()
	due := local && appenders && file.heldForWriting() && now.After(file.sharedUntil)
	file.unlockFileHandles()
	if !due || file.unlinked.Load() || !file.dataMutex.TryLock() {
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
func (file *FileINode) savedByAnother() bool {
	now := file.FileSystem.Clock.Now()
	if file.unlinked.Load() || !now.After(file.sharedUntil) || len(file.activeHandles) == 0 || file.heldForWriting() {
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
