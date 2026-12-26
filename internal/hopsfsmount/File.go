// Copyright (c) Microsoft. All rights reserved.
// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"golang.org/x/net/context"
	"golang.org/x/sys/unix"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Lock weight ordering (must be followed to avoid deadlocks):
//
//	dataMutex       (weight 3) - serializes I/O operations (read/write/truncate/flush)
//	fileMutex       (weight 2) - serializes Open, Attr and metadata Setattr requests
//	fileHandleMutex (weight 1) - protects activeHandles and fileProxy lifecycle
//	attrMu          (weight 0) - protects the cached Attrs and parent (attrCache)
//
// Rule: A goroutine holding a lock can only acquire locks with LOWER weight.
// Note: dataMutex and fileMutex are independent (never nested with each other).
//
// Valid lock acquisitions:
//   - dataMutex (3) → fileHandleMutex (1)
//   - fileMutex (2) → fileHandleMutex (1)
//   - any lock, a directory's included → attrMu (0)
//   - Any lock alone
//
// INVALID (will cause deadlock):
//   - fileHandleMutex (1) → dataMutex (3)
//   - fileHandleMutex (1) → fileMutex (2)
//   - dataMutex (3) → fileMutex (2) or vice versa
//   - attrMu (0) → any lock
type FileINode struct {
	FileSystem *FileSystem // pointer to the FieSystem which owns this file
	attrCache              // cached attributes and parent directory

	activeHandles    []*FileHandle // list of opened file handles
	fileMutex        sync.Mutex    // serializes Open, Attr and metadata Setattr requests
	fileProxy        FileProxy     // file proxy. Could be LocalRWFileProxy or RemoteFileProxy
	fileHandleMutex  sync.Mutex    // mutex for activeHandles slice and fileProxy lifecycle
	toldSize         atomic.Uint64 // the size the kernel was told last
	proxyInode       atomic.Uint64 // the file on HopsFS that fileProxy was loaded from, 0 once this mount wrote to it
	dataMutex        sync.Mutex    // mutex for all I/O operations (read/write/truncate/flush) and isDirty flag
	isDirty          bool          // tracks if file has unflushed writes (protected by dataMutex)
	pendingDFSWriter HdfsWriter    // Writer from initial create, reused on first flush to avoid redundant Remove+Recreate
	loadedBase       *Attrs        // HopsFS status the staged content was loaded from, or landed as; set while loading (no writer yet), then under dataMutex
	onHopsFS         int64         // the local copy's bytes up to here are in a version on HopsFS, and those behind it were added here; set as loadedBase is
	edited           bool          // the local copy has had another change than an append since it was a version on HopsFS; set as loadedBase is
	cut              bool          // a program made the file shorter than HopsFS has it, to write it anew; protected by dataMutex
	refused          span          // the bytes of it that the quota refused and that are still missing, so no save of it lands
	sharedUntil      time.Time     // until then an open beside another one shares its copy unasked (protected by fileHandleMutex)
	trackedNode

	// The file's name was deleted, or given to another file by a rename, through this mount. What
	// a handle still open writes stays local: the path may be another file's, so nothing uses it
	// for this one any more. Set once HopsFS has made the change, with write-behind under dataMutex.
	unlinked atomic.Bool

	readAccessCheckedPath string    // path the last passed checkReadAccess was for (protected by fileMutex)
	readAccessCheckedAt   time.Time // when it passed (protected by fileMutex)
	writeAccess           passedCheck
}

// Verify that *File implements necesary FUSE interfaces
var _ fs.Node = (*FileINode)(nil)
var _ fs.NodeOpener = (*FileINode)(nil)
var _ fs.NodeFsyncer = (*FileINode)(nil)
var _ fs.NodeSetattrer = (*FileINode)(nil)
var _ fs.NodeRegistrar = (*FileINode)(nil)

// Retuns absolute path of the file in HDFS namespace
func (file *FileINode) AbsolutePath() string {
	name, parent := file.nameAndParent()
	return path.Join(parent.AbsolutePath(), name)
}

// Responds to the FUSE file attribute request
// Lock order: fileMutex (2) → fileHandleMutex (1)
func (file *FileINode) Attr(ctx context.Context, a *fuse.Attr) error {
	if err := file.takeUploadError(); err != nil {
		return err
	}
	file.lockFile()
	defer file.unlockFile()

	// Check fileProxy under fileHandleMutex to avoid race with closeStaging()
	file.lockFileHandles()
	lrwfp, hasLocalProxy := file.fileProxy.(*LocalRWFileProxy)
	if hasLocalProxy {
		// Keep lock held while we stat to prevent close race
		fileInfo, err := lrwfp.localFile.Stat()
		file.unlockFileHandles()
		if err != nil {
			logger.Warn("stat failed on staging file", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), Error: err})
			return err
		}
		file.updateAttrs(func(attrs *Attrs) {
			attrs.Size = uint64(fileInfo.Size())
			attrs.Mtime = fileInfo.ModTime()
		})
		attrs := file.shownAttrs()
		file.toldSize.Store(attrs.Size)
		return attrs.ConvertAttrToFuse(a)
	}
	file.unlockFileHandles()

	// No local proxy - use cache or fetch from backend
	if !file.unlinked.Load() && file.FileSystem.Clock.Now().After(file.attrs().Expires) {
		err := refreshAttrsFromParent(&file.attrCache, file, GetattrFile)
		if err != nil {
			if err == syscall.ENOENT {
				// A file this mount knew has gone from the backend: the one
				// ENOENT on a known file, so it is logged at the default level.
				logger.Warn("Known file not found on backend", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), Error: err})
				return syscall.ESTALE // see Open: a call by name looks the name up again
			}
			return err
		}
	} else {
		cached := file.attrs()
		logger.Info("Stat successful. Returning from Cache ", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), FileSize: cached.Size, IsDir: cached.Mode.IsDir(), IsRegular: cached.Mode.IsRegular()})
	}
	attrs := file.shownAttrs()
	file.toldSize.Store(attrs.Size)
	return attrs.ConvertAttrToFuse(a)
}

// Responds to the FUSE file open request (creates new file handle)
// Lock order: fileMutex (2) → fileHandleMutex (1) via NewFileHandle
func (file *FileINode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fs.Handle, error) {
	file.joinBesideWriter()
	file.lockFile()
	defer file.unlockFile()

	logger.Debug("Opening file", logger.Fields{Operation: Open, Path: file.AbsolutePath(), Flags: req.Flags, FileSize: file.attrs().Size})
	if wb := file.FileSystem.WB; wb != nil {
		if !req.Flags.IsReadOnly() && wb.isFenced() {
			return nil, syscall.EROFS
		}
		if err := file.takeUploadError(); err != nil {
			return nil, err
		}
	}
	if !req.Flags.IsReadOnly() {
		if err := file.checkWriteAccess(); err != nil {
			return nil, err
		}
	}
	handle, err := file.NewFileHandle(true, req.Flags)
	if file.unlinked.Load() && !file.heldBeside(handle) {
		// Deleted between the kernel's lookup and this open: ESTALE has it look the name up again.
		if handle != nil {
			file.RemoveHandle(handle)
		}
		return nil, syscall.ESTALE
	}
	if err == syscall.ENOENT && !file.owesSave() {
		// Another client deleted it, and the kernel still has the name. ESTALE has it look the name up
		// again, and make the file when the program asked for that.
		file.leaveFolder()
		return nil, syscall.ESTALE
	}
	if err != nil {
		logger.Error("Opening file failed", logger.Fields{Operation: Open, Path: file.AbsolutePath(), Flags: req.Flags, FileSize: file.attrs().Size, Error: err})
		return nil, err
	}

	// if page cache is not enabled then read directly from HopsFS
	if !EnablePageCache {
		resp.Flags = fuse.OpenDirectIO
	}
	if size := file.attrs().Size; size != file.toldSize.Load() && file.FileSystem.invalidateAttr != nil {
		// Another client has changed the file since the kernel asked. A program reads as many bytes as
		// fstat gives, and with the page cache the kernel cuts a read at the size it knows.
		if err := file.FileSystem.invalidateAttr(file); err != nil && err != fuse.ErrNotCached {
			logger.Warn("Failed to tell the kernel a file's new size", logger.Fields{Operation: Open, Path: file.AbsolutePath(), FileSize: size, Error: err})
		}
	}

	resp.Handle = fuse.HandleID(handle.fhID)

	// Note: handle is already added to activeHandles inside NewFileHandle
	return handle, nil
}

// heldBeside reports whether a handle other than handle holds the file.
func (file *FileINode) heldBeside(handle *FileHandle) bool {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	for _, h := range file.activeHandles {
		if h != handle {
			return true
		}
	}
	return false
}

// takeUploadError is the error of the file's failed upload, once.
func (file *FileINode) takeUploadError() error {
	if wb := file.FileSystem.WB; wb != nil && !file.unlinked.Load() {
		return wb.takeError(file.AbsolutePath())
	}
	return nil
}

// owesSave reports whether a program here writes the file, or a save of it is on its way. The file keeps
// its node in the folder then: a delete, a rename and a create find it there, and with a second node its
// save would meet what that one holds.
func (file *FileINode) owesSave() bool {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	return file.heldForWriting() || file.FileSystem.WB != nil && file.FileSystem.WB.pending(file.AbsolutePath())
}

// Unregisters an opened file handle
// Lock order: fileHandleMutex (1) alone
// Called from Release which holds dataMutex (3), so order is: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) RemoveHandle(handle *FileHandle) {
	file.lockFileHandles()
	defer file.unlockFileHandles()

	for i, h := range file.activeHandles {
		if h == handle {
			file.activeHandles = append(file.activeHandles[:i], file.activeHandles[i+1:]...)
			break
		}
	}

	//close the staging file if it is the last handle
	if len(file.activeHandles) == 0 {
		file.closeStaging()
	} else {
		logger.Trace("Staging file is not closed.", file.logInfo(logger.Fields{Operation: Close}))
	}
}

// close staging file
// Called with fileHandleMutex held by RemoveHandle()
// Note: pendingDFSWriter is not closed here: Flush closes it, or Release when
// no Flush did.
func (file *FileINode) closeStaging() {
	// A file write-behind has not landed keeps its staged copy: the upload reads it.
	if wb := file.FileSystem.WB; wb != nil && wb.retain(file, file.isDirty) {
		return
	}
	if file.fileProxy != nil { // if not already closed
		cached := false
		// If caching is enabled and this is a LocalRWFileProxy, add to cache, as the version that the copy
		// is of. The node may have a later one by now: a listing gives it what another client saved.
		if lrwfp, ok := file.fileProxy.(*LocalRWFileProxy); ok && StagingCache != nil && !file.unlinked.Load() && !file.isDirty && file.loadedBase != nil {
			stat, statErr := lrwfp.localFile.Stat()
			localPath := lrwfp.localFile.Name()
			if statErr == nil && localPath != "" {
				StagingCache.Put(file.AbsolutePath(), lrwfp.localFile, stat.Size(), file.loadedBase.Mtime, file.loadedBase.Inode)
				cached = true
			}
		}

		if !cached {
			err := file.fileProxy.Close()
			if err != nil {
				logger.Error("Failed to close staging file", file.logInfo(logger.Fields{Operation: Close, Error: err}))
			}
		}
		file.fileProxy = nil
		file.proxyInode.Store(0)
		// Note: Don't reset isDirty here - it's protected by dataMutex, not fileHandleMutex
		// isDirty should only be cleared by successful flush (which holds dataMutex)
		logger.Info("Staging file is closed", file.logInfo(logger.Fields{Operation: Close}))
	}
}

// closeDroppedStaging closes the staged copy of a file whose write-behind entry was dropped
// (unlinked, or replaced by a rename) once no handle holds it. Not closeStaging: the staging cache would
// keep bytes of a path that no longer exists.
// Lock order: fileHandleMutex (1) alone
func (file *FileINode) closeDroppedStaging() {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	if len(file.activeHandles) > 0 || file.fileProxy == nil {
		return
	}
	if err := file.fileProxy.Close(); err != nil {
		logger.Error("Failed to close staging file", file.logInfo(logger.Fields{Operation: Remove, Error: err}))
	}
	file.fileProxy = nil
}

// lockForUnlink takes dataMutex for a delete of the file, or a rename over it: held until the file
// is marked, no write, close or upload of it runs in between. An upload already running ends
// first. With write-behind it is EBUSY past WriteBehindWait. Without, the change goes on after
// syncUnlinkWait, since the folder's lookups wait too, and the close that still uploads finds the
// mark before its next attempt. The caller unlocks when locked.
func (file *FileINode) lockForUnlink() (locked bool, err error) {
	wait := syncUnlinkWait
	if file.FileSystem.WB != nil {
		wait = WriteBehindWait
	}
	if lockBy(&file.dataMutex, time.Now().Add(wait)) {
		return true, nil
	}
	if file.FileSystem.WB != nil {
		return false, syscall.EBUSY
	}
	return false, nil
}

// Past it, the upload attempt already running can still bring the file back, or end a file made
// there since, as HopsFS completes a file by path.
const syncUnlinkWait = 5 * time.Second

// closePendingWriter ends the writer a new file keeps from its create, once HopsFS deleted or
// replaced the file: a refused change must leave it to the file's close. HopsFS completes a file by
// path, so it runs before this mount can make another file there. Caller holds dataMutex.
func (file *FileINode) closePendingWriter() {
	if w := file.pendingDFSWriter; w != nil {
		file.pendingDFSWriter = nil
		if err := w.Close(); err != nil {
			logger.Warn("Closed the DFS writer of a deleted file", file.logInfo(logger.Fields{Operation: Close, Error: err}))
		}
	}
}

// unlink records that p, the file's path, is no longer its name: its pending upload is dropped,
// and a handle still open reads and writes the staged copy until its close. locked: the caller
// holds dataMutex, as with write-behind it always does.
func (file *FileINode) unlink(p string, locked bool) {
	if locked {
		file.closePendingWriter()
	}
	file.unlinked.Store(true)
	if wb := file.FileSystem.WB; wb != nil {
		wb.unlinked(p, file)
		file.closeDroppedStaging()
	}
}

// Marks file as dirty (has unflushed writes)
// Must be called with dataMutex held
func (file *FileINode) markDirty() {
	file.isDirty = true
	file.proxyInode.Store(0)
}

// Flushes file to DFS if dirty
// Lock order: dataMutex (3) held by caller → fileHandleMutex (1) via flushAttempt
func (file *FileINode) flushToDFS(operation string) error {
	if file.unlinked.Load() {
		file.isDirty = false
		return nil
	}
	if wb := file.FileSystem.WB; wb != nil {
		if !file.isDirty {
			return nil
		}
		size, err := file.stagedSize()
		if err != nil {
			return err
		}
		file.isDirty = false
		_, err = wb.enqueue(file, size)
		if err == nil && !file.refused.empty() {
			err = syscall.EDQUOT
		}
		return err
	}
	// Check dirty flag (already protected by dataMutex held by caller)
	if !file.isDirty {
		// If there's a pending writer from file creation (e.g. touch or empty file),
		// close it synchronously here in Flush (not in async Release) to ensure the
		// file is complete in HDFS before any subsequent rename/read operations.
		if file.pendingDFSWriter != nil {
			err := file.pendingDFSWriter.Close()
			file.pendingDFSWriter = nil
			if err != nil {
				logger.Error("Failed to close pending DFS writer during flush", file.logInfo(logger.Fields{Operation: operation, Error: err}))
				return err
			}
		}
		logger.Info("Upload to DFS. Ignoring request as no data has changed", file.logInfo(logger.Fields{Operation: operation}))
		return nil
	}

	if !file.refused.empty() {
		return syscall.EDQUOT // see errCut
	}

	logger.Debug("Uploading to DFS", file.logInfo(logger.Fields{Operation: operation}))
	defer file.InvalidateMetadataCache()

	op := file.FileSystem.RetryPolicy.StartOperation()
	for {
		if file.unlinked.Load() { // since the attempt before
			file.isDirty = false
			return nil
		}
		logger.Debug("Flush Attempt", file.logInfo(logger.Fields{Operation: operation}))
		err := file.flushAttempt(operation)
		logger.Debug("Flush Attempt completed", file.logInfo(logger.Fields{Operation: operation}))
		if err == io.EOF || IsSuccessOrNonRetriableError(err) || !op.ShouldRetry("Flush() %s", err) {
			if err == nil {
				// Clear dirty flag on success (protected by dataMutex)
				file.isDirty = false
			}
			return err
		}
		// Reconnect and try again, unless the namenode answered over a healthy
		// connection with a subtree lock: closing the shared client then only
		// cuts the connection under every open reader.
		if needsReconnect(err) {
			file.FileSystem.getDFSConnector().Close()
		}
		logger.Warn("Failed to copy file to DFS", file.logInfo(logger.Fields{Operation: operation}))
	}
}

// Single flush attempt to DFS
// Lock order: dataMutex (3) held by caller → fileHandleMutex (1)
func (file *FileINode) flushAttempt(operation string) error {
	file.lockFileHandles()
	lrwfp, ok := file.fileProxy.(*LocalRWFileProxy)
	if !ok {
		file.unlockFileHandles()
		// Not a local RW proxy, nothing to flush
		return nil
	}
	file.unlockFileHandles()

	// If we have a pending writer from initial file creation, reuse it directly.
	// This avoids the redundant Close+Remove+Recreate cycle for new files.
	var w HdfsWriter
	if file.pendingDFSWriter != nil {
		w = file.pendingDFSWriter
		file.pendingDFSWriter = nil
		logger.Info("Reusing pending DFS writer from file creation", file.logInfo(logger.Fields{Operation: operation}))
	} else {
		// Retry path or subsequent flush: delete the file and recreate.
		// We cannot rely on the overwrite functionality of CreateFile API.
		// For example if the file has permission set to 444 then we can not overwrite it.
		err := file.FileSystem.getDFSConnector().Remove(file.AbsolutePath())
		if err != nil {
			// may be this is a retry and the file has already been deleted
			// log error and continue
			logger.Warn("Unable to delete the file during flush.", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		}

		var createErr error
		cached := file.attrs()
		w, createErr = file.FileSystem.getDFSConnector().CreateFileWithGroup(file.AbsolutePath(), cached.Mode, true, cached.DFSGroupName)
		if createErr != nil {
			logger.Error("Error creating file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: createErr}))
			return createErr
		}
	}

	//open the file for reading and upload to DFS
	err := lrwfp.SeekToStart()
	if err != nil {
		logger.Error("Unable to seek to the beginning of the temp file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}

	uploadStartTime := time.Now()
	written := uint64(0)
	b := make([]byte, 65536) // Allocate buffer once and reuse
	for {
		nr, err := lrwfp.Read(b)
		if err != nil && err != io.EOF {
			logger.Error("Failed to read from staging file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
			return err
		}

		if nr > 0 {
			nw, err := w.Write(b[:nr])
			if err != nil {
				logger.Error("Failed to write to DFS.", file.logInfo(logger.Fields{Operation: operation, Error: err}))
				closeErr := w.Close()
				if closeErr != nil {
					logger.Error("Failed to write to DFS. Close failed", file.logInfo(logger.Fields{Operation: operation, Error: closeErr}))
				}
				return err
			}

			if nr != nw {
				logger.Error(fmt.Sprintf("Incorrect bytes read/written. Bytes reads %d, %d", nr, nw),
					file.logInfo(logger.Fields{Operation: operation, Error: err}))
				w.Close()
				return syscall.EIO
			}

			written += uint64(nw)
		}

		if err != nil && err == io.EOF {
			break
		}
	}

	err = w.Close()
	if err != nil {
		logger.Error("Failed to close file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}

	uploadDuration := time.Since(uploadStartTime)
	throughputMBps := float64(written) / 1024 / 1024 / uploadDuration.Seconds()
	logger.Info(fmt.Sprintf("Uploaded to DFS in %v (%.2f MB/s)", uploadDuration, throughputMBps),
		file.logInfo(logger.Fields{Operation: operation, Bytes: written}))

	file.updateAttrs(func(attrs *Attrs) { attrs.Size = written })

	// Stat the file to get the server-assigned mtime after upload
	// This is needed for cache validation on subsequent reads
	file.loadedBase = nil
	if StagingCache != nil {
		upstreamInfo, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath())
		if err != nil {
			logger.Warn("Failed to stat file after upload, mtime may be stale", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		} else {
			file.updateAttrs(func(attrs *Attrs) {
				attrs.Mtime = upstreamInfo.Mtime
				attrs.Size = upstreamInfo.Size
				attrs.Inode = upstreamInfo.Inode
			})
			file.loadedBase = &upstreamInfo
		}
	}

	return nil
}

// Responds to the FUSE Fsync request
// Lock order: dataMutex (3) → fileHandleMutex (1) via flushToDFS
func (file *FileINode) Fsync(ctx context.Context, req *fuse.FsyncRequest) error {
	if file.FileSystem.WB != nil {
		return file.fsyncWriteBehind()
	}
	// If delaySyncUntilClose is enabled, skip fsync until file close
	if file.FileSystem.DelaySyncUntilClose {
		logger.Debug("Fsync deferred until close", file.logInfo(logger.Fields{Operation: Fsync}))
		return nil
	}

	logger.Info("Fsync file", file.logInfo(logger.Fields{Operation: Fsync}))
	file.lockData()
	defer file.unlockData()
	return file.flushToDFS(Fsync)
}

// Write-behind fsync: queue the file's dirty content, or retry its failed upload, and wait
// until that generation landed. delaySyncUntilClose does not apply: fsync is the durability point.
func (file *FileINode) fsyncWriteBehind() error {
	wb := file.FileSystem.WB
	path := file.AbsolutePath()
	file.lockData()
	if file.unlinked.Load() {
		file.unlockData()
		return nil
	}
	var gen uint64
	if file.isDirty {
		size, err := file.stagedSize()
		if err != nil {
			file.unlockData()
			return err
		}
		file.isDirty = false
		if gen, err = wb.enqueue(file, size); err != nil {
			file.unlockData()
			return err
		}
	} else {
		var ok bool
		if gen, ok = wb.fsyncGen(file); !ok {
			file.unlockData()
			return nil
		}
	}
	file.unlockData()
	return wb.await(file, path, gen)
}

// Invalidates metadata cache, so next ls or stat gives up-to-date file attributes
func (file *FileINode) InvalidateMetadataCache() {
	logger.Debug("InvalidateMetadataCache ", file.logInfo(logger.Fields{}))
	expired := file.FileSystem.Clock.Now().Add(-1 * time.Second)
	file.updateAttrs(func(attrs *Attrs) { attrs.Expires = expired })
}

// Responds on FUSE Chmod request
// Lock order: fileHandleMutex (1) alone for size change, fileMutex (2) alone for other attrs
func (file *FileINode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	logger.Debug("Setattr request received: ", logger.Fields{Operation: Setattr})

	if file.unlinked.Load() && !req.Valid.Size() {
		return file.setattrUnlinked(req)
	}

	if wb := file.FileSystem.WB; wb != nil {
		if req.Valid.Size() && wb.isFenced() {
			return syscall.EROFS
		}
		if req.Valid.Mode() || req.Valid.Uid() || req.Valid.Gid() {
			// HopsFS changes what it has: queue content written and not closed (a new file's
			// first upload creates it), then wait for it.
			if err := file.queueIfDirty(); err != nil {
				return err
			}
			if err := wb.settle(file.AbsolutePath()); err != nil {
				return err
			}
		}
	}

	if req.Valid.Size() && !req.Valid.Handle() {
		// truncate(2), or an open with O_TRUNC, whose OPEN came just before.
		logger.Info("Truncate without a file handle", file.logInfo(logger.Fields{Operation: Setattr, Bytes: req.Size}))
		if err := file.truncateWithoutHandle(ctx, int64(req.Size)); err != nil {
			logger.Warn("Truncate without a file handle failed", file.logInfo(logger.Fields{Operation: Setattr, Bytes: req.Size, Error: err}))
			return err
		}
		resp.Attr.Size = req.Size
		file.updateAttrs(func(attrs *Attrs) { attrs.Size = req.Size })
		return nil
	}

	if req.Valid.Size() {
		logger.Info("Truncate on a file handle", file.logInfo(logger.Fields{Operation: Setattr, Bytes: req.Size}))
		// Take a snapshot of handles and release lock before dispatching
		// This avoids deadlock when handle methods call upgradeHandleForWriting()
		file.lockFileHandles()
		handles := make([]*FileHandle, len(file.activeHandles))
		copy(handles, file.activeHandles)
		file.unlockFileHandles()

		logger.Info(fmt.Sprintf("Dispatching truncate request to all open handles: %d", len(handles)), logger.Fields{Operation: Setattr})
		var err_out error = nil
		for _, handle := range handles {
			err := handle.Truncate(int64(req.Size))
			if err != nil {
				err_out = err
			}
			resp.Attr.Size = req.Size
			file.updateAttrs(func(attrs *Attrs) { attrs.Size = req.Size })
		}
		return err_out
	}

	if req.Valid.Mode() && req.Mode != file.attrs().Mode || req.Valid.Uid() || req.Valid.Gid() {
		if err := file.checkNameIsItsOwn(); err != nil {
			return err
		}
	}

	// For other setattr operations, use fileMutex to protect metadata
	file.lockFile()
	defer file.unlockFile()

	path := file.AbsolutePath()

	if req.Valid.Mode() || req.Valid.Uid() || req.Valid.Gid() {
		file.readAccessCheckedPath = ""
		defer file.writeAccess.forget()
	}
	if req.Valid.Mode() {
		if err := ChmodOp(&file.attrCache, file.FileSystem, path, req, resp); err != nil {
			return err
		}
	}

	if req.Valid.Uid() || req.Valid.Gid() {
		if err := SetAttrChownOp(&file.attrCache, file.FileSystem, path, req, resp); err != nil {
			return err
		}
	}

	if err := UpdateTS(&file.attrCache, file.FileSystem, path, req, resp); err != nil {
		return err
	}

	return nil
}

// checkNameIsItsOwn is ESTALE when a handle holds the file and another client gave its name to another
// file: HopsFS changes a mode or an owner by name, so the change would go to that one. The kernel looks
// the name up again for a chmod by name, and a program that has the file open gets the error.
// Lock order: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) checkNameIsItsOwn() error {
	id := file.openID()
	if id == 0 {
		return nil
	}
	named, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath())
	if err != nil {
		return err
	}
	if err := sameFile(id, named.Inode); err != nil {
		file.leaveFolder()
		return err
	}
	return nil
}

// openID is the id on HopsFS of the file that the open handles hold, 0 when there is none or it is not known.
func (file *FileINode) openID() uint64 {
	file.lockData()
	defer file.unlockData()
	file.lockFileHandles()
	defer file.unlockFileHandles()
	if len(file.activeHandles) == 0 {
		return 0
	}
	if id := file.proxyInode.Load(); id != 0 {
		return id
	}
	if file.loadedBase != nil { // once this mount wrote to the file
		return file.loadedBase.Inode
	}
	return 0
}

// setattrUnlinked changes the mode and times of a deleted file that a handle still holds: here only.
func (file *FileINode) setattrUnlinked(req *fuse.SetattrRequest) error {
	file.updateAttrs(func(attrs *Attrs) {
		if req.Valid.Mode() {
			attrs.Mode = req.Mode
		}
		if req.Valid.Uid() {
			attrs.Uid = req.Uid
		}
		if req.Valid.Gid() {
			attrs.Gid = req.Gid
		}
		if req.Valid.Mtime() {
			attrs.Mtime = req.Mtime
		}
	})
	return nil
}

// truncateWithoutHandle changes the file's size for a request that names no open handle. The
// open handles may all be gone, closed with their RELEASE still to come, or read only, so the
// change goes through a handle of the mount's own, which also keeps the staged copy open. It is
// published here unless a handle that can write still gets a FLUSH: after an open with O_TRUNC
// the writer's close publishes the file once, with its bytes; a truncate(2) of a file another
// process holds open for writing reaches HopsFS at that process's close, and a drain does not
// wait for it.
// Lock order: fileMutex (2) alone, then dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) truncateWithoutHandle(ctx context.Context, size int64) error {
	if err := file.takeUploadError(); err != nil {
		return err
	}

	file.lockFile()
	if err := file.checkWriteAccess(); err != nil {
		file.unlockFile()
		return err
	}
	file.lockFileHandles()
	another := file.fileProxy != nil && file.savedByAnother(true)
	if another {
		file.leaveFolder()
	}
	file.unlockFileHandles()
	if another {
		file.unlockFile()
		return syscall.ESTALE // as in NewFileHandle
	}
	own, err := file.NewFileHandle(true, fuse.OpenReadOnly)
	gone := file.unlinked.Load() && !file.heldBeside(own) // as in Open
	if gone && own != nil {
		file.RemoveHandle(own)
	}
	file.unlockFile()
	if gone {
		return syscall.ESTALE
	}
	if err != nil {
		return err
	}
	defer own.Release(ctx, nil)
	file.lockFileHandles()
	own.mounts = true
	file.unlockFileHandles()

	file.lockData()
	defer file.unlockData()
	if err := file.upgradeHandleForWriting(Truncate, false, size == 0); err != nil {
		return err
	}
	file.edited = true
	if wb := file.FileSystem.WB; wb != nil {
		if err := wb.admit(file); err != nil {
			return err
		}
	}
	if _, err := file.fileProxy.Truncate(size); err != nil {
		return err
	}
	file.cutTo(size)
	file.markDirty()
	if file.writerOwesFlush() {
		return nil
	}
	return file.flushToDFS(Setattr)
}

// Whether an open handle still gets a FLUSH that publishes the file. Caller holds dataMutex.
func (file *FileINode) writerOwesFlush() bool {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	for _, handle := range file.activeHandles {
		if handle.owed {
			return true
		}
	}
	return false
}

func (file *FileINode) Register() bool {
	return file.FileSystem.tracker.register(&file.trackedNode, false)
}

// Unregister runs with the FUSE server's node table locked. The pending check
// takes attrMu and write-behind's lock, both leaves, and does no I/O.
func (file *FileINode) Unregister() {
	keep := file.hasPendingUpload()
	file.FileSystem.tracker.unregister(&file.trackedNode, false, keep)
}

// hasPendingUpload reports whether write-behind holds an entry for the file's
// current path: a lookup must then find this node, not HopsFS.
func (file *FileINode) hasPendingUpload() bool {
	wb := file.FileSystem.WB
	return wb != nil && !file.unlinked.Load() && wb.pending(file.AbsolutePath())
}

// Lock order: fileHandleMutex (1) alone
func (file *FileINode) countActiveHandles() int {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	return len(file.activeHandles)
}

// inUse reports whether the file has an open handle or is being opened or
// closed right now. It never waits: an open holds fileHandleMutex for the
// length of a download.
func (file *FileINode) inUse() bool {
	if !file.fileHandleMutex.TryLock() {
		return true
	}
	defer file.fileHandleMutex.Unlock()
	return len(file.activeHandles) > 0
}

// inode is the file that an existing one has to be, 0 for any: see sameFile.
func (file *FileINode) createStagingFile(operation string, existsInDFS bool, inode uint64) (*os.File, error) {
	if file.fileProxy != nil {
		return nil, nil // there is already an active handle.
	}

	//create staging file
	absPath := file.AbsolutePath()
	if !existsInDFS && file.FileSystem.WB != nil {
		// Write-behind: HopsFS gets the file at its first upload.
		return file.newStagingFile(operation, false, 0)
	}
	if !existsInDFS { // it  is a new file so create it in the DFS
		cached := file.attrs()
		w, err := file.FileSystem.getDFSConnector().CreateFileWithGroup(absPath, ComputePermissions(cached.Mode), false, cached.DFSGroupName)
		if err != nil {
			logger.Error("Failed to create file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
			return nil, err
		}
		// Save the writer for reuse during first flush, avoiding the redundant
		// Close+Remove+Recreate cycle. The writer will be used in flushAttempt().
		file.pendingDFSWriter = w
		logger.Info("Created file in DFS with group (writer kept open)", file.logInfo(logger.Fields{Operation: operation, Group: cached.DFSGroupName}))
	} else {
		// Request to write to an existing file. A cached staging copy is checked
		// against the file's current status; without one the load reads the
		// status itself. Either error is passed through: only a backend "not
		// found" is ENOENT, a NameNode or connection failure stays EIO, so the
		// application does not take a transient failure for a missing file.
		if StagingCache != nil && StagingCache.Contains(absPath) {
			upstreamInfo, err := file.FileSystem.getDFSConnector().Stat(absPath)
			if err != nil {
				logger.Error("Failed to stat file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
				return nil, err
			}
			if err := sameFile(inode, upstreamInfo.Inode); err != nil {
				return nil, err
			}
			if localFile, ok := StagingCache.Get(absPath, int64(upstreamInfo.Size), upstreamInfo.Mtime, upstreamInfo.Inode); ok {
				logger.Debug("Using cached staging file", file.logInfo(logger.Fields{Operation: operation}))
				file.loadedBase = &upstreamInfo
				return localFile, nil
			}
		}
		return file.newStagingFile(operation, true, inode)
	}

	return file.newStagingFile(operation, existsInDFS, inode)
}

// newStagingFile creates an unlinked staging file and optionally downloads content from DFS.
// A download sets loadedBase to the HopsFS status read before its bytes, so the base never
// postdates the content.
func (file *FileINode) newStagingFile(operation string, download bool, inode uint64) (*os.File, error) {
	stagingFile, err := os.CreateTemp(StagingDir, "stage")
	if err != nil {
		logger.Error("Failed to create staging file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil, err
	}
	// Unlink the file immediately - the handle remains valid but the file is not visible on disk.
	os.Remove(stagingFile.Name())

	if download {
		if err := file.downloadToStaging(stagingFile, operation, inode); err != nil {
			stagingFile.Close()
			return nil, err
		}

		if _, err := stagingFile.Seek(0, 0); err != nil {
			stagingFile.Close()
			return nil, err
		}
	}

	logger.Info("Created staging file", file.logInfo(logger.Fields{Operation: operation, TmpFile: stagingFile.Name()}))
	return stagingFile, nil
}

// sameFile is ESTALE when the file found under a name is not the one with id inode: the name went
// to another file, and nothing of that one may be taken for this one's. An id of 0 is not known.
func sameFile(inode, found uint64) error {
	if inode != 0 && found != 0 && inode != found {
		return syscall.ESTALE
	}
	return nil
}

// fileID is the id of the file that reader reads, 0 when the reader does not tell.
func fileID(reader ReadSeekCloser) uint64 {
	if r, ok := reader.(*HdfsReader); ok {
		return r.FileId()
	}
	return 0
}

func (file *FileINode) downloadToStaging(stagingFile *os.File, operation string, inode uint64) error {
	absPath := file.AbsolutePath()

	reader, err := file.FileSystem.getDFSConnector().OpenRead(absPath)
	if err != nil {
		logger.Error("Failed to open file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}
	defer reader.Close()
	if err := sameFile(inode, fileID(reader)); err != nil {
		return err
	}
	file.proxyInode.Store(fileID(reader))

	// The open read the file's status; a reader that does not carry it gets it here, still
	// before the first byte.
	if sr, ok := reader.(statusReader); ok {
		base := sr.Status()
		file.loadedBase = &base
	} else if file.FileSystem.WB != nil {
		base, err := file.FileSystem.getDFSConnector().Stat(absPath)
		if err != nil {
			return err
		}
		file.loadedBase = &base
	}

	nc, err := copyWhole(stagingFile, reader)
	if err != nil {
		logger.Error(
			"Failed to copy content to staging file",
			file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}
	logger.Info(
		fmt.Sprintf("Downloaded a copy to staging dir. %d bytes copied", nc),
		file.logInfo(logger.Fields{Operation: operation}))
	return nil
}

// stagingForWrite makes the staging copy for the first write to the file that reader has open.
// When this mount renamed or deleted the file during the copy, it starts again: under the file's
// new name, or from the reader. When another client gave the name to another file, it is ESTALE:
// the change has no file on HopsFS that it could go to.
//
// alone: nobody here reads the file, and the write is an append or a truncate to 0. It takes whatever has the name now.
func (file *FileINode) stagingForWrite(reader ReadSeekCloser, alone bool) (*os.File, error) {
	for {
		if file.unlinked.Load() {
			return file.stagingFromReader(reader, Open)
		}
		absPath, inode := file.AbsolutePath(), fileID(reader)
		if alone {
			inode = 0
		}
		stagingFile, err := file.createStagingFile(Open, true, inode)
		if err == nil || !file.unlinked.Load() && file.AbsolutePath() == absPath {
			return stagingFile, err
		}
	}
}

// boundedReader bounds each read of a deleted file's copy, and not the copy: a large file takes
// longer than one read.
type boundedReader struct{ *HdfsReader }

func (r boundedReader) Read(b []byte) (int, error) {
	r.SetDeadline(time.Now().Add(deletedReadWait))
	return r.HdfsReader.Read(b)
}

// stagingFromReader makes the staging copy of a deleted file from the reader its handles still
// hold: the path may be another file's.
func (file *FileINode) stagingFromReader(reader ReadSeekCloser, operation string) (*os.File, error) {
	stagingFile, err := file.newStagingFile(operation, false, 0)
	if err != nil {
		return nil, err
	}
	if r, ok := reader.(*HdfsReader); ok {
		reader = boundedReader{r}
	}
	if err = reader.Seek(0); err == nil {
		_, err = copyWhole(stagingFile, reader)
	}
	if err != nil {
		stagingFile.Close()
		logger.Error("Failed to copy a deleted file to staging", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil, err
	}
	return stagingFile, nil
}

// copyWhole copies the file. A connection that ends can look like the end of the file: a copy
// shorter than the file is EIO, since the close would upload it over the file.
func copyWhole(to io.Writer, reader ReadSeekCloser) (int64, error) {
	n, err := io.Copy(to, reader)
	if r, ok := reader.(interface{ Size() int64 }); ok && err == nil && n < r.Size() {
		err = syscall.EIO
	}
	return n, err
}

// NewFileHandle creates new file handle
// Lock order: fileHandleMutex (1) alone
// Called from Open which holds fileMutex (2), so order is: fileMutex (2) → fileHandleMutex (1)
func (file *FileINode) NewFileHandle(existsInDFS bool, flags fuse.OpenFlags) (*FileHandle, error) {
	file.lockFileHandles()
	defer file.unlockFileHandles()

	fh := &FileHandle{File: file, fileFlags: flags, fhID: rand.Uint64(), owed: !flags.IsReadOnly()}
	operation := Create
	if existsInDFS {
		operation = Open
	}

	if operation == Create {
		// there must be no existing file handles for create operation
		if file.fileProxy != nil {
			logger.Panic("Unexpected file state during creation", file.logInfo(logger.Fields{Flags: flags}))
		}
		if err := file.checkDiskSpace(); err != nil {
			return nil, err
		}
		stagingFile, err := file.createStagingFile(operation, existsInDFS, 0)
		if err != nil {
			return nil, err
		}
		if err := file.setLocalCopy(stagingFile); err != nil {
			stagingFile.Close()
			return nil, err
		}
		logger.Info("Opened file, RW handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
	} else {
		readable := !flags.IsWriteOnly()
		if file.fileProxy != nil && file.savedByAnother(!flags.IsReadOnly()) {
			file.leaveFolder()
			return nil, syscall.ESTALE // the kernel looks the name up again and gets a new node
		}
		if file.fileProxy != nil {
			if readable {
				if err := file.checkReadAccess(file.AbsolutePath()); err != nil {
					return nil, err
				}
			}
			// A listing or a stat gave the node the attributes of the file that has the name now.
			if lookedUp := file.attrs().Inode; !flags.IsReadOnly() && sameFile(lookedUp, file.proxyInode.Load()) != nil {
				file.leaveFolder()
				return nil, syscall.ESTALE
			}
			logger.Info("Opened file, Returning existing handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
		} else {
			absPath := file.AbsolutePath()

			// Try to get from cache or download to cache
			if StagingCache != nil {
				localFile, err := StagingCache.GetOrLoad(file, operation, readable)
				if err != nil {
					return nil, err
				}
				if localFile != nil {
					if err := file.takeOpened(file.loadedBase); err != nil {
						localFile.Close()
						return nil, err
					}
					if err := file.setLocalCopy(localFile); err != nil {
						localFile.Close()
						return nil, err
					}
				}
			}

			// If no local file proxy was set, open from HopsFS in RO mode
			if fh.File.fileProxy == nil {
				reader, err := file.FileSystem.getDFSConnector().OpenRead(absPath)
				if err != nil {
					logger.Warn(
						"Opening file failed",
						fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags, Error: err}),
					)
					return nil, err
				}
				file.proxyInode.Store(fileID(reader))
				var opened *Attrs
				if sr, ok := reader.(statusReader); ok {
					status := sr.Status()
					opened = &status
				}
				if err := file.takeOpened(opened); err != nil {
					reader.Close()
					return nil, err
				}
				fh.File.fileProxy = &RemoteROFileProxy{hdfsReader: reader, file: file}
				logger.Info("Opened file, RO handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
			}
			file.sharedUntil = file.FileSystem.Clock.Now().Add(CacheAttrsTimeDuration)
		}
	}

	// Add handle to activeHandles while still holding fileHandleMutex to prevent race condition.
	// Without this, there's a window between NewFileHandle returning and AddHandle being called
	// where another handle's Release could call closeStaging() (setting fileProxy=nil) because
	// activeHandles appears empty.
	file.activeHandles = append(file.activeHandles, fh)

	return fh, nil
}

// takeOpened has the node stand for the file that an open found under the name: another client may have
// saved over it since the lookup. opened is the status of that file. Open tells the kernel the new size. An
// append that comes before the kernel asks for it goes to the end of the file all the same (Write). An ESTALE
// here would have the kernel look the name up once more, and the second one in a row reaches the program.
//
// With the page cache the kernel keeps its own size of a file (WritebackCache), so there it needs a new node
// for the new file. Caller holds fileHandleMutex.
func (file *FileINode) takeOpened(opened *Attrs) error {
	known := file.attrs()
	err := sameFile(known.Inode, file.proxyInode.Load())
	if err != nil && EnablePageCache {
		file.proxyInode.Store(0)
		file.leaveFolder()
		return err
	}
	other := err != nil
	if opened != nil && (other || opened.Size != known.Size) {
		file.updateAttrs(func(attrs *Attrs) {
			attrs.Size, attrs.Mtime = opened.Size, opened.Mtime
			if other {
				attrs.Inode = opened.Inode
			}
		})
	}
	return nil
}

// leaveFolder takes the node out of its folder, as its name is another file's now.
func (file *FileINode) leaveFolder() {
	name, parent := file.nameAndParent()
	if dir := baseOf(parent); dir != nil && dir.removeChildIfSame(name, file) {
		dir.FileSystem.tracker.retire(&file.trackedNode)
	}
}

// checkReadAccess asks the namenode whether the connection user may read absPath, unless
// that already passed for the same path within the attr TTL. Read opens that may be served
// without a namenode read call it: NewFileHandle before sharing an open proxy, and
// StagingFileCache.GetOrLoad when the cache holds the file (HOPSFS-432). A denial is EPERM.
// Caller holds fileMutex.
func (file *FileINode) checkReadAccess(absPath string) error {
	if wb := file.FileSystem.WB; file.unlinked.Load() || wb != nil && wb.localOnly(absPath) {
		// HopsFS has no such path: until the first upload, and this mount's user created it, or
		// since the delete, and a handle that passed the check holds the file.
		return nil
	}
	now := file.FileSystem.Clock.Now()
	if file.readAccessCheckedPath == absPath && now.Before(file.readAccessCheckedAt.Add(CacheAttrsTimeDuration)) {
		return nil
	}
	if err := file.FileSystem.getDFSConnector().CheckAccess(absPath, 0o4); err != nil {
		logger.Warn("Read access check failed", logger.Fields{Operation: CheckAccess, Path: absPath, Error: err})
		return err
	}
	file.readAccessCheckedPath = absPath
	file.readAccessCheckedAt = now
	return nil
}

// changes RO file handle to RW
// Lock order: fileHandleMutex (1) alone
// Called from Write/Truncate which hold dataMutex (3), so order is: dataMutex (3) → fileHandleMutex (1)
// adds: the write is an append. empties: it is a truncate to 0, which keeps no byte of the file.
func (file *FileINode) upgradeHandleForWriting(operation string, adds, empties bool) error {
	file.lockFileHandles()
	defer file.unlockFileHandles()

	var upgrade = false
	if _, ok := file.fileProxy.(*LocalRWFileProxy); ok {
		upgrade = false
	} else if _, ok := file.fileProxy.(*RemoteROFileProxy); ok {
		upgrade = true
	} else {
		logger.Panic("Unrecognized remote file proxy", nil)
	}

	if !upgrade {
		return nil
	} else {

		logger.Info(fmt.Sprintf("Upgrading file handle for writing. Active handles %d", len(file.activeHandles)), file.logInfo(logger.Fields{Operation: operation}))

		// No need to lock other handles - they're all blocked by the same dataMutex
		// that the caller (Write/Truncate) already holds

		remoteROFileProxy, _ := file.fileProxy.(*RemoteROFileProxy)
		if err := file.checkDiskSpace(); err != nil {
			return err
		}

		// createStagingFile does nothing while the file has a proxy. The read
		// only one is shared by every handle of the file, so it is put back if
		// the staging copy cannot be made: the file stays readable and a later
		// write tries the switch again.
		file.fileProxy = nil
		stagingFile, err := file.stagingForWrite(remoteROFileProxy.hdfsReader, adds && file.onlyAddedTo() || empties && file.noReader())
		if err == nil {
			err = file.setLocalCopy(stagingFile)
		}
		if err != nil {
			file.fileProxy = remoteROFileProxy
			if empties && err == syscall.ESTALE {
				file.leaveFolder() // a reader keeps its file, and the kernel's second try gets a new node
			}
			return err
		}

		remoteROFileProxy.hdfsReader.Close() // close this read only handle
		logger.Info("Open handle upgrade to support RW ", file.logInfo(logger.Fields{Operation: operation}))
		return nil
	}
}

func (file *FileINode) checkDiskSpace() error {
	var stat unix.Statfs_t
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	unix.Statfs(wd, &stat)
	// Available blocks * size per block = available space in bytes
	bytesAvailable := stat.Bavail * uint64(stat.Bsize)
	if bytesAvailable < 64*1024*1024 {
		return syscall.ENOSPC
	} else {
		return nil
	}
}

func (file *FileINode) logInfo(fields logger.Fields) logger.Fields {
	f := logger.Fields{Path: file.AbsolutePath()}
	for k, e := range fields {
		f[k] = e
	}
	return f
}

func (file *FileINode) lockFileHandles() {
	file.fileHandleMutex.Lock()
}

func (file *FileINode) unlockFileHandles() {
	file.fileHandleMutex.Unlock()
}

func (file *FileINode) lockFile() {
	file.fileMutex.Lock()
}

func (file *FileINode) unlockFile() {
	file.fileMutex.Unlock()
}

func (file *FileINode) lockData() {
	file.dataMutex.Lock()
}

func (file *FileINode) unlockData() {
	file.dataMutex.Unlock()
}
