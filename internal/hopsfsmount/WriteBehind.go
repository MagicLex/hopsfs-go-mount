// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Write-behind: close returns once a file is staged on local disk, and a pool of workers
// uploads it. fsync waits for the file's upload and is the durability point; Drain is the
// handoff point for readers outside this mount. When the queue has no room for a file, its close
// uploads it before returning, as a mount without write-behind does: a full queue slows a close,
// it never fails one.
//
// Every upload is written to a hidden temp beside the file, its (fileId, length, mtime) read
// there, then one rename publishes it: with no replace for a file HopsFS did not have, with
// overwrite for an existing one once its current status still equals the base the staged
// content was loaded from. Anything else is a conflict: the other version stays and ours goes
// to <name>.conflict-<UTC time>. An external write that lands between that check and the
// rename is replaced: HopsFS has no compare-and-swap rename.
//
// Lock order: wbMu is the lowest lock. A goroutine holding a file's dataMutex, fileMutex or
// fileHandleMutex may take wbMu; one holding wbMu takes only attrMu (through AbsolutePath), which
// is last everywhere.
//
// An entry uploads the staged copy of one node, e.file. While it exists, a write, create or close
// of the same path through another node is refused with EIO: the two nodes can hold different
// bytes, and only one of them would reach HopsFS.

// wbStageHook, when set (tests only), runs at each stage of an upload: "temp-complete" after
// the temp is complete and before its status is read, "before-publish" before the check and
// the rename.
var wbStageHook atomic.Pointer[func(stage, path string)]

func wbStage(stage, p string) {
	if hook := wbStageHook.Load(); hook != nil {
		(*hook)(stage, p)
	}
}

type wbState int

const (
	wbLocal     wbState = iota // written but not closed: nothing queued yet
	wbQueued                   // a generation waits for a worker
	wbUploading                // a worker uploads a generation
	wbFailed                   // the last upload failed; the staged bytes stay
	wbConflict                 // HopsFS had another version; ours is in conflictPath
)

func (s wbState) String() string {
	return [...]string{"local", "queued", "uploading", "failed", "conflict"}[s]
}

type wbEntry struct {
	path         string
	file         *FileINode
	state        wbState
	staged       uint64 // generation of the staged content, +1 on each close or fsync of a dirty file
	landed       uint64 // last generation on HopsFS
	base         *Attrs // HopsFS status the staged content was loaded from; nil: HopsFS has no such file
	bytes        int64  // staged size, counted against WriteBehindMaxBytes while queued or unresolved
	counted      bool
	err          error
	reported     bool
	conflictPath string
	conflict     Attrs    // the version that this entry wrote there
	doubt        *Attrs   // a version whose rename to path was sent and not answered; nil: none
	doubtTemp    string   // its hidden file
	marked       []string // the hidden files of ours that a mark can name, until they are gone (dropMarked). Protected by file.dataMutex
	upload       uint32   // in the name of the hidden file; 0: the next one gets a number of its own. Protected by file.dataMutex
}

// unresolved: the last upload failed or conflicted, and no later one landed.
func (e *wbEntry) unresolved() bool { return e.state == wbFailed || e.state == wbConflict }

type WriteBehind struct {
	fs      *FileSystem
	mu      sync.Mutex
	cond    *sync.Cond
	entries map[string]*wbEntry
	queue   []*wbEntry
	files   int
	bytes   int64
	fenced  bool
	closed  bool
	ownTag  string          // the tag this mount was given, when it has the form of one: no other living mount has it
	moves   map[string]bool // paths whose rename is on its way to HopsFS
	uploads atomic.Uint32   // the number in the name of the last hidden file
	begin   uint32          // the one before the first
	looked  map[string]bool // folders where dropDeadUploads has run
}

func NewWriteBehind(fs *FileSystem) *WriteBehind {
	wb := &WriteBehind{fs: fs, entries: map[string]*wbEntry{}, moves: map[string]bool{}, looked: map[string]bool{}, begin: rand.Uint32()}
	// A mount that starts again has the tag of the one before, whose marks still stand: they must not name its files.
	wb.uploads.Store(wb.begin)
	if WriteBehindTempTag == "" {
		WriteBehindTempTag, _ = os.Hostname() // every sandbox has the same one
	} else if wbTagOnly.MatchString(WriteBehindTempTag) {
		wb.ownTag = WriteBehindTempTag
	}
	wb.cond = sync.NewCond(&wb.mu)
	for i := 0; i < WriteBehindWorkers; i++ {
		go wb.worker()
	}
	logger.Info(fmt.Sprintf("Write-behind on: %d workers, at most %d files and %d bytes pending, a rename or unlink waits at most %v for them",
		WriteBehindWorkers, WriteBehindMaxFiles, WriteBehindMaxBytes, WriteBehindWait), nil)
	return wb
}

// The hidden temp an upload of name goes to. It has a hash of the name, since the name itself may be as long as
// HopsFS takes, and a number of the upload: a temp that a mark names (mark.go) is never written again.
func wbTempName(name string, upload uint32) string {
	sum := sha256.Sum256([]byte(name))
	return fmt.Sprintf(".hopsfs-%x%08x-%s", sum[:8], upload, WriteBehindTempTag)
}

// nextUpload is the number of an upload that begins. 0 means none.
func (wb *WriteBehind) nextUpload() uint32 {
	for {
		if n := wb.uploads.Add(1); n != 0 {
			return n
		}
	}
}

// Registers a file created through this mount (HopsFS does not have it until its first
// upload), unless writes are fenced. Caller holds file.dataMutex.
func (wb *WriteBehind) created(file *FileINode) error {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	if wb.fenced {
		return syscall.EROFS
	}
	p := file.AbsolutePath()
	if wb.heldByOther(p, file, Create) {
		return syscall.EIO
	}
	wb.entries[p] = &wbEntry{path: p, file: file, state: wbLocal}
	return nil
}

// heldByOther reports, and logs, an entry of p that a node other than file holds. Caller holds wb.mu.
func (wb *WriteBehind) heldByOther(p string, file *FileINode, operation string) bool {
	if e, ok := wb.entries[p]; ok && e.file != file {
		logger.Error("Write-behind holds this path for another node", logger.Fields{Operation: operation, Path: p})
		return true
	}
	return false
}

// ofAnotherNode reports whether an upload of p belongs to a node other than file.
func (wb *WriteBehind) ofAnotherNode(p string, file *FileINode) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e, ok := wb.entries[p]
	return ok && e.file != file
}

// Admits a change to file's content: refused once writes are fenced, else the file is registered
// before it changes, so a stop's snapshot holds every change it let in. Caller holds file.dataMutex.
func (wb *WriteBehind) admit(file *FileINode) error {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	if wb.fenced {
		return syscall.EROFS
	}
	if file.unlinked.Load() {
		return nil // no upload follows
	}
	p := file.AbsolutePath()
	if wb.heldByOther(p, file, Write) {
		return syscall.EIO
	}
	if _, ok := wb.entries[p]; !ok {
		wb.entries[p] = &wbEntry{path: p, file: file, state: wbLocal, base: file.loadedBase, landed: 1, staged: 1}
	}
	return nil
}

func (wb *WriteBehind) isFenced() bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return wb.fenced
}

// Whether file's staged copy must stay because something of it is not on HopsFS. A registered
// entry with nothing pending (a change admitted that never happened) is dropped. An entry of
// another node is neither file's to keep nor to drop. Callers closing the last handle hold the
// file's dataMutex, which guards dirty.
func (wb *WriteBehind) retain(file *FileINode, dirty bool) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	p := file.AbsolutePath()
	e, ok := wb.entries[p]
	if !ok || e.file != file {
		return false
	}
	if !dirty && e.state == wbLocal && e.landed == e.staged && e.landed > 0 {
		delete(wb.entries, p)
		return false
	}
	return true
}

func (wb *WriteBehind) pending(p string) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	_, ok := wb.entries[p]
	return ok
}

// Whether an entry lies below dir. A scan of the entries, which WriteBehindMaxFiles and the
// files open for write bound.
func (wb *WriteBehind) pendingUnder(dir string) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	if dir == "" || dir == "/" {
		return len(wb.entries) > 0
	}
	below := strings.TrimSuffix(dir, "/") + "/"
	for p := range wb.entries {
		if p == dir || strings.HasPrefix(p, below) {
			return true
		}
	}
	return false
}

// Whether p exists only in this mount: created here, and no upload of it landed.
func (wb *WriteBehind) localOnly(p string) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e, ok := wb.entries[p]
	return ok && e.base == nil && e.landed == 0
}

// Queues the staged content of file as a new generation and returns it. With no room in the
// queue, the caller uploads that generation itself before returning; an upload that fails or
// conflicts returns EIO, or EDQUOT when the quota refused it, the bytes kept staged. Caller holds
// file.dataMutex.
func (wb *WriteBehind) enqueue(file *FileINode, size int64) (uint64, error) {
	wb.mu.Lock()
	e, err := wb.entryToStage(file)
	if err != nil {
		wb.mu.Unlock()
		return 0, err
	}
	if e.base != nil && size < int64(e.base.Size) && file.refused.empty() {
		wb.fs.quota.free(wb.fs.Clock.Now(), int64(e.base.Size)-size, 0) // once it lands, and again then
	}
	if e.counted || wb.hasRoom(size) {
		gen := wb.queueGen(e, size)
		wb.mu.Unlock()
		return gen, nil
	}
	// Only a worker or this caller uploads e: workers take queued entries, and e is not counted,
	// so it is neither queued nor uploading; the caller's dataMutex keeps the next close waiting.
	e.staged++
	gen, p, base := e.staged, e.path, e.base
	e.state = wbUploading
	wb.mu.Unlock()
	logger.Info("Write-behind queue full: this close uploads the file", logger.Fields{Operation: Flush, Path: p, Bytes: size})

	if err := wb.publishGen(e, p, base, gen, true, size); err != nil {
		return gen, uploadErrno(err)
	}
	return gen, nil
}

// The entry a close or fsync of file stages a generation into. Caller holds wb.mu.
func (wb *WriteBehind) entryToStage(file *FileINode) (*wbEntry, error) {
	p := file.AbsolutePath()
	if wb.heldByOther(p, file, Flush) {
		return nil, syscall.EIO
	}
	e, ok := wb.entries[p]
	if !ok {
		e = &wbEntry{path: p, file: file, base: file.loadedBase, landed: 1, staged: 1}
		wb.entries[p] = e
	}
	return e, nil
}

// Caller holds wb.mu.
func (wb *WriteBehind) hasRoom(size int64) bool {
	return wb.files+1 <= WriteBehindMaxFiles && wb.bytes+size <= WriteBehindMaxBytes
}

// Queues a new generation of e. Caller holds wb.mu.
func (wb *WriteBehind) queueGen(e *wbEntry, size int64) uint64 {
	e.staged++
	wb.count(e, size)
	if e.state != wbQueued && e.state != wbUploading {
		wb.queue = append(wb.queue, e)
	}
	if e.state != wbUploading {
		e.state = wbQueued
	}
	wb.cond.Broadcast()
	return e.staged
}

// Queues the staged content of a file written and not closed, waiting until deadline for room.
// Past it, Stop (keep false) fails the entry with the bytes kept staged; a rename or an attribute
// change (keep true), which may hold a directory lock, gets EBUSY with the entry unchanged.
// Caller holds file.dataMutex.
func (wb *WriteBehind) enqueueBy(file *FileINode, size int64, deadline time.Time, keep bool) (uint64, error) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e, err := wb.entryToStage(file)
	if err != nil {
		return 0, err
	}
	p := e.path
	for !e.counted && !wb.hasRoom(size) {
		if time.Now().After(deadline) && keep {
			return 0, syscall.EBUSY
		}
		if time.Now().After(deadline) {
			e.staged++
			// close returns this error, so it counts as reported; fsync and drains still fail.
			e.state, e.err, e.reported = wbFailed, errors.New("write-behind queue full"), true
			wb.count(e, size)
			logger.Error("Write-behind queue full: the file stays staged", logger.Fields{Operation: Flush, Path: p, Bytes: size})
			wb.cond.Broadcast()
			return e.staged, syscall.EIO
		}
		wb.waitUntil(deadline)
	}
	return wb.queueGen(e, size), nil
}

// Re-queues a failed entry's staged generation (fsync of a failed file). Caller holds wb.mu.
func (wb *WriteBehind) retry(e *wbEntry) {
	e.state, e.err, e.reported = wbQueued, nil, false
	wb.queue = append(wb.queue, e)
	wb.cond.Broadcast()
}

func (wb *WriteBehind) count(e *wbEntry, size int64) {
	if e.counted {
		wb.bytes += size - e.bytes
	} else {
		wb.files++
		wb.bytes += size
		e.counted = true
	}
	e.bytes = size
}

func (wb *WriteBehind) uncount(e *wbEntry) {
	if e.counted {
		wb.files--
		wb.bytes -= e.bytes
		e.counted = false
	}
}

// sync.Cond has no timed wait: a timer broadcasts at the deadline.
func (wb *WriteBehind) waitUntil(deadline time.Time) {
	t := time.AfterFunc(time.Until(deadline), func() {
		wb.mu.Lock()
		wb.cond.Broadcast()
		wb.mu.Unlock()
	})
	wb.cond.Wait()
	t.Stop()
}

// Waits until generation gen of file landed, or failed. Used by fsync.
func (wb *WriteBehind) await(file *FileINode, p string, gen uint64) error {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e := wb.entries[p]
	if e == nil || e.file != file { // renamed since, or landed and released
		for _, other := range wb.entries {
			if other.file == file {
				e = other
			}
		}
	}
	// An entry leaves the map once its file landed or was deleted, and no other node gets its path before that
	// (heldByOther). So an entry of another node here says that nothing of ours is left to wait for.
	for {
		if e == nil || wb.entries[e.path] != e || e.file != file {
			return nil // landed and released, or the file was deleted
		}
		if e.landed >= gen {
			return nil
		}
		if e.unresolved() {
			e.reported = true
			return uploadErrno(e.err)
		}
		wb.cond.Wait()
	}
}

// Fsync of file: queue its dirty content (or retry a failed upload) and wait for it.
// Caller holds file.dataMutex and releases it before waiting.
func (wb *WriteBehind) fsyncGen(file *FileINode) (uint64, bool) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e, ok := wb.entries[file.AbsolutePath()]
	if !ok {
		return 0, false
	}
	if e.state == wbFailed {
		wb.retry(e)
	}
	return e.staged, true
}

// The error of an unresolved path, once (open, stat, write, rename return it); nil otherwise.
func (wb *WriteBehind) takeError(p string) error {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	if e, ok := wb.entries[p]; ok && e.unresolved() && !e.reported {
		e.reported = true
		return uploadErrno(e.err)
	}
	return nil
}

func (wb *WriteBehind) worker() {
	for {
		wb.mu.Lock()
		for len(wb.queue) == 0 && !wb.closed {
			wb.cond.Wait()
		}
		if wb.closed {
			wb.mu.Unlock()
			return
		}
		e := wb.queue[0]
		wb.queue = wb.queue[1:]
		if e.state != wbQueued || wb.entries[e.path] != e {
			wb.mu.Unlock()
			continue
		}
		e.state = wbUploading
		base := e.base
		wb.mu.Unlock()

		wb.upload(e, base)
	}
}

// Uploads the staged content of e holding the file's dataMutex, so the bytes sent are exactly
// one generation; a writer of that file waits, as it does under a synchronous flush.
func (wb *WriteBehind) upload(e *wbEntry, base *Attrs) {
	file := e.file
	file.lockData()
	defer file.unlockData()
	wb.mu.Lock()
	// renamed changes e.path under wb.mu.
	gen, p := e.staged, e.path
	dropped := wb.entries[p] != e // the file was deleted while this waited for it
	wb.mu.Unlock()
	if !dropped {
		wb.publishGen(e, p, base, gen, false, 0)
	}
}

// Publishes generation gen of e and records the outcome. inline: the caller's close uploads e
// itself (enqueue), and size is its staged size. An inline upload that fails or conflicts is
// counted against the queue as a failed one is, and its error counts as reported, since the
// close returns it. Returns the error a close returns. Caller holds file.dataMutex.
func (wb *WriteBehind) publishGen(e *wbEntry, p string, base *Attrs, gen uint64, inline bool, size int64) error {
	file := e.file
	var tuple Attrs
	var conflictPath string
	stagedMtime, err := file.stagedMtime()
	if err == nil {
		tuple, conflictPath, err = wb.publish(e, p, base, gen)
	}
	if err == nil && conflictPath == "" {
		wb.dropMarked(e) // of a round before, when its delete failed then
		// The copy may be a newer one than before the upload (join). All of it is on HopsFS now.
		if stagedMtime, err = file.stagedMtime(); err == nil {
			file.onHopsFS, file.edited, file.cut = int64(tuple.Size), false, false
		}
	}

	wb.mu.Lock()
	switch {
	case err != nil:
		e.state, e.err, e.reported = wbFailed, err, inline || err == errCut // the write and the close have said that
		logger.Error("Write-behind upload failed: the file stays staged", logger.Fields{Operation: Flush, Path: e.path, Error: err})
	case conflictPath != "":
		e.state, e.err, e.reported, e.conflictPath = wbConflict, fmt.Errorf("conflict: HopsFS has another version, ours is in %s", conflictPath), inline, conflictPath
		err = e.err
		logger.Error("Write-behind conflict: HopsFS keeps the other version", logger.Fields{Operation: Flush, Path: e.path, To: conflictPath})
	default:
		e.landed, e.base = gen, &tuple
		if e.staged > gen {
			e.state = wbQueued
			wb.queue = append(wb.queue, e)
		} else if e.state == wbUploading {
			e.state = wbLocal
		}
	}
	// An unlink may have dropped e during the upload: its bytes are no longer the queue's.
	if err != nil && inline && wb.entries[e.path] == e {
		wb.count(e, size)
	}
	landed := err == nil && e.staged == gen
	if landed {
		wb.uncount(e)
	}
	wb.cond.Broadcast()
	wb.mu.Unlock()

	if landed {
		if base != nil {
			wb.fs.quota.free(wb.fs.Clock.Now(), int64(base.Size), 0) // what the old file held
		}
		file.lockFileHandles()
		file.loadedBase = &tuple
		file.unlockFileHandles()
		file.changing()
		file.landed(tuple, stagedMtime)
		wb.releaseIfClean(file, e)
	}
	return err
}

// Drops a landed entry whose file is not being written, and releases the staging file the way
// closing the last handle does. Caller holds file.dataMutex.
func (wb *WriteBehind) releaseIfClean(file *FileINode, e *wbEntry) {
	if file.isDirty {
		return
	}
	file.lockFileHandles()
	defer file.unlockFileHandles()
	wb.mu.Lock()
	if wb.entries[e.path] == e && e.state == wbLocal && e.landed == e.staged {
		delete(wb.entries, e.path)
	}
	wb.mu.Unlock()
	if len(file.activeHandles) == 0 {
		file.updateAttrs(func(a *Attrs) { a.Size, a.Mtime = e.base.Size, e.base.Mtime })
		file.closeStaging()
	}
}

// How often an upload writes its temp at most, when it is gone before its rename or its folder moved.
const wbTempWrites = 3

var errTempGone = errors.New("the hidden upload file is gone")

// Writes the staged content to the temp, reads its tuple, and publishes it. Returns the new
// base, or the conflict file our bytes went to, or the error. A rename of the file or a folder above it
// may run meanwhile: then the content goes to the path the file has now.
func (wb *WriteBehind) publish(e *wbEntry, p string, base *Attrs, gen uint64) (_ Attrs, _ string, failed error) {
	defer func() {
		// A call that was not sent: each delete would wait for HopsFS once more, so the next upload does them. After one
		// that was sent and not answered they run, and each can wait up to 5 minutes when HopsFS is still away.
		if failed != nil && (!hopsFSAway(failed) || maybeRan(failed)) {
			wb.dropMarked(e)
		}
	}()
	if !e.file.refused.empty() {
		return Attrs{}, "", errCut
	}
	turns, refusedAt := wbTurns{until: wb.fs.RetryPolicy.StartOperation().Expires}, time.Time{}
	for write := 1; ; write++ {
		var err error
		if base, err = wb.settleDoubt(e, p, base); err != nil {
			return Attrs{}, "", err
		}
		wb.dropMarked(e)
		wb.dropDeadUploads(path.Dir(p))
		tuple, conflict, err := wb.publishOnce(e, p, base, gen, turns)
		if err == errJoined {
			turns.joins++
			write--
			base = e.file.loadedBase
			continue
		}
		if now := wb.fs.Clock.Now(); errors.Is(err, syscall.EDQUOT) && wb.fs.quota.freedLately(now) {
			if refusedAt.IsZero() {
				refusedAt = now
			}
			if now.Sub(refusedAt) < quotaCounted {
				time.Sleep(time.Second) // the room may be there, and not counted yet
				write--
				continue
			}
		}
		if !errors.Is(err, errTempGone) || write == wbTempWrites {
			return tuple, conflict, err
		}
		turns.takenOver = true
		now, known := wb.pathAfterMoves(e)
		if !known {
			return Attrs{}, "", fmt.Errorf("%w, and a rename of %s has not ended", err, now)
		}
		logger.Warn("Write-behind upload: the hidden file is gone, it is written again", logger.Fields{Operation: Flush, Path: p, To: now})
		p = now
	}
}

// moving marks the path as one whose rename is on its way to HopsFS, until the returned function runs.
func (wb *WriteBehind) moving(p string) (ended func()) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	wb.moves[p] = true
	return func() {
		wb.mu.Lock()
		defer wb.mu.Unlock()
		delete(wb.moves, p)
		wb.cond.Broadcast()
	}
}

// onTheMove: a rename that takes p along is on its way. Caller holds wb.mu.
func (wb *WriteBehind) onTheMove(p string) bool {
	for moved := range wb.moves {
		if inScope(p, moved) {
			return true
		}
	}
	return false
}

// pathAfterMoves returns the path of e once no rename that takes it along is on its way, and false when
// one still is after WriteBehindWait. A rename takes no lock of e's file once it is marked.
func (wb *WriteBehind) pathAfterMoves(e *wbEntry) (string, bool) {
	deadline := time.Now().Add(WriteBehindWait)
	wb.mu.Lock()
	defer wb.mu.Unlock()
	for wb.onTheMove(e.path) {
		if time.Now().After(deadline) {
			return e.path, false
		}
		wb.waitUntil(deadline)
	}
	return e.path, true
}

func (wb *WriteBehind) publishOnce(e *wbEntry, p string, base *Attrs, gen uint64, turns wbTurns) (Attrs, string, error) {
	file := e.file
	file.lockFileHandles()
	lrwfp, ok := file.fileProxy.(*LocalRWFileProxy)
	file.unlockFileHandles()
	if !ok {
		return Attrs{}, "", fmt.Errorf("no staged copy of %s", p)
	}
	if e.upload == 0 {
		e.upload = wb.nextUpload()
	}
	temp, mayJoin, marked := path.Join(path.Dir(p), wbTempName(path.Base(p), e.upload)), wb.mayJoin(turns, base), placed{}
	again := func() { // writes to a file of another name: the mark of this one stands, and it may have been taken over
		e.upload, marked = wb.nextUpload(), placed{}
		temp = path.Join(path.Dir(p), wbTempName(path.Base(p), e.upload))
	}
	group := file.attrs().DFSGroupName
	// A save that has lost its turn has to fetch the other version and upload again, and the winner only has to upload.
	// So the same mount would win each time. Such a save sets its mark before it uploads. One that was taken over does so
	// no more: its upload takes longer than others wait.
	var first func() error
	if turns.joins > 0 && !turns.takenOver && mayJoin && base != nil && base.Size <= firstMarkBytes {
		first = func() (err error) {
			if err = wb.stillThere(p, *base); err == nil {
				marked, err = wb.markVersion(e, p, group, *base, temp)
			}
			return err
		}
	}
	logger.Info("Write-behind upload", logger.Fields{Operation: Flush, Path: p, To: temp})

	var tuple Attrs
	op := wb.fs.RetryPolicy.StartOperation()
	for {
		var err error
		tuple, err = wb.writeTemp(file, lrwfp, temp, p, first)
		if err == nil {
			break
		}
		if err == errOtherVersion || err == errNoPlace { // of first: the temp is empty
			wb.removeTemp(temp)
			if err == errOtherVersion {
				if _, err := file.join(p, lrwfp); err == nil {
					return Attrs{}, "", errJoined
				} else if hopsFSAway(err) {
					return Attrs{}, "", err
				}
			}
			first, mayJoin = nil, false // it cannot be joined: the upload finds out where it goes
			again()
			continue
		}
		wb.mu.Lock()
		moved := e.path != p || err == syscall.ENOENT && wb.onTheMove(p)
		wb.mu.Unlock()
		if moved {
			return Attrs{}, "", errTempGone
		}
		if err == errTempGone || IsSuccessOrNonRetriableError(err) || !op.ShouldRetry("write-behind upload of %s: %s", p, err) {
			if errors.Is(err, syscall.EDQUOT) { // its first blocks would stay, where no listing shows them
				if rmErr := wb.fs.getDFSConnector().Remove(temp); rmErr != nil && rmErr != syscall.ENOENT {
					logger.Warn("The hidden file of a refused upload stays", logger.Fields{Operation: Flush, Path: temp, Error: rmErr})
				}
			}
			return Attrs{}, "", err
		}
		if e.upload == 0 {
			wb.dropMarked(e)
			first = nil
			again()
		}
	}
	wb.mu.Lock()
	moved := e.path != p
	wb.mu.Unlock()
	if moved {
		// The temp may stand in a new folder that took the old path.
		if current, err := wb.fs.getDFSConnector().Stat(temp); err == nil && sameVersion(current, tuple) {
			if err := wb.fs.getDFSConnector().Remove(temp); err != nil {
				logger.Warn("Write-behind upload: a hidden file stays at the path before a rename", logger.Fields{Operation: Flush, Path: temp, Error: err})
			}
		}
		return Attrs{}, "", errTempGone
	}

	// Each call asks the pool: a connector kept for several calls would queue them on itself
	// while the others are free.
	wbStage("before-publish", p)
	if base != nil {
		current, err := wb.fs.getDFSConnector().Stat(p)
		if err != nil && err != syscall.ENOENT {
			return Attrs{}, "", err
		}
		if err == nil && sameVersion(current, tuple) {
			return tuple, "", nil // the path has our bytes already
		}
		if err == syscall.ENOENT || !sameVersion(current, *base) {
			return wb.joinOrConflict(e, p, temp, tuple, gen, mayJoin && err == nil, lrwfp)
		}
		if marked.hidden == "" {
			if marked, err = wb.markVersion(e, p, group, *base, temp); err == errOtherVersion || err == errNoPlace {
				return wb.joinOrConflict(e, p, temp, tuple, gen, mayJoin && err == errOtherVersion, lrwfp)
			} else if err != nil {
				return Attrs{}, "", err
			}
		}
		if lost, err := wb.markLost(marked); err != nil {
			return Attrs{}, "", err
		} else if lost {
			return Attrs{}, "", errTempGone
		}
		wbStage("before-rename", p)
		switch err := wb.fs.getDFSConnector().Rename2(temp, p, hdfs.RENAME_OPTION_NONE); {
		case err == nil:
			e.marked = slices.DeleteFunc(e.marked, func(hidden string) bool { return hidden == temp })
			return tuple, "", nil
		case err == syscall.ENOENT: // another mount took over, or a rename here took the folder along: a rename that may have run is not sent again
			return Attrs{}, "", errTempGone
		case !maybeRan(err):
			return Attrs{}, "", err
		default:
			wb.doubts(e, tuple, temp, true)
			if settled, settleErr := wb.settleDoubt(e, p, base); settleErr != nil {
				return Attrs{}, "", err // the next upload finds out
			} else if settled.Inode == tuple.Inode {
				return tuple, "", nil
			}
			return Attrs{}, "", errTempGone
		}
	}

	if inDoubt, err := wb.renameTemp(temp, p, tuple, hdfs.RENAME_NOREPLACE); err != nil {
		wb.doubts(e, tuple, temp, inDoubt)
		if err == syscall.EEXIST && !inDoubt {
			return wb.joinOrConflict(e, p, temp, tuple, gen, mayJoin, lrwfp)
		}
		return Attrs{}, "", err
	}
	return tuple, "", nil
}

// doubts remembers a version of which nobody knows whether its rename ran.
func (wb *WriteBehind) doubts(e *wbEntry, tuple Attrs, temp string, inDoubt bool) {
	if !inDoubt {
		return
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e.doubt, e.doubtTemp, e.upload = &tuple, temp, 0
}

// joinOrConflict: another client saved the file. Rows added here go behind that version, and the save
// starts again (errJoined). Any other change goes to the conflict file. Caller holds file.dataMutex.
func (wb *WriteBehind) joinOrConflict(e *wbEntry, p, temp string, tuple Attrs, gen uint64, mayJoin bool, lrwfp *LocalRWFileProxy) (Attrs, string, error) {
	wb.mu.Lock()
	moved := e.path != p || wb.onTheMove(p)
	wb.mu.Unlock()
	if moved { // renamed here, and by no other client: the content goes to the path that the file has then
		wb.removeTemp(temp)
		return Attrs{}, "", errTempGone
	}
	if mayJoin {
		_, err := e.file.join(p, lrwfp)
		if err == nil {
			return Attrs{}, "", errJoined
		}
		if hopsFSAway(err) {
			return Attrs{}, "", err // tried again at the next save
		}
	}
	return wb.toConflict(e, p, temp, tuple, gen)
}

// renameTemp gives the temp the name to. When the temp is gone, or the answer was lost, it looks whether
// that name has the temp's file already. It returns errTempGone when the temp is at neither. inDoubt: the
// rename may have run.
func (wb *WriteBehind) renameTemp(temp, to string, tuple Attrs, options hdfs.RenameOptions) (inDoubt bool, err error) {
	err = wb.fs.getDFSConnector().Rename2(temp, to, options)
	if err != syscall.ENOENT && err != syscall.EEXIST && !maybeRan(err) {
		return false, err
	}
	current, statErr := wb.fs.getDFSConnector().Stat(to)
	if statErr == nil && sameVersion(current, tuple) {
		return false, nil // also when a second try of a rename that had run said ENOENT or EEXIST
	}
	if maybeRan(err) || statErr != nil && statErr != syscall.ENOENT {
		return true, err
	}
	switch _, tempErr := wb.fs.getDFSConnector().Stat(temp); tempErr {
	case nil:
		return false, err
	case syscall.ENOENT:
		return statErr == nil, errTempGone // with another version at to, ours may have been there before it
	default:
		return true, err
	}
}

func (wb *WriteBehind) toConflict(e *wbEntry, p, temp string, tuple Attrs, gen uint64) (Attrs, string, error) {
	// A later save of the same change replaces its conflict file, unless somebody has worked in it since.
	conflict, options := e.conflictPath, hdfs.RenameOptions(hdfs.RENAME_OPTION_NONE)
	if conflict != "" {
		current, err := wb.fs.getDFSConnector().Stat(conflict)
		if err != nil && err != syscall.ENOENT {
			return Attrs{}, "", err
		}
		if err == syscall.ENOENT || !sameVersion(current, e.conflict) || wb.pending(conflict) {
			conflict = ""
		}
	}
	if conflict == "" {
		suffix := fmt.Sprintf(".conflict-%s-%d", wb.fs.Clock.Now().UTC().Format("20060102T150405.000Z"), gen)
		conflict, options = wb.conflictName(p, suffix), hdfs.RENAME_NOREPLACE
	}
	inDoubt, err := wb.renameTemp(temp, conflict, tuple, options)
	if err == nil || inDoubt { // the next save looks there
		e.conflictPath, e.conflict = conflict, tuple
		e.file.edited = true // the added rows are in the conflict file from here on, and never in both
		e.file.conflictFileMade(conflict)
	}
	if err != nil {
		return Attrs{}, "", fmt.Errorf("conflict on %s, and moving ours to %s failed: %w", p, conflict, err)
	}
	return tuple, conflict, nil
}

// writeTemp uploads the staged content to temp. first, when there is one, runs once the temp is there and before its bytes.
func (wb *WriteBehind) writeTemp(file *FileINode, lrwfp *LocalRWFileProxy, temp, p string, first func() error) (Attrs, error) {
	attrs := file.attrs()
	w, err := wb.fs.getDFSConnector().CreateFileWithGroup(temp, attrs.Mode, true, attrs.DFSGroupName)
	if err != nil {
		return Attrs{}, err
	}
	if first != nil {
		if err := first(); err != nil {
			w.Close()
			return Attrs{}, err
		}
	}
	stat, err := lrwfp.localFile.Stat()
	if err != nil {
		w.Close()
		return Attrs{}, err
	}
	b := make([]byte, 65536)
	r := io.NewSectionReader(lrwfp.localFile, 0, stat.Size())
	for {
		nr, rerr := r.Read(b)
		if nr > 0 {
			if _, werr := w.Write(b[:nr]); werr != nil {
				w.Close()
				return Attrs{}, werr
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			w.Close()
			return Attrs{}, rerr
		}
	}
	if err := w.Close(); err != nil {
		return Attrs{}, err
	}
	wbStage("temp-complete", p)
	// Nobody else writes the temp, so this is exactly our bytes; a rename keeps all three.
	tuple, err := wb.fs.getDFSConnector().Stat(temp)
	if err == syscall.ENOENT {
		err = errTempGone
	}
	return tuple, err
}

func sameVersion(a, b Attrs) bool {
	return a.Inode == b.Inode && a.Size == b.Size && a.Mtime.Equal(b.Mtime)
}

// Unresolved is one path whose upload did not land, for drain answers and logs.
type Unresolved struct {
	Path  string
	Error string
}

// Waits until no entry under prefix (a path, or a directory and everything below it) has a
// queued or uploading generation, or timeout passes. Files open and never closed are not
// waited for. Returns the unresolved entries and whether the timeout passed.
func (wb *WriteBehind) Drain(prefix string, timeout time.Duration) ([]Unresolved, bool) {
	deadline := time.Now().Add(timeout)
	wb.mu.Lock()
	defer wb.mu.Unlock()
	for {
		busy := false
		var out []Unresolved
		for p, e := range wb.entries {
			if !inScope(p, prefix) {
				continue
			}
			switch e.state {
			case wbQueued, wbUploading:
				busy = true
			case wbFailed, wbConflict:
				out = append(out, Unresolved{Path: p, Error: e.err.Error()})
			}
		}
		if !busy {
			sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
			return out, false
		}
		if time.Now().After(deadline) {
			for p, e := range wb.entries {
				if inScope(p, prefix) && (e.state == wbQueued || e.state == wbUploading) {
					out = append(out, Unresolved{Path: p, Error: "still " + e.state.String()})
				}
			}
			sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
			return out, true
		}
		wb.waitUntil(deadline)
	}
}

// lockBy takes m, or gives up at deadline.
func lockBy(m *sync.Mutex, deadline time.Time) bool {
	for !m.TryLock() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

func inScope(p, prefix string) bool {
	return prefix == "" || prefix == "/" || p == prefix || strings.HasPrefix(p, strings.TrimSuffix(prefix, "/")+"/")
}

// Stop fences writes, queues every file written and not closed, and drains everything, all
// within one timeout. The SIGTERM path and the control socket's stop both run it.
//
// Every change is admitted under the file's dataMutex and registered before it happens (admit,
// created), and the fence is set under wb.mu with the snapshot. So the snapshot holds every file
// a change was let into; taking each file's dataMutex waits for a change still running, and any
// change after the fence is refused with EROFS.
func (wb *WriteBehind) Stop(timeout time.Duration) ([]Unresolved, bool) {
	deadline := time.Now().Add(timeout)
	wb.mu.Lock()
	wb.fenced = true
	seen := map[*FileINode]bool{}
	var files []*FileINode
	for _, e := range wb.entries {
		if !seen[e.file] {
			seen[e.file] = true
			files = append(files, e.file)
		}
	}
	wb.mu.Unlock()
	logger.Info(fmt.Sprintf("Write-behind stop: writes fenced, %d files to check", len(files)), nil)

	var busy []Unresolved
	for _, file := range files {
		if !lockBy(&file.dataMutex, deadline) {
			busy = append(busy, Unresolved{Path: file.AbsolutePath(), Error: "still being written at the stop deadline"})
			continue
		}
		if file.isDirty && !file.unlinked.Load() { // deleted since the snapshot
			if size, err := file.stagedSize(); err == nil {
				if _, err := wb.enqueueBy(file, size, deadline, false); err == nil {
					file.isDirty = false
				}
			}
		}
		file.unlockData()
	}
	out, timedOut := wb.Drain("", time.Until(deadline))
	if len(busy) > 0 {
		out, timedOut = append(out, busy...), true
		sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	}
	for _, u := range out {
		logger.Error("Write-behind stop: not on HopsFS", logger.Fields{Operation: Flush, Path: u.Path, Error: u.Error})
	}
	return out, timedOut
}

// Drops the pending entry of p and reloads its base from HopsFS: HopsFS wins. Refused while
// the file is open.
func (wb *WriteBehind) Discard(file *FileINode) error {
	file.lockData()
	defer file.unlockData()
	file.lockFileHandles()
	defer file.unlockFileHandles()
	if len(file.activeHandles) > 0 {
		return syscall.EBUSY
	}
	p := file.AbsolutePath()
	wb.mu.Lock()
	e, ok := wb.entries[p]
	if ok {
		if e.state == wbQueued || e.state == wbUploading {
			wb.mu.Unlock()
			return syscall.EBUSY
		}
		wb.uncount(e)
		delete(wb.entries, p)
		wb.cond.Broadcast()
	}
	wb.mu.Unlock()
	if ok {
		wb.dropLeft(e)
	}

	file.isDirty = false
	if file.fileProxy != nil {
		file.fileProxy.Close()
		file.fileProxy = nil
	}
	if StagingCache != nil {
		StagingCache.Remove(p)
	}
	current, err := wb.fs.getDFSConnector().Stat(p)
	switch {
	case err == nil:
		file.loadedBase = &current
	case err == syscall.ENOENT:
		file.loadedBase = nil
	default:
		return err
	}
	file.InvalidateMetadataCache()
	logger.Info("Write-behind discard: HopsFS version kept", logger.Fields{Operation: Flush, Path: p})
	return nil
}

// Drops the entry of a file unlinked, or replaced by a rename, through the mount, and the hidden files of its saves that
// did not land. held is the file whose dataMutex the caller holds, or nil.
func (wb *WriteBehind) unlinked(p string, held *FileINode) {
	wb.mu.Lock()
	e, ok := wb.entries[p]
	if ok {
		wb.uncount(e)
		delete(wb.entries, p)
		wb.cond.Broadcast()
	}
	wb.mu.Unlock()
	if !ok {
		return
	}
	if e.file != held {
		if !e.file.dataMutex.TryLock() {
			return // an upload of it drops them when it ends, and else the next run of this mount
		}
		defer e.file.unlockData()
	}
	wb.dropLeft(e)
}

// Waits for p's queued or uploading generation, so an unlink or rename sees HopsFS current.
func (wb *WriteBehind) settle(prefix string) error {
	out, timedOut := wb.Drain(prefix, WriteBehindWait)
	if timedOut {
		return syscall.EBUSY
	}
	if len(out) > 0 {
		return wb.unresolvedErrno(prefix)
	}
	return nil
}

// Moves entries of oldPath (a file, or a directory and everything below it) to newPath.
func (wb *WriteBehind) renamed(oldPath, newPath string) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	for p, e := range wb.entries {
		if inScope(p, oldPath) {
			np := newPath + strings.TrimPrefix(p, oldPath)
			delete(wb.entries, p)
			e.path = np
			wb.entries[np] = e
		}
	}
}

// Names of the files under dir that HopsFS does not have yet, for directory listings.
func (wb *WriteBehind) newChildren(dir string) []string {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	var out []string
	for p, e := range wb.entries {
		if path.Dir(p) == dir && e.base == nil && e.landed == 0 {
			out = append(out, path.Base(p))
		}
	}
	return out
}

// stagedMtime is the staged file's mtime. Caller holds file.dataMutex, so no write changes it.
func (file *FileINode) stagedMtime() (time.Time, error) {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	lrwfp, ok := file.fileProxy.(*LocalRWFileProxy)
	if !ok {
		return time.Time{}, os.ErrNotExist
	}
	st, err := lrwfp.localFile.Stat()
	if err != nil {
		return time.Time{}, err
	}
	return st.ModTime(), nil
}

func (file *FileINode) stagedSize() (int64, error) {
	lrwfp, ok := file.fileProxy.(*LocalRWFileProxy)
	if !ok {
		return 0, os.ErrNotExist
	}
	st, err := lrwfp.localFile.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

// Drops a file HopsFS never had (created here, never landed). Returns whether it did. Caller holds
// the file's dataMutex, so no upload of it runs: one marked uploading waits for that lock.
func (wb *WriteBehind) cancelNew(p string) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	e, ok := wb.entries[p]
	if !ok || e.base != nil || e.landed != 0 || e.state == wbConflict {
		return false
	}
	wb.uncount(e)
	delete(wb.entries, p)
	wb.cond.Broadcast()
	return true
}

// Queues the file's content when it was written and not closed. Waits at most WriteBehindWait
// for room, never uploads inline: a rename calls it under its directory's lock. Past the wait it
// answers EBUSY and the file stays dirty, so the writer's close still uploads it.
func (file *FileINode) queueIfDirty() error {
	file.lockData()
	defer file.unlockData()
	if !file.isDirty || file.unlinked.Load() {
		return nil
	}
	size, err := file.stagedSize()
	if err != nil {
		return err
	}
	if _, err = file.FileSystem.WB.enqueueBy(file, size, time.Now().Add(WriteBehindWait), true); err != nil {
		return err
	}
	file.isDirty = false
	return nil
}
