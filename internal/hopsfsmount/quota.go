// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Quota of the mounted project: df shows it, and a new name and a write that makes a file longer are
// refused once they do not fit in what is left. HopsFS stays the one that enforces it, at the upload,
// which is too late for a program that saves one large file after another.

// QuotaFolderDepth is how many parts of the mounted path name the folder whose quota counts:
// /Projects/<name>. A variable for the tests, which set a quota on a folder of their own.
var QuotaFolderDepth = 2

const (
	quotaKept     = 5 * time.Second
	quotaKeptFar  = time.Minute      // more than a tenth of the space and of the names is free
	quotaKeptNone = time.Hour        // without a quota HopsFS walks the whole tree to answer
	quotaFresh    = time.Second      // an answer to refuse a call by is at most this old
	quotaFirst    = 2 * time.Second  // the first call of a mount waits so long for its answer
	quotaCounted  = 15 * time.Second // HopsFS takes what a delete frees off the used space 0.4 s later at the median, and later than 5 s when many clients write
)

// DirQuota is what HopsFS records for a folder. A negative quota is none.
type DirQuota struct {
	SpaceQuota, SpaceUsed int64 // bytes, replication counted
	NameQuota, Names      int64 // files and folders, the folder itself included
	Block, Replication    int64 // of a new file
}

var noQuota = DirQuota{SpaceQuota: -1, NameQuota: -1}

func (q DirQuota) left() int64 { return max(q.SpaceQuota-q.SpaceUsed, 0) }

// noRoomForName: nothing is left for a new file or folder.
func (q DirQuota) noRoomForName() bool {
	return q.SpaceQuota >= 0 && q.left() == 0 || q.NameQuota >= 0 && q.Names >= q.NameQuota
}

// noRoomFor reports whether HopsFS refuses the upload of a file of size bytes: it holds whole blocks for
// it, and the file that it replaces counts until then. A small file has no block.
func (q DirQuota) noRoomFor(size int64) bool {
	if q.SpaceQuota < 0 {
		return false
	}
	if q.isSmall(size) {
		return q.left() == 0
	}
	return q.needs(size) > q.left()
}

func (q DirQuota) isSmall(size int64) bool { return size <= hdfs.MaxSmallFileSize || q.Block <= 0 }

// needs is what HopsFS counts for the upload of a file of size bytes.
func (q DirQuota) needs(size int64) int64 {
	if q.isSmall(size) {
		return size
	}
	return (size + q.Block - 1) / q.Block * q.Block * q.Replication
}

func (q DirQuota) kept() time.Duration {
	far := func(quota, used int64) bool { return quota < 0 || quota-used > quota/10 }
	switch {
	case q.SpaceQuota < 0 && q.NameQuota < 0:
		return quotaKeptNone
	case far(q.SpaceQuota, q.SpaceUsed) && far(q.NameQuota, q.Names):
		return quotaKeptFar
	}
	return quotaKept
}

// quotaCache is the mount's last answer. asking is held while HopsFS is asked, so requests at the same
// time share the answer, and mu never is: a HopsFS that is away holds no write back that fits.
type quotaCache struct {
	asking        sync.Mutex
	mu            sync.Mutex
	answer        DirQuota
	askedAt, till time.Time
	freed         []freedSpace  // by this mount in the last quotaCounted, oldest first
	waited        bool          // a call has waited for the first answer
	renewed       chan struct{} // closed when the question that is on its way in the background has its answer; nil: none is
}

// freedSpace is what a delete, or a save over a file, took off the used space.
type freedSpace struct {
	at           time.Time
	bytes, names int64
}

func (c *quotaCache) get() (answer DirQuota, askedAt, till time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.answer, c.askedAt, c.till
}

// ask gets a new answer, unless somebody got one since. A question that failed counts as no quota for
// quotaKept: HopsFS decides then.
func (c *quotaCache) ask(fs *FileSystem, folder string, since time.Time) DirQuota {
	c.asking.Lock()
	defer c.asking.Unlock()
	if answer, askedAt, _ := c.get(); askedAt.After(since) {
		return answer
	}
	answer, err := fs.getDFSConnector().Quota(folder)
	kept := answer.kept()
	if err != nil {
		logger.Warn("Failed to read the quota", logger.Fields{Operation: StatFS, Path: folder, Error: err})
		answer, kept = noQuota, quotaKept
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.answer, c.askedAt = answer, fs.Clock.Now()
	c.till = c.askedAt.Add(kept)
	return answer
}

// free notes that this mount freed bytes and names.
func (c *quotaCache) free(now time.Time, bytes, names int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetCounted(now)
	c.freed = append(c.freed, freedSpace{now, bytes, names})
}

// forgetCounted drops what HopsFS has counted by now. Caller holds c.mu.
func (c *quotaCache) forgetCounted(now time.Time) {
	for len(c.freed) > 0 && now.Sub(c.freed[0].at) >= quotaCounted {
		c.freed = c.freed[1:]
	}
}

// freedLately: HopsFS may not have counted yet what this mount freed.
func (c *quotaCache) freedLately(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetCounted(now)
	return len(c.freed) > 0
}

// withFreed is the answer with what this mount freed since taken off: HopsFS may not have counted it.
func (c *quotaCache) withFreed(answer DirQuota, now time.Time) DirQuota {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetCounted(now)
	for _, f := range c.freed {
		answer.SpaceUsed -= f.bytes * max(answer.Replication, 1)
		answer.Names -= f.names
	}
	return answer
}

// quotaFolder is the folder whose quota counts for this mount, "" for a mount of any other path.
func (fs *FileSystem) quotaFolder() string {
	parts := strings.Split(strings.Trim(path.Clean(fs.SrcDir), "/"), "/")
	if len(parts) < QuotaFolderDepth || parts[0] != "Projects" {
		return ""
	}
	return "/" + strings.Join(parts[:QuotaFolderDepth], "/")
}

// dirQuota is the quota df shows, at most quotaKeptNone old.
func (fs *FileSystem) dirQuota() DirQuota {
	folder := fs.quotaFolder()
	if folder == "" {
		return noQuota
	}
	answer, askedAt, till := fs.quota.get()
	if fs.Clock.Now().Before(till) {
		return answer
	}
	return fs.quota.ask(fs, folder, askedAt)
}

// quotaRefuses reports whether something at p does not fit, by the kept answer and then by a fresh one.
// What this mount freed a moment ago counts as room: when HopsFS sees it otherwise at the upload, that
// waits for its count. The kept answer is renewed in the background.
func (fs *FileSystem) quotaRefuses(p string, noRoom func(DirQuota) bool) bool {
	folder := fs.quotaFolder()
	if folder == "" || !inScope(p, folder) {
		return false
	}
	c, now := &fs.quota, fs.Clock.Now()
	answer, askedAt, till := c.get()
	if !now.Before(till) {
		renewed := c.renew(fs, folder, askedAt)
		if askedAt.IsZero() {
			if !c.waitFirst(renewed) {
				return false // HopsFS is away, or slow: it decides at the upload
			}
			answer, askedAt, _ = c.get()
		}
	}
	if !noRoom(c.withFreed(answer, now)) {
		return false
	}
	return now.Sub(askedAt) < quotaFresh || noRoom(c.withFreed(c.ask(fs, folder, askedAt), now))
}

// waitFirst waits for the answer to the mount's first question, one call and for quotaFirst at most.
func (c *quotaCache) waitFirst(renewed <-chan struct{}) bool {
	c.mu.Lock()
	wait := quotaFirst
	if c.waited {
		wait = 0
	}
	c.waited = true
	c.mu.Unlock()
	select {
	case <-renewed:
		return true
	case <-time.After(wait):
		return false
	}
}

// renew asks in the background, one question at a time. The channel closes with the answer.
func (c *quotaCache) renew(fs *FileSystem, folder string, since time.Time) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.renewed != nil {
		return c.renewed
	}
	renewed := make(chan struct{})
	c.renewed = renewed
	go func() {
		c.ask(fs, folder, since)
		c.mu.Lock()
		defer c.mu.Unlock()
		c.renewed = nil
		close(renewed)
	}()
	return renewed
}

// noRoomMessage says for the log what a refused file of size bytes needs and what is left, both as HopsFS counts.
func (fs *FileSystem) noRoomMessage(size int64) string {
	folder := fs.quotaFolder()
	answer, askedAt, _ := fs.quota.get()
	if folder != "" && fs.Clock.Now().Sub(askedAt) >= quotaFresh {
		answer = fs.quota.ask(fs, folder, askedAt)
	}
	switch {
	case answer.NameQuota >= 0 && answer.Names >= answer.NameQuota:
		return fmt.Sprintf("The project has no room for one more file: it has %d files and folders of %d", answer.Names, answer.NameQuota)
	case answer.SpaceQuota >= 0:
		return fmt.Sprintf("The project's storage has no room for this file of %d bytes: HopsFS counts whole blocks during a save, here %d bytes, and %d of %d are free", size, answer.needs(size), answer.left(), answer.SpaceQuota)
	}
	return "The project's quota has no room for this file"
}

// checkQuotaForCreate is EDQUOT for a create of a new name when nothing is left. A name that HopsFS
// has goes on: the kernel is sent back to look it up, and opens it.
func (fs *FileSystem) checkQuotaForCreate(p string) error {
	if !fs.quotaRefuses(p, DirQuota.noRoomForName) {
		return nil
	}
	if _, err := fs.getDFSConnector().Stat(p); err != syscall.ENOENT {
		return nil
	}
	logger.Warn("Create refused: nothing is left of the quota", logger.Fields{Operation: Create, Path: p})
	return syscall.EDQUOT
}

// checkQuotaForWrite is EDQUOT for a write of n bytes at offset that makes the file longer than what is
// left has room for. A write inside the file's length passes. Caller holds dataMutex.
func (fh *FileHandle) checkQuotaForWrite(offset int64, n int) error {
	lrwfp, ok := fh.File.fileProxy.(*LocalRWFileProxy)
	if !ok || fh.File.unlinked.Load() { // what is written to a deleted file stays local
		return nil
	}
	info, err := lrwfp.localFile.Stat()
	if err != nil {
		return err
	}
	end := offset + int64(n)
	if end <= info.Size() || !fh.File.FileSystem.quotaRefuses(fh.File.AbsolutePath(), func(q DirQuota) bool { return q.noRoomFor(end) }) {
		return nil
	}
	// The program was writing the file anew. A cut version never replaces the whole one on HopsFS.
	if fh.File.cut {
		fh.File.refused = fh.File.refused.and(span{offset, end})
	}
	logger.Warn("Write refused. "+fh.File.FileSystem.noRoomMessage(end), fh.logInfo(logger.Fields{Operation: Write, ReqOffset: offset, Bytes: n}))
	return syscall.EDQUOT
}

// cutTo notes that a program made the file size bytes long. Caller holds dataMutex.
func (file *FileINode) cutTo(size int64) {
	file.cut = file.cut || size < file.copyOf.size
	file.again = min(file.again, size)
	if size == 0 { // it is written anew once more
		file.refused = span{}
	} else if !file.refused.empty() {
		file.refused.from = min(file.refused.from, size)
	}
}

// span is the bytes from one offset up to another.
type span struct{ from, to int64 }

func (s span) empty() bool { return s.to <= s.from }

func (s span) and(more span) span {
	if s.empty() {
		return more
	}
	return span{min(s.from, more.from), max(s.to, more.to)}
}

// wrote takes n bytes that a program wrote at offset off the missing ones. A program that goes on after a
// refused write, as a log does, or that tries it again leaves no gap, and its file is saved. One that
// writes on behind the gap does not. Caller holds dataMutex.
func (file *FileINode) wrote(offset int64, n int, localFile *os.File) {
	gap, end := &file.refused, offset+int64(n)
	if gap.empty() || offset > gap.from || end <= gap.from {
		return
	}
	gap.from = end
	if info, err := localFile.Stat(); err == nil && info.Size() <= end {
		*gap = span{} // the file ends here
	}
}

// sizeOnHopsFS is how many bytes a delete of the file frees.
func (file *FileINode) sizeOnHopsFS() int64 {
	if file.fileHandleMutex.TryLock() { // an open holds it for the length of a download
		defer file.fileHandleMutex.Unlock()
		if file.copyOf.size > 0 {
			return file.copyOf.size
		}
	}
	return int64(file.attrs().Size)
}

// waitForRoom waits until the quota has room for the file's save, where something was freed a moment ago,
// and tells whether it has. waits is how many seconds there are left. Must be called with dataMutex held
func (file *FileINode) waitForRoom(waits *int) bool {
	c, folder := &file.FileSystem.quota, file.FileSystem.quotaFolder()
	size := file.sizeToSave()
	for *waits > 0 && c.freedLately(file.FileSystem.Clock.Now()) {
		*waits--
		time.Sleep(time.Second)
		if folder == "" || !c.ask(file.FileSystem, folder, file.FileSystem.Clock.Now()).noRoomFor(size) {
			return true
		}
	}
	return false
}

func inScope(p, prefix string) bool {
	return prefix == "" || prefix == "/" || p == prefix || strings.HasPrefix(p, strings.TrimSuffix(prefix, "/")+"/")
}

// sizeToSave is the size of the local copy. The attributes have that of the version before, when the file
// was written anew.
func (file *FileINode) sizeToSave() int64 {
	size := int64(file.attrs().Size)
	file.lockFileHandles()
	defer file.unlockFileHandles()
	if lrwfp, ok := file.fileProxy.(*LocalRWFileProxy); ok {
		if info, err := lrwfp.localFile.Stat(); err == nil {
			size = info.Size()
		}
	}
	return size
}
