// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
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
	quotaKeptFar  = time.Minute     // more than a tenth of the space and of the names is free
	quotaKeptNone = time.Hour       // without a quota HopsFS walks the whole tree to answer
	quotaFresh    = time.Second     // an answer to refuse a call by is at most this old
	quotaCounted  = 5 * time.Second // HopsFS takes what a delete frees off the used space up to 3 s later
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
	if size <= hdfs.MaxSmallFileSize || q.Block <= 0 {
		return q.left() == 0
	}
	return (size+q.Block-1)/q.Block*q.Block*q.Replication > q.left()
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
	freedAt       time.Time // this mount deleted or shortened a file last
	refreshes     bool      // a question is on its way in the background; protected by mu
}

func (c *quotaCache) get() (answer DirQuota, askedAt, till, freedAt time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.answer, c.askedAt, c.till, c.freedAt
}

// ask gets a new answer, unless somebody got one since. A question that failed counts as no quota for
// quotaKept: HopsFS decides then.
func (c *quotaCache) ask(fs *FileSystem, folder string, since time.Time) DirQuota {
	c.asking.Lock()
	defer c.asking.Unlock()
	if answer, askedAt, _, _ := c.get(); askedAt.After(since) {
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

// freed notes that this mount deleted or shortened a file.
func (c *quotaCache) freed(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.freedAt = now
}

// freedLately: HopsFS may not have counted yet what this mount freed.
func (c *quotaCache) freedLately(now time.Time) bool {
	_, _, _, freedAt := c.get()
	return now.Sub(freedAt) < quotaCounted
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
	answer, askedAt, till, _ := fs.quota.get()
	if fs.Clock.Now().Before(till) {
		return answer
	}
	return fs.quota.ask(fs, folder, askedAt)
}

// quotaRefuses reports whether something at p does not fit, by the kept answer and then by a fresh one.
// The kept answer is renewed in the background. Nothing is refused right after this mount freed space:
// HopsFS decides at the upload, which waits for its count.
func (fs *FileSystem) quotaRefuses(p string, noRoom func(DirQuota) bool) bool {
	folder := fs.quotaFolder()
	if folder == "" || !inScope(p, folder) {
		return false
	}
	c, now := &fs.quota, fs.Clock.Now()
	answer, askedAt, till, _ := c.get()
	switch {
	case askedAt.IsZero():
		answer, askedAt = c.ask(fs, folder, askedAt), now
	case !now.Before(till):
		c.renew(fs, folder, askedAt)
	}
	if !noRoom(answer) || c.freedLately(now) {
		return false
	}
	return now.Sub(askedAt) < quotaFresh || noRoom(c.ask(fs, folder, askedAt))
}

// renew asks in the background, one question at a time.
func (c *quotaCache) renew(fs *FileSystem, folder string, since time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refreshes {
		return
	}
	c.refreshes = true
	go func() {
		c.ask(fs, folder, since)
		c.mu.Lock()
		defer c.mu.Unlock()
		c.refreshes = false
	}()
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
	logger.Warn("Write refused: the file does not fit in what is left of the quota", fh.logInfo(logger.Fields{Operation: Write, ReqOffset: offset, Bytes: n}))
	return syscall.EDQUOT
}

// waitForRoom waits until the quota has room for the file's save, where something was freed a moment ago,
// and tells whether it has. waits is how many seconds there are left. Must be called with dataMutex held
func (file *FileINode) waitForRoom(waits *int) bool {
	c, folder := &file.FileSystem.quota, file.FileSystem.quotaFolder()
	size := int64(file.attrs().Size)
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
