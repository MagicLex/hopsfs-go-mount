// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"context"
	"fmt"
	"sync"
	"time"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

const (
	fsyncLongestWait = 20 * time.Second // of one call, beside others; a program that saves alone waits half of it
	fsyncLeastCost   = 1 << 20          // so that small files are bound in saves too
)

// fsyncPace spaces the saves at an fsync by the bytes that they send to HopsFS again, for the whole mount.
// A save starts once the ones before it are paid for. What a program has written anew is free.
type fsyncPace struct {
	perSecond int64 // 0: no pace

	mutex   sync.Mutex
	balance int64 // below 0 while saves are not paid for yet
	at      time.Time
	count   fsyncCount
}

// fsyncCount is what the fsyncs since the last line in the log have done.
type fsyncCount struct {
	since                             time.Time
	calls, saves, failed, sent, again int64
	joins                             int
	longest                           time.Duration
}

// fsyncLine is how the line of the counts begins, at the level that a pod's mount logs. It names no file.
const fsyncLine = "Fsyncs of this mount"

// add counts one fsync, and writes the line once a minute at most. The mount's end writes the last one.
func (p *fsyncPace) add(now time.Time, one fsyncCount) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	c := &p.count
	if c.since.IsZero() {
		c.since = now
	}
	c.calls++
	c.saves += one.saves
	c.failed += one.failed
	c.sent += one.sent
	c.again += one.again
	c.joins += one.joins
	c.longest = max(c.longest, one.longest)
	if now.Sub(c.since) >= time.Minute {
		c.write(now)
	}
}

// write writes the line and begins to count anew. Caller holds mutex.
func (c *fsyncCount) write(now time.Time) {
	logger.Warn(fmt.Sprintf("%s: %d calls, %d saves, %d failed, %d bytes sent, %d of them again, %d joins, longest wait %d ms, in %d s", fsyncLine,
		c.calls, c.saves, c.failed, c.sent, c.again, c.joins, c.longest.Milliseconds(), int(now.Sub(c.since).Seconds())), logger.Fields{Operation: Fsync})
	*c = fsyncCount{}
}

// end writes what is counted and not in the log yet.
func (p *fsyncPace) end(now time.Time) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.count.calls > 0 {
		p.count.write(now)
	}
}

// take charges a save and returns how long it has to wait for the ones before it. A save costs at most
// what half of fsyncLongestWait brings, and the balance stops at fsyncLongestWait below 0: a call that
// waits has not begun, so its own cost comes on top of what it waits for. A mount that was quiet has
// room for a few saves in a row.
func (p *fsyncPace) take(now time.Time, cost int64) time.Duration {
	if p.perSecond <= 0 {
		return 0
	}
	p.mutex.Lock()
	defer p.mutex.Unlock()
	most := p.perSecond * int64(fsyncLongestWait/time.Second) / 2
	if passed := now.Sub(p.at); p.at.IsZero() { // a new mount has nothing saved up: many start at once
		p.at = now
	} else if passed > 0 {
		p.balance = min(most, p.balance+int64(min(passed.Seconds(), 2*fsyncLongestWait.Seconds())*float64(p.perSecond)))
		p.at = now
	}
	wait := time.Duration(0)
	if p.balance < 0 {
		wait = time.Duration(float64(-p.balance) / float64(p.perSecond) * float64(time.Second))
	}
	p.balance = max(-2*most, p.balance-min(most, max(cost, fsyncLeastCost)))
	return wait
}

// waitForFsync holds an fsync back as the pace says, without dataMutex. A signal ends the wait and not
// the save: an fsync that fails for a program's timer would read as a broken disk.
func (file *FileINode) waitForFsync(ctx context.Context) time.Duration {
	file.lockData()
	dirty, again := file.isDirty && !file.unlinked.Load(), file.again // a file without a name is not saved
	file.unlockData()
	if !dirty {
		return 0
	}
	wait := file.FileSystem.fsyncPace.take(file.FileSystem.Clock.Now(), again)
	if wait <= 0 {
		return 0
	}
	begun := file.FileSystem.Clock.Now()
	select {
	case <-file.FileSystem.Clock.After(wait):
	case <-ctx.Done():
	}
	return file.FileSystem.Clock.Now().Sub(begun)
}
