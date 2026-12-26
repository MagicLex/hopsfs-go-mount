// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

const mb = 1 << 20

// loop saves again and again for the time d, each save taking work, and returns how many began and the longest wait.
func loop(p *fsyncPace, now *time.Time, d, work time.Duration, cost int64) (saves int, longest time.Duration) {
	for end := now.Add(d); now.Before(end); saves++ {
		wait := p.take(*now, cost)
		longest = max(longest, wait)
		*now = now.Add(wait + work)
	}
	return saves, longest
}

func TestThePaceBoundsWhatIsSentAgain(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, c := range []struct {
		name        string
		cost        int64
		work        time.Duration
		least, most int
		longest     time.Duration
	}{
		{"a small file, two saves a second", 100 << 10, 73 * time.Millisecond, 7100, 7300, time.Second},
		{"8 MB, one save in 4 s", 8 * mb, 570 * time.Millisecond, 890, 910, 4 * time.Second},
		{"a cost above the largest one", 5000 * mb, time.Second, 355, 365, fsyncLongestWait / 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			now := start
			saves, longest := loop(&fsyncPace{perSecond: 2 * mb}, &now, time.Hour, c.work, c.cost)
			assert.GreaterOrEqual(t, saves, c.least)
			assert.LessOrEqual(t, saves, c.most)
			assert.LessOrEqual(t, longest, c.longest)
		})
	}
}

func TestANewMountHasNothingSavedUp(t *testing.T) {
	p, now := &fsyncPace{perSecond: 2 * mb}, time.Unix(1000, 0)
	assert.Zero(t, p.take(now, 4*mb), "the first save goes at once")
	assert.Equal(t, 2*time.Second, p.take(now, 4*mb), "the second one waits for it")
}

func TestAQuietMountSavesAFewInARow(t *testing.T) {
	p, now := &fsyncPace{perSecond: 2 * mb}, time.Unix(1000, 0)
	p.take(now, 0)
	now = now.Add(time.Hour)
	free := 0
	for p.take(now, 0) == 0 {
		free++
	}
	assert.Equal(t, 21, free, "the largest balance in saves of the least cost, and the one that takes it below 0")
}

// Eight programs that save large files owe more than the pace pays. A small file beside them does not
// wait for what they leave behind.
func TestTheBalanceHasAFloor(t *testing.T) {
	p, now := &fsyncPace{perSecond: 2 * mb}, time.Unix(1000, 0)
	for range 360 {
		for range 8 {
			assert.LessOrEqual(t, p.take(now, 500*mb), fsyncLongestWait)
		}
		now = now.Add(10 * time.Second)
	}
	now = now.Add(fsyncLongestWait)
	assert.Zero(t, p.take(now, 0), "twenty seconds after them everything is paid for")
}

func TestNoPaceNoWait(t *testing.T) {
	p := &fsyncPace{}
	for range 100 {
		assert.Zero(t, p.take(time.Unix(1000, 0), 500*mb))
	}
}

// The counts of a minute are one line, and the next minute begins at nothing.
func TestTheCountsOfAMinute(t *testing.T) {
	p, now := &fsyncPace{}, time.Unix(1000, 0)
	p.add(now, fsyncCount{saves: 1, sent: 10, again: 4, longest: time.Second})
	p.add(now.Add(30*time.Second), fsyncCount{failed: 1, joins: 2, longest: 3 * time.Second})
	assert.Equal(t, fsyncCount{since: now, calls: 2, saves: 1, failed: 1, sent: 10, again: 4, joins: 2, longest: 3 * time.Second}, p.count)
	p.add(now.Add(time.Minute), fsyncCount{})
	assert.Zero(t, p.count, "the line is written")
	p.add(now.Add(2*time.Minute), fsyncCount{saves: 1})
	p.end(now.Add(2 * time.Minute))
	assert.Zero(t, p.count, "the mount ends in the first minute")
}
