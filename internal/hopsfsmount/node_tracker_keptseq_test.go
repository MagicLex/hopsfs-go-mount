// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A pass that found a kept node's upload landed ends that keep only: the node
// looked up, written and kept again before the pass takes the lock again stays.
func TestReleaseKeptLeavesANodeKeptAgainDuringThePass(t *testing.T) {
	f := newWBTrackerFixture(t)
	dir := f.dir(f.root, "a")
	file := f.staged(t, dir, "b.py")
	wb := f.fs.WB

	file.Unregister()
	require.True(t, file.is(nodeKept))
	f.land(file)

	ran := false
	releaseKeptHook = func() {
		if ran {
			return
		}
		ran = true
		require.True(t, file.Register(), "the kernel looks the file up again")
		require.NoError(t, wb.admit(file))
		_, err := wb.enqueue(file, stagedSize)
		require.NoError(t, err)
		file.Unregister()
		require.True(t, file.is(nodeKept))
	}
	t.Cleanup(func() { releaseKeptHook = nil })

	f.pass()
	require.True(t, ran, "the pass found the first keep landed")
	assert.True(t, file.is(nodeKept), "the second keep is not ended by the pass that checked the first")
	lookup(t, dir, "b.py", file)

	f.land(file)
	f.pass()
	assert.True(t, nodeIsDead(file), "once the second upload landed, the next pass ends it")
}
