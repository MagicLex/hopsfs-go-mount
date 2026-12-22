// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests, against a real HopsFS, of a directory listing (ls) during which an entry
// changes: HopsFS has answered, and the mount applies the answer only after the change.

import (
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// O_PATH: a descriptor whose fstat asks the mount, with no open of the file and no lookup.
const oPath = 0x200000

// duringListing lists the test's directory through the mount and runs change once HopsFS has
// answered that listing. It returns the names listed. change may not open a path in the directory,
// whose lock the listing holds, nor stop its goroutine, which would leave the kernel unanswered.
func duringListing(e *wbEnv, change func()) []string {
	c := counted(e)
	var once sync.Once
	c.hook(nil, func(p string) {
		if p == e.dir {
			once.Do(change)
		}
	})
	defer c.hook(nil, nil)
	entries, err := os.ReadDir(e.local(""))
	require.NoError(e.t, err)
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestAFileThatLandsDuringAListingKeepsItsNewSize(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		e.writeLocal("f", "old")
		require.Empty(t, e.drain())
		f, err := os.OpenFile(e.local("f"), os.O_WRONLY, 0)
		require.NoError(t, err)
		duringListing(e, func() {
			_, err := f.WriteString("new and longer")
			assert.NoError(t, err)
			assert.NoError(t, f.Close())
			assert.Empty(t, e.drain())
		})
		time.Sleep(3 * CacheAttrsTimeDuration) // the kernel asks the mount again
		var st syscall.Stat_t
		require.NoError(t, syscall.Stat(e.local("f"), &st))
		assert.EqualValues(t, len("new and longer"), st.Size)
		b, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		assert.Equal(t, "new and longer", string(b))
	})
}

func TestANewFileThatLandsDuringAListingIsListed(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		at, release := e.hold("before-publish", "n")
		e.writeLocal("n", "one")
		waitFor(t, at)
		names := duringListing(e, func() {
			release()
			assert.Empty(t, e.drain())
		})
		assert.Contains(t, names, "n")
	})
}

func TestAFileFoundGoneDuringAListingStaysGone(t *testing.T) {
	withShortAttrs(t, func(e *wbEnv) {
		e.writeLocal("g", "one")
		fd, err := syscall.Open(e.local("g"), oPath, 0)
		require.NoError(t, err)
		defer syscall.Close(fd)
		e.settled()
		duringListing(e, func() {
			assert.NoError(t, e.ext.Remove(e.remote("g")))
			var st syscall.Stat_t
			assert.Error(t, syscall.Fstat(fd, &st), "the mount asks HopsFS and learns that the file is gone")
		})
		_, err = e.fs.fileNode(e.remote("g"))
		assert.ErrorIs(t, err, syscall.ENOENT, "a lookup finds no node made from the listing")
	})
}
