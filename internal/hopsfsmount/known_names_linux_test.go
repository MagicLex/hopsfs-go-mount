// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests, against a real HopsFS, of lookups that a directory's listing answers.
// Tests of what ends such a record use a window far longer than the test, so that the end of the
// window cannot be what makes them pass.

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const longWindow = 10 * time.Minute

func withWindow(t *testing.T, window time.Duration, fn func(e *wbEnv, c *countingAccessor)) {
	d := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = window
	t.Cleanup(func() { CacheAttrsTimeDuration = d })
	withWriteBehind(t, func(e *wbEnv) { fn(e, counted(e)) })
}

func (e *wbEnv) absent(name string) {
	e.t.Helper()
	_, err := os.Stat(e.local(name))
	assert.ErrorIs(e.t, err, os.ErrNotExist, name)
}

func (e *wbEnv) present(name string) {
	e.t.Helper()
	_, err := os.Stat(e.local(name))
	assert.NoError(e.t, err, name)
}

// node is the mount's node of a directory below the test's own.
func (e *wbEnv) node(name string) *DirINode {
	root, err := e.fs.Root()
	require.NoError(e.t, err)
	node := root
	for _, part := range strings.Split(strings.Trim(e.remote(name), "/"), "/") {
		dir := node.(*DirINode)
		dir.lockMutex()
		node, err = dir.LookupInt(Lookup, part)
		dir.unlockMutex()
		require.NoError(e.t, err)
	}
	return node.(*DirINode)
}

// known makes the directory's record with a listing and checks that it answers.
func (e *wbEnv) known(name string) *DirINode {
	_, err := os.ReadDir(e.local(name))
	require.NoError(e.t, err)
	dir := e.node(name)
	require.True(e.t, dir.knownAbsent("no such name"))
	return dir
}

func TestTheSecondAbsentNameListsTheDirectory(t *testing.T) {
	withWindow(t, 3*time.Second, func(e *wbEnv, c *countingAccessor) {
		e.writeExternal("there", "one")
		for i := 0; i < 20; i++ {
			e.absent(fmt.Sprintf("a%d", i))
		}
		stats, lists := c.in(e.dir)
		assert.Equal(t, 1, stats, "stats of absent names")
		assert.Equal(t, 1, lists)
		e.present("there")

		time.Sleep(CacheAttrsTimeDuration)
		stats, lists = c.in(e.dir)
		for i := 0; i < 20; i++ {
			e.absent(fmt.Sprintf("b%d", i))
		}
		statsAfter, listsAfter := c.in(e.dir)
		assert.Equal(t, 1, statsAfter-stats, "stats after the window")
		assert.Equal(t, 1, listsAfter-lists, "listings after the window")
	})
}

func TestLookupsAtOnceShareOneListing(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		e.absent("first")
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				e.absent(fmt.Sprintf("a%d", i))
			}()
		}
		wg.Wait()
		stats, lists := c.in(e.dir)
		assert.Equal(t, 1, stats)
		assert.Equal(t, 1, lists)
	})
}

func TestAnotherClientsFileIsFoundWhileTheMountWrites(t *testing.T) {
	withWindow(t, 3*time.Second, func(e *wbEnv, _ *countingAccessor) {
		e.known("")
		e.writeExternal("theirs", "one")
		wrote := time.Now()
		for i := 0; ; i++ {
			if _, err := os.Stat(e.local("theirs")); err == nil {
				break
			}
			require.Less(t, time.Since(wrote), CacheAttrsTimeDuration+time.Second, "the mount's own writes keep an old answer alive")
			e.writeLocal(fmt.Sprintf("ours%d", i), "x")
		}
	})
}

func TestAMkdirProvesNothingAboutTheDirectory(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		e.writeExternal("d/theirs", "one")
		e.absent("d/x")
		e.present("d/theirs")
	})
}

func TestADirectoryAnotherClientMadeIsFoundAfterTheMkdirFails(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		e.known("")
		e.absent("d")
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		e.writeExternal("d/theirs", "one")
		require.ErrorIs(t, os.Mkdir(e.local("d"), 0755), os.ErrExist)
		e.present("d/theirs")
	})
}

// The tracker takes a node out of its directory once the kernel has forgotten it.
func TestANameWhoseNodeIsGoneIsAskedFor(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		dir := e.known("")
		e.writeLocal("f", "one") // not in the listing
		require.Empty(t, e.drain())
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		for _, name := range []string{"f", "d"} {
			require.True(t, dir.removeChildIfSame(name, dir.getChildInode(Lookup, name)))
			require.True(t, dir.knownAbsent("no such name"), "the record holds for other names")
			_, err := dir.Lookup(context.Background(), name)
			assert.NoError(t, err, name)
		}
	})
}

func TestARemovedNameIsKnownAbsent(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		e.writeExternal("a", "one")
		e.writeExternal("b", "one")
		dir := e.known("")
		require.NoError(t, os.Remove(e.local("a")))
		require.NoError(t, os.Rename(e.local("b"), e.local("c")))
		assert.True(t, dir.knownAbsent("a"))
		assert.True(t, dir.knownAbsent("b"))
		e.present("c")
	})
}

func TestADrainEndsEveryAbsentAnswer(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		socket := filepath.Join(t.TempDir(), "control.sock")
		l, err := ServeControlSocket(e.fs, socket)
		require.NoError(t, err)
		defer l.Close()
		drain := func() {
			conn, err := net.Dial("unix", socket)
			require.NoError(t, err)
			defer conn.Close()
			fmt.Fprintf(conn, "drain 30 %s\n", e.dir)
			reply, err := io.ReadAll(conn)
			require.NoError(t, err)
			require.Contains(t, string(reply), "exit 0")
		}

		// One name asked for in a directory that was never listed: the stat's own answer is kept.
		require.NoError(t, e.ext.Mkdir(e.remote("unlisted"), 0755))
		e.absent("unlisted/theirs")
		e.writeExternal("unlisted/theirs", "one")
		e.absent("unlisted/theirs")
		drain()
		e.present("unlisted/theirs")

		e.known("")
		e.absent("theirs")
		e.writeExternal("theirs", "one")
		e.absent("theirs")
		drain()
		e.present("theirs")

		// A drain while HopsFS is being asked ends the answer on its way, too.
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		var once sync.Once
		c.hook(func(p string) {
			if p == e.remote("d/x") {
				once.Do(drain)
			}
		}, nil)
		e.absent("d/x")
		assert.False(t, e.node("d").checkNegativeCache(Lookup, "x"), "a stat's answer")
		c.hook(nil, func(p string) {
			if p == e.remote("d") {
				drain()
			}
		})
		_, err = os.ReadDir(e.local("d"))
		require.NoError(t, err)
		assert.False(t, e.node("d").knownAbsent("x"), "a listing's answer")
	})
}

func TestAConflictFileIsFoundByName(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		e.writeExternal("f", "theirs")
		dir := e.known("")
		h, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer h.Close()
		time.Sleep(1100 * time.Millisecond)
		e.writeExternal("f", "theirs2")
		_, err = h.WriteAt([]byte("ours"), 0)
		require.NoError(t, err)
		require.NoError(t, h.Close())
		require.Len(t, e.drain(), 1)
		conflicts := e.conflictFiles("f")
		require.Len(t, conflicts, 1)
		require.True(t, dir.knownAbsent("no such name"), "the record holds for other names")
		e.present(conflicts[0])
	})
}

// The kernel looks a rename's source up first, but its node can be gone by the time the rename
// comes: then no node reaches the new directory.
func TestARenameOfAnUncachedFileIsFound(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		for _, d := range []string{"from", "to"} {
			require.NoError(t, e.ext.Mkdir(e.remote(d), 0755))
		}
		e.writeExternal("from/f", "one")
		to, from := e.known("to"), e.node("from")
		require.NoError(t, from.Rename(context.Background(), &fuse.RenameRequest{OldName: "f", NewName: "f"}, to))
		require.True(t, to.knownAbsent("no such name"), "the record holds for other names")
		e.present("to/f")
	})
}

func TestALargeDirectoryIsNeverKnown(t *testing.T) {
	entries := KnownNamesMaxEntries
	KnownNamesMaxEntries = 2
	t.Cleanup(func() { KnownNamesMaxEntries = entries })
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		for _, name := range []string{"a", "b", "c"} {
			e.writeExternal(name, "one")
		}
		_, err := os.ReadDir(e.local(""))
		require.NoError(t, err)
		for i := 0; i < 5; i++ {
			e.absent(fmt.Sprintf("x%d", i))
		}
		stats, lists := c.in(e.dir)
		assert.Equal(t, 5, stats)
		assert.Equal(t, 1, lists, "only the listing the test asked for")
	})
}

// Whether the mount lists a directory by itself rests on this count.
func TestAStatAndAListingGiveADirectorysEntries(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		for _, name := range []string{"d/a", "d/b", "d/c"} {
			e.writeExternal(name, "one")
		}
		stat, err := c.Stat(e.remote("d"))
		require.NoError(t, err)
		listed, err := c.ReadDir(e.dir)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		for _, attrs := range []Attrs{stat, listed[0]} {
			assert.True(t, attrs.EntriesKnown)
			assert.Equal(t, 3, attrs.Entries)
		}
	})
}

func TestADirectoryTheUserMayNotListIsAskedOnce(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
		require.NoError(t, e.ext.Chmod(e.remote("d"), 0311))
		for i := 0; i < 6; i++ {
			e.absent(fmt.Sprintf("d/x%d", i))
		}
		stats, lists := c.in(e.remote("d"))
		assert.Equal(t, 6, stats)
		assert.Equal(t, 1, lists)
	})
}

// mv d old && mkdir d while HopsFS is asked for d: the answer is the new directory's, and the node
// that asked is old by then. The rename and the mkdir are called on the nodes, so that no kernel
// lock orders them after the listing.
func TestAListingOfADirectoryThatMovedIsNotKept(t *testing.T) {
	for how, list := range map[string]func(e *wbEnv){
		"the mount's own": func(e *wbEnv) { e.absent("d/x"); e.absent("d/y") },
		"ls": func(e *wbEnv) {
			_, err := os.ReadDir(e.local("d"))
			require.NoError(e.t, err)
		},
	} {
		t.Run(how, func(t *testing.T) {
			withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
				ctx := context.Background()
				require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
				e.writeExternal("d/ours", "one")
				parent, dir := e.node(""), e.node("d")
				var once sync.Once
				c.mu.Lock()
				c.onList = func(p string) {
					if p != e.remote("d") {
						return
					}
					once.Do(func() {
						assert.NoError(t, parent.Rename(ctx, &fuse.RenameRequest{OldName: "d", NewName: "old"}, parent))
						_, err := parent.Mkdir(ctx, &fuse.MkdirRequest{Name: "d", Mode: os.ModeDir | 0755})
						assert.NoError(t, err)
						e.writeExternal("d/theirs", "one")
					})
				}
				c.mu.Unlock()
				list(e)
				require.Equal(t, e.remote("old"), dir.AbsolutePath(), "the directory moved during the listing")
				_, err := dir.Lookup(ctx, "ours")
				assert.NoError(t, err, "a file of the directory that moved")
				_, err = dir.Lookup(ctx, "theirs")
				assert.ErrorIs(t, err, syscall.ENOENT, "a file of the directory made at its path")
			})
		})
	}
}

// A directory nobody asks again keeps no names. The tests' mounts run no tracker worker.
func TestAPassEndsARecordWhoseTimeIsOver(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		dir := e.known("")
		tracker := e.fs.tracker
		tracker.pass(time.Now())
		require.True(t, dir.knownAbsent("no such name"), "its time is not over")
		tracker.pass(time.Now().Add(longWindow + time.Minute))
		dir.lockChildrenMutex()
		defer dir.unlockChildrenMutex()
		assert.Nil(t, dir.known)
		assert.Empty(t, tracker.records)
	})
}

// The record compares the name asked for with the bytes HopsFS returns. A name that is not valid
// UTF-8 needs no case here: the namenode refuses it.
func TestAnAccentedNameIsFoundAfterAListing(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, _ *countingAccessor) {
		const name = "café.txt"
		e.writeLocal(name, "one")
		require.Empty(t, e.drain())
		dir := e.node("")
		require.True(t, dir.removeChildIfSame(name, dir.getChildInode(Lookup, name)))
		_, err := dir.ReadDirAll(context.Background())
		require.NoError(t, err)
		dir.removeChildIfSame(name, dir.getChildInode(Lookup, name)) // the listing's own node
		dir.lockChildrenMutex()
		_, listed := dir.known.names[name]
		dir.unlockChildrenMutex()
		assert.True(t, listed)
		_, err = dir.Lookup(context.Background(), name)
		assert.NoError(t, err)
	})
}

// The mount's own listing runs beside uploads that land, as ls does.
func TestAFileThatLandsDuringTheMountsOwnListing(t *testing.T) {
	withWindow(t, longWindow, func(e *wbEnv, c *countingAccessor) {
		e.writeLocal("f", "old")
		require.Empty(t, e.drain())
		at, release := e.hold("before-publish", "n")
		released := sync.OnceFunc(release)
		defer released() // else a failure here leaves the unmount waiting
		e.writeLocal("n", "new file")
		waitFor(t, at)
		f, err := os.OpenFile(e.local("f"), os.O_WRONLY, 0)
		require.NoError(t, err)
		dir := e.node("")
		dir.lockChildrenMutex()
		dir.known, dir.absences = nil, 0 // the listing under test is the next one
		dir.unlockChildrenMutex()
		_, before := c.in(e.dir)
		var once sync.Once
		c.hook(nil, func(p string) {
			if p != e.dir {
				return
			}
			once.Do(func() {
				released()
				_, err := f.WriteString("new and longer")
				assert.NoError(t, err)
				assert.NoError(t, f.Close())
				assert.Empty(t, e.drain())
				assert.True(t, dir.removeChildIfSame("n", dir.getChildInode(Lookup, "n")))
			})
		})
		e.absent("x")
		e.absent("y")
		c.hook(nil, nil)
		_, after := c.in(e.dir)
		require.Equal(t, 1, after-before, "the mount listed the directory")
		require.True(t, dir.knownAbsent("no such name"), "the listing answers")
		_, err = dir.Lookup(context.Background(), "n")
		assert.NoError(t, err, "landed during the listing, so not in it")
		b, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		assert.Equal(t, "new and longer", string(b))
	})
}
