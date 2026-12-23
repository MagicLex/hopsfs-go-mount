// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that is deleted, or replaced by a rename, while a program holds it
// open, against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR), with write-behind and without.
// Results are read back through a second client.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openChanged opens name and changes it: a new file, or one HopsFS has. The caller closes it in any
// case, before the unmount, which waits for it.
func (e *wbEnv) openChanged(name string, onHopsFS bool) *os.File {
	if onHopsFS {
		e.writeLocal(name, "old")
		e.landed()
	}
	f, err := os.OpenFile(e.local(name), os.O_RDWR|os.O_CREATE, 0644)
	require.NoError(e.t, err)
	_, err = f.WriteString("OLD BYTES")
	require.NoError(e.t, err)
	return f
}

// writeRemote makes the file through the other client, so this mount has no copy of it.
func (e *wbEnv) writeRemote(name, content string) {
	w, err := e.ext.Create(e.remote(name))
	require.NoError(e.t, err)
	_, err = io.WriteString(w, content)
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

// onHopsFS is what the second client reads in the test's directory.
func (e *wbEnv) onHopsFS() map[string]string {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	out := map[string]string{}
	for _, fi := range infos {
		out[fi.Name()] = e.readRemote(fi.Name())
	}
	return out
}

func newAndLanded(t *testing.T, fn func(t *testing.T, e *wbEnv, onHopsFS bool)) {
	for _, onHopsFS := range []bool{false, true} {
		t.Run(fmt.Sprintf("onHopsFS=%v", onHopsFS), func(t *testing.T) {
			withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) { fn(t, e, onHopsFS) })
		})
	}
}

func TestAFileDeletedWhileOpenStaysDeleted(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *wbEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		// The program goes on with its file, as with a temporary file it deleted after the open.
		_, err := f.WriteString(" AND MORE")
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		_, err = f.Seek(0, io.SeekStart)
		require.NoError(t, err)
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, "OLD BYTES AND MORE", string(b))
		require.NoError(t, f.Close())
		e.landed()
		assert.Empty(t, e.onHopsFS())
		_, err = os.Stat(e.local("f"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
}

func TestAFileMadeAgainWhileTheOldOneIsOpenKeepsItsBytes(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *wbEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		e.writeLocal("f", "new")
		e.landed()
		require.NoError(t, f.Chmod(0600)) // of the deleted file, not of the new one
		require.NoError(t, f.Close())
		e.landed()
		assert.Equal(t, map[string]string{"f": "new"}, e.onHopsFS())
		fi, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0644), fi.Mode().Perm())
		e.savesTenTimes("f")
	})
}

func (e *wbEnv) savesTenTimes(name string) {
	for i := 0; i < 10; i++ {
		require.NoError(e.t, os.WriteFile(e.local(name), []byte(fmt.Sprintf("save %d", i)), 0644), "save %d", i)
	}
	e.landed()
	assert.Equal(e.t, map[string]string{name: "save 9"}, e.onHopsFS())
}

func TestAnAtomicSaveOverAnOpenFileKeepsItsBytes(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *wbEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		e.writeLocal("f.tmp", "new")
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
		require.NoError(t, f.Close())
		e.landed()
		assert.Equal(t, map[string]string{"f": "new"}, e.onHopsFS())
		e.savesTenTimes("f")
	})
}

func TestAnAtomicSaveOverAFileOpenForReading(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeLocal("f", "old")
		e.landed()
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		e.writeLocal("f.tmp", "new")
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, "old", string(b), "the reader keeps the file it opened")
		require.NoError(t, f.Close())
		assert.Equal(t, "new", e.readRemote("f"))
		e.savesTenTimes("f")
	})
}

func (e *wbEnv) fileID(name string) uint64 {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	return fi.(*hdfs.FileInfo).FileId()
}

// A keeps the deleted file open while B still writes the new one: A's close leaves B's file alone.
// HopsFS would complete B's file by its path, and B's close would have to make it once more.
func TestACloseOfADeletedFileLeavesTheNewOneOpen(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		a := e.openChanged("f", false)
		defer a.Close()
		require.NoError(t, os.Remove(e.local("f")))
		b := e.openChanged("f", false)
		defer b.Close()
		var made uint64
		if e.fs.WB == nil { // with write-behind HopsFS has the file at its first upload
			made = e.fileID("f")
		}
		require.NoError(t, a.Close())
		require.NoError(t, b.Close())
		e.landed()
		assert.Equal(t, map[string]string{"f": "OLD BYTES"}, e.onHopsFS())
		if e.fs.WB == nil {
			assert.Equal(t, made, e.fileID("f"), "the file B made, not made once more")
		}
	})
}

// HopsFS refuses the delete, or the rename over it: the file is as before, and its close uploads it.
func TestARefusedChangeOfAnOpenFileLosesNothing(t *testing.T) {
	for _, onHopsFS := range []bool{false, true} {
		for _, rename := range []bool{false, true} {
			t.Run(fmt.Sprintf("onHopsFS=%v rename=%v", onHopsFS, rename), func(t *testing.T) {
				withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
					// With write-behind HopsFS is not asked about a file it does not have.
					if onHopsFS || e.fs.WB == nil {
						refusedChange(t, e, onHopsFS, rename)
					}
				})
			})
		}
	}
}

func refusedChange(t *testing.T, e *wbEnv, onHopsFS, rename bool) {
	require.NoError(t, os.Mkdir(e.local("ro"), 0755))
	f := e.openChanged("ro/f", onHopsFS)
	defer f.Close()
	e.writeLocal("other", "new")
	e.landed()
	require.NoError(t, e.ext.Chmod(e.remote("ro"), 0555))
	defer e.ext.Chmod(e.remote("ro"), 0755)
	if rename {
		require.Error(t, os.Rename(e.local("other"), e.local("ro/f")))
	} else {
		require.Error(t, os.Remove(e.local("ro/f")))
	}
	if onHopsFS { // its close makes the file again, which the folder has to allow
		require.NoError(t, e.ext.Chmod(e.remote("ro"), 0755))
	}
	require.NoError(t, f.Close())
	e.landed()
	assert.Equal(t, "OLD BYTES", e.readRemote("ro/f"))
}

func TestADeleteDuringTheUploadWaitsForItAndWins(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		reached, release := e.hold("before-publish", "f")
		e.writeLocal("f", "old")
		release = sync.OnceFunc(release)
		defer release() // a held upload blocks the unmount of a failed test
		waitFor(t, reached)
		removed := make(chan error, 1)
		go func() { removed <- os.Remove(e.local("f")) }()
		select {
		case err := <-removed:
			t.Fatalf("the delete ended during the upload: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		release()
		require.NoError(t, <-removed)
		assert.Empty(t, e.drain())
		assert.Empty(t, e.onHopsFS())
	})
}

func TestADeleteOfAQueuedChangeUploadsNothing(t *testing.T) {
	workers := WriteBehindWorkers
	WriteBehindWorkers = 1
	t.Cleanup(func() { WriteBehindWorkers = workers })
	withWriteBehind(t, func(e *wbEnv) {
		e.writeLocal("f", "old")
		e.landed()
		reached, release := e.hold("before-publish", "busy")
		e.writeLocal("busy", "b")
		release = sync.OnceFunc(release)
		defer release() // a held upload blocks the unmount of a failed test
		waitFor(t, reached)
		e.writeLocal("f", "changed") // queued behind busy
		require.NoError(t, os.Remove(e.local("f")))
		_, err := e.ext.Stat(e.remote("f"))
		assert.True(t, errors.Is(err, os.ErrNotExist), "gone from HopsFS at once: %v", err)
		release()
		assert.Empty(t, e.drain())
		assert.Equal(t, map[string]string{"busy": "b"}, e.onHopsFS())
	})
}

// Another client deleted the file, so its upload ended as a conflict: rm clears that.
func TestADeleteClearsTheConflictOfAFileAnotherClientDeleted(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.writeLocal("f", "old")
		e.landed()
		reached, release := e.hold("before-publish", "f")
		release = sync.OnceFunc(release)
		defer release()
		e.writeLocal("f", "changed")
		waitFor(t, reached)
		require.NoError(t, e.ext.Remove(e.remote("f")))
		release()
		require.Len(t, e.drain(), 1)
		os.Remove(e.local("f")) // HopsFS has no f, so it may answer ENOENT
		assert.Empty(t, e.drain())
		e.writeLocal("f", "again")
		e.landed()
		assert.Equal(t, "again", e.readRemote("f"))
	})
}

// The stop has the file in its snapshot and waits for another one when the delete comes.
func TestAStopUploadsNothingOfAFileDeletedMeanwhile(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		first, second := e.openChanged("a", false), e.openChanged("b", false)
		defer first.Close()
		defer second.Close()
		nodes := map[string]*FileINode{}
		for _, name := range []string{"a", "b"} {
			node, err := e.fs.fileNode(e.remote(name))
			require.NoError(t, err)
			nodes[name] = node
			node.lockData()
		}
		stopped := make(chan []Unresolved, 1)
		go func() {
			out, _ := e.fs.WB.Stop(20 * time.Second)
			stopped <- out
		}()
		require.Eventually(t, e.fs.WB.isFenced, 5*time.Second, time.Millisecond)
		time.Sleep(50 * time.Millisecond) // the stop has its snapshot and waits for one of the two
		for _, name := range []string{"a", "b"} {
			node := nodes[name]
			node.unlink(e.remote(name), true)
		}
		for _, node := range nodes {
			node.unlockData()
		}
		assert.Empty(t, <-stopped)
		assert.Empty(t, e.onHopsFS())
	})
}

// A failed stat takes an open file's node out of its folder, and a lookup makes a second one. The
// first one's upload still counts: a delete waits for it.
func TestADeleteWaitsForTheUploadOfAnotherNodeOfThePath(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		f := e.openChanged("f", true)
		defer f.Close()
		dir := dirNode(e)
		first, err := e.fs.fileNode(e.remote("f"))
		require.NoError(t, err)
		require.True(t, dir.removeChildIfSame("f", first))
		second, err := dir.Lookup(context.Background(), "f")
		require.NoError(t, err)
		require.NotSame(t, first, second)
		reached, release := e.hold("before-publish", "f")
		release = sync.OnceFunc(release)
		defer release()
		require.NoError(t, f.Close())
		waitFor(t, reached)
		removed := make(chan struct{})
		go func() {
			os.Remove(e.local("f"))
			close(removed)
		}()
		select {
		case <-removed:
			t.Error("the delete ended during the upload")
		case <-time.After(300 * time.Millisecond):
		}
		release()
		<-removed
		assert.Empty(t, e.drain())
		assert.Empty(t, e.onHopsFS())
	})
}

// A file with no staging copy, since it is large or the node's disk is full, is read from HopsFS
// until its first write. Before the first use its name may go to another file. With the page cache
// on, as in a pod, the kernel sends a write only at the close. The program goes on with the file it
// opened, as on a local disk.
func withoutStagingCopies(t *testing.T, pageCache bool, fn func(t *testing.T, e *wbEnv)) {
	limit, enabled := StagingCacheMaxFileSize, EnablePageCache
	StagingCacheMaxFileSize, EnablePageCache = 1, pageCache
	t.Cleanup(func() { StagingCacheMaxFileSize, EnablePageCache = limit, enabled })
	withAndWithoutWriteBehind(t, fn)
}

// withStagingCopies runs fn with the default limits: a file up to 1 MB gets a local copy at its open.
func withStagingCopies(t *testing.T, pageCache bool, fn func(t *testing.T, e *wbEnv)) {
	enabled := EnablePageCache
	EnablePageCache = pageCache
	t.Cleanup(func() { EnablePageCache = enabled })
	withAndWithoutWriteBehind(t, fn)
}

const inBlocks = 100 * 1024 // more than HopsFS stores in its database

// Another client saves over the file while the program has it open. The program's change has no
// file to go to: it gets an error, and the other client's file stays as it is.
func TestAFirstWriteAfterAnotherClientsSave(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, size := range []int{4096, inBlocks} {
			t.Run(fmt.Sprintf("pageCache=%v size=%d", pageCache, size), func(t *testing.T) {
				withoutStagingCopies(t, pageCache, func(t *testing.T, e *wbEnv) {
					saved := strings.Repeat("s", size+1)
					e.writeRemote("f", strings.Repeat("o", size))
					f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
					require.NoError(t, err)
					defer f.Close()
					e.writeRemote("g", saved)
					require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
					_, err = f.WriteAt([]byte(strings.Repeat("n", 4096)), 0)
					if err == nil && pageCache { // the kernel sends it now
						err = f.Sync()
					}
					assert.Error(t, err)
					f.Close()
					assert.True(t, saved == e.readRemote("f"), "the other client's file")
				})
			})
		}
	}
}

// Another client changes the file after the kernel asked for its size. A program that opens it then
// and reads as many bytes as fstat gives, as Node's readFileSync does, gets the whole file.
func TestAnOpenTellsTheNewSize(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, size := range []int{4096, inBlocks} {
			for _, change := range []string{"longer", "shorter", "appended"} {
				if change == "appended" && pageCache {
					continue // the writeback cache, which comes with the page cache, keeps the kernel's own size
				}
				told := func(t *testing.T, e *wbEnv) { openTellsTheSize(t, e, change, size) }
				t.Run(fmt.Sprintf("%s pageCache=%v size=%d", change, pageCache, size), func(t *testing.T) {
					withoutStagingCopies(t, pageCache, told)
				})
				t.Run(fmt.Sprintf("%s staging copies pageCache=%v size=%d", change, pageCache, size), func(t *testing.T) {
					withStagingCopies(t, pageCache, told)
				})
			}
		}
	}
}

func openTellsTheSize(t *testing.T, e *wbEnv, change string, size int) {
	old := strings.Repeat("o", size)
	e.writeRemote("f", old)
	fi, err := os.Stat(e.local("f"))
	require.NoError(t, err)
	require.EqualValues(t, size, fi.Size())
	want := strings.Repeat("s", 2*size)
	switch change {
	case "appended":
		want = old + want
		w, err := e.ext.Append(e.remote("f"))
		require.NoError(t, err)
		_, err = io.WriteString(w, want[size:])
		require.NoError(t, err)
		require.NoError(t, w.Close())
	case "shorter":
		want = want[:size/2]
		fallthrough
	default:
		e.writeRemote("g", want)
		require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
	}
	f, err := os.Open(e.local("f"))
	require.NoError(t, err)
	defer f.Close()
	fi, err = f.Stat()
	require.NoError(t, err)
	assert.EqualValues(t, len(want), fi.Size(), "fstat after the open")
	b := make([]byte, fi.Size())
	n, err := io.ReadFull(f, b)
	assert.NoError(t, err)
	assert.True(t, want == string(b[:n]), "the program reads %d of %d bytes, first %.8q", n, len(want), b[:n])
	rest, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Empty(t, rest, "bytes behind the size")
}

// A program holds a file that has a local copy. Another client saves the file with the same size, and a
// listing gives the node that version while the copy is still of the old one. After the program closed
// it, the next open gets the new file, and an append goes behind it.
func TestALocalCopyIsKeptAsTheVersionItIsOf(t *testing.T) {
	for _, list := range [][]string{nil, {"ls"}, {"ls", "-l"}} {
		for _, read := range []bool{true, false} {
			t.Run(fmt.Sprintf("list=%v read=%v", list, read), func(t *testing.T) {
				withStagingCopies(t, false, func(t *testing.T, e *wbEnv) {
					want := strings.Repeat("s", 4096)
					e.writeRemote("f", strings.Repeat("o", len(want)))
					f, err := os.Open(e.local("f"))
					require.NoError(t, err)
					defer f.Close()
					e.writeRemote("g", want)
					require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
					if list != nil {
						require.NoError(t, exec.Command(list[0], append(list[1:], e.local(""))...).Run())
					}
					require.NoError(t, f.Close())
					node, err := e.fs.fileNode(e.remote("f"))
					require.NoError(t, err)
					require.Eventually(t, func() bool { // the kernel releases the handle after the close returned
						return !node.inUse()
					}, 5*time.Second, time.Millisecond)
					if read {
						b, err := os.ReadFile(e.local("f"))
						require.NoError(t, err)
						assert.True(t, want == string(b), "a read gives %d bytes, first %.8q", len(b), b)
					}
					a, err := os.OpenFile(e.local("f"), os.O_APPEND|os.O_WRONLY, 0)
					require.NoError(t, err)
					defer a.Close()
					_, err = a.WriteString("row")
					require.NoError(t, err)
					require.NoError(t, a.Close())
					e.landed()
					got := e.readRemote("f")
					assert.True(t, want+"row" == got, "after an append HopsFS has %d bytes, first %.8q", len(got), got)
				})
			})
		}
	}
}

func TestAFirstUseAfterTheNameIsAnotherFiles(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, change := range []string{"deleted", "replaced", "renamed away", "folder renamed"} {
			for _, write := range []bool{false, true} {
				for _, size := range []int{4096, inBlocks} {
					t.Run(fmt.Sprintf("%s pageCache=%v write=%v size=%d", change, pageCache, write, size), func(t *testing.T) {
						withoutStagingCopies(t, pageCache, func(t *testing.T, e *wbEnv) { firstUse(t, e, change, write, size) })
					})
				}
			}
		}
	}
}

// The datanodes drop the blocks of a deleted file some time after the delete.
func TestAFirstUseHalfAMinuteAfterTheDelete(t *testing.T) {
	withoutStagingCopies(t, true, func(t *testing.T, e *wbEnv) {
		e.writeRemote("f", strings.Repeat("o", inBlocks))
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		e.writeLocal("f", strings.Repeat("s", inBlocks))
		time.Sleep(30 * time.Second)
		start := time.Now()
		b, err := io.ReadAll(f)
		assert.Less(t, time.Since(start), deletedReadWait+5*time.Second)
		t.Logf("read %d bytes, first %.4q, error %v", len(b), b, err)
		assert.Zero(t, strings.Count(string(b), "s"), "bytes of the new file")
		assert.True(t, err != nil || len(b) == inBlocks, "a short read has an error")
	})
}

func firstUse(t *testing.T, e *wbEnv, change string, write bool, size int) {
	want, saved := strings.Repeat("o", size), strings.Repeat("s", size+1)
	require.NoError(t, os.Mkdir(e.local("d"), 0755))
	e.writeRemote("d/f", want)
	f, err := os.OpenFile(e.local("d/f"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	second, err := os.Open(e.local("d/f")) // reads through the same reader
	require.NoError(t, err)
	defer second.Close()
	update := func() {
		_, err := f.WriteAt([]byte(strings.Repeat("n", 4096)), 0) // a whole page: the kernel reads nothing first
		require.NoError(t, err)
		want = strings.Repeat("n", 4096) + want[4096:]
	}
	if write && EnablePageCache {
		update()
	}
	left := map[string]string{"d/f": saved}
	switch change {
	case "deleted":
		require.NoError(t, os.Remove(e.local("d/f")))
		delete(left, "d/f")
	case "replaced":
		e.writeLocal("d/f.tmp", saved)
		e.landed()
		require.NoError(t, os.Rename(e.local("d/f.tmp"), e.local("d/f")))
	case "renamed away":
		require.NoError(t, os.Rename(e.local("d/f"), e.local("d/f.bak")))
		e.writeLocal("d/f", saved)
	case "folder renamed":
		require.NoError(t, os.Rename(e.local("d"), e.local("away")))
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		e.writeLocal("d/f", saved)
	}
	e.landed()
	if write && !EnablePageCache {
		update()
	}
	require.NoError(t, f.Sync())
	for _, h := range []*os.File{f, second} {
		b, err := io.ReadAll(h)
		require.NoError(t, err)
		assert.True(t, want == string(b), "the program reads %d bytes of its %d, first %.8q", len(b), size, b)
	}
	require.NoError(t, second.Close())
	require.NoError(t, f.Close())
	e.landed()
	switch change {
	case "renamed away":
		left["d/f.bak"] = want
	case "folder renamed":
		left["away/f"] = want
	}
	for name, content := range left {
		assert.True(t, content == e.readRemote(name), "HopsFS holds the right bytes in %s", name)
	}
	if change == "deleted" {
		_, err := e.ext.Stat(e.remote("d/f"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	}
}

// Each version is one letter and has its own length. Every open reads one whole version.
func TestOpensDuringSaves(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, size := range []int{4096, inBlocks} {
			saves := func(t *testing.T, e *wbEnv) { opensDuringSaves(t, e, size) }
			t.Run(fmt.Sprintf("pageCache=%v size=%d", pageCache, size), func(t *testing.T) {
				withoutStagingCopies(t, pageCache, saves)
			})
			t.Run(fmt.Sprintf("staging copies pageCache=%v size=%d", pageCache, size), func(t *testing.T) {
				withStagingCopies(t, pageCache, saves)
			})
		}
	}
}

func opensDuringSaves(t *testing.T, e *wbEnv, smallest int) {
	size := func(v int) int { return smallest + v%7*1000 }
	save := func(v int) {
		e.writeLocal("f.tmp", strings.Repeat(string(rune('a'+v%7)), size(v)))
		e.landed()
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
	}
	save(0)
	done := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 3; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for opens := 0; ; opens++ {
				select {
				case <-done:
					assert.Greater(t, opens, 10)
					return
				default:
				}
				b, err := os.ReadFile(e.local("f"))
				if EnablePageCache && errors.Is(err, syscall.ESTALE) {
					continue // two saves within one open: see takeOpened
				}
				if !assert.NoError(t, err) || !assert.NotEmpty(t, b) {
					return
				}
				if v := int(b[0] - 'a'); !assert.Equal(t, size(v), len(b), "version %d", v) ||
					!assert.Equal(t, len(b), strings.Count(string(b), string(b[:1])), "one version") {
					return
				}
			}
		}()
	}
	for v := 1; v <= 20; v++ {
		save(v)
	}
	close(done)
	readers.Wait()
}

// The mount's own upload gives a file a new id: the next open is no other file.
func TestAnOpenAfterTheMountsOwnUploadKeepsTheNode(t *testing.T) {
	withoutStagingCopies(t, false, func(t *testing.T, e *wbEnv) {
		e.writeLocal("f", strings.Repeat("a", inBlocks))
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("b"), 0)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		e.landed()
		before, err := os.Stat(e.local("f"))
		require.NoError(t, err)
		b, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		assert.True(t, "b"+strings.Repeat("a", inBlocks-1) == string(b))
		after, err := os.Stat(e.local("f"))
		require.NoError(t, err)
		assert.True(t, os.SameFile(before, after), "the open changed the file's inode")
		if e.fs.WB != nil {
			assert.Equal(t, before.ModTime(), after.ModTime())
		}
	})
}
