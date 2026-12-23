// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// A program holds a file open that has no local copy, and the file's name is deleted or given to another
// file, here or by another client. The cases need the change at one point inside the mount, so they call its
// nodes, with write-behind and a real HopsFS (see open_id_linux_test.go). The rules, and most cases, are
// those of the pods' mount (HABLE-465).

import (
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func withHeld(t *testing.T, fn func(e *nodeEnv, size int)) {
	setForTest(t, &WriteBehindEnabled, true)
	setForTest(t, &EnablePageCache, true)
	withNodes(t, false, fn)
}

// withReader runs a case also for a file of which the mount has a local copy, as it does for a small one.
// The other cases need a file that has none: with a copy the mount asks HopsFS for no status while the file
// is open, so the file never leaves its folder.
func withReader(t *testing.T, fn func(e *nodeEnv, size int)) {
	t.Run("no copy", func(t *testing.T) { withHeld(t, fn) })
	t.Run("copy", func(t *testing.T) {
		setForTest(t, &WriteBehindEnabled, true)
		setForTest(t, &EnablePageCache, true)
		withNodes(t, true, fn)
	})
}

func (e *nodeEnv) stat(file *FileINode) (uint64, error) {
	file.InvalidateMetadataCache()
	var a fuse.Attr
	err := file.Attr(ctx, &a)
	return a.Size, err
}

// drained returns once every upload has landed.
func (e *nodeEnv) drained() {
	e.t.Helper()
	unresolved, timedOut := e.root.FileSystem.WB.Drain("", 30*time.Second)
	assert.False(e.t, timedOut)
	assert.Empty(e.t, unresolved)
}

// left checks the folder on HopsFS once every upload has ended: no file has come back, also not as a conflict.
func (e *nodeEnv) left(change string) {
	e.t.Helper()
	e.drained()
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	names := []string{}
	for _, fi := range infos {
		names = append(names, fi.Name())
	}
	if change == "deleted" {
		assert.Empty(e.t, names)
		return
	}
	assert.Equal(e.t, []string{"f"}, names)
	same(e.t, "content of g", e.onHopsFS("f"), "f on HopsFS")
}

// writtenThenGone ends a case: the program has written to the file, which is deleted or replaced here
// before the close. The close brings nothing back.
func (e *nodeEnv) writtenThenGone(h *FileHandle, change string) {
	if change == "deleted" {
		require.NoError(e.t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
	} else {
		e.put("g", "content of g")
		e.rename("g", "f")
	}
	e.close(h)
	e.left(change)
}

// One status of a file fails while a program has it open. That tells nothing about its name.
func TestAFailedStatKeepsTheFilesNode(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withHeld(t, func(e *nodeEnv, size int) {
				e.put("f", strings.Repeat("o", size))
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadWrite)
				require.NoError(t, err)
				refuse := func() error { return syscall.EPERM }
				e.acc.beforeStat.Store(&refuse)
				_, err = e.stat(file)
				require.Equal(t, syscall.EPERM, err)
				require.NoError(t, e.write(h, "new"))
				e.writtenThenGone(h, change)
			})
		})
	}
}

// A status is on its way to HopsFS when the program's first write starts. Another client saves over the
// file while the write copies it, so the status is of the new file.
func TestAStatDuringTheFirstWriteKeepsTheFilesNode(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withHeld(t, func(e *nodeEnv, size int) {
				if size > 4096 {
					e.t.Skip("the save deletes the old blocks, and the datanodes may drop them before the copy has read them")
				}
				e.put("f", strings.Repeat("o", size))
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadWrite)
				require.NoError(t, err)
				asked, copying, answered := make(chan struct{}), make(chan struct{}), make(chan struct{})
				late := func() error { close(asked); <-copying; return nil }
				e.acc.beforeStat.Store(&late)
				var told uint64
				go func() { told, _ = e.stat(file); close(answered) }()
				<-asked
				save := func() {
					e.put("f", strings.Repeat("s", size+1000))
					close(copying)
					select {
					case <-answered:
					case <-time.After(time.Second): // it waits for this write
					}
				}
				e.acc.afterOpen.Store(&save)
				require.NoError(t, e.write(h, "new"))
				<-answered
				assert.EqualValues(t, size, told, "the size of the program's file")
				e.writtenThenGone(h, change)
			})
		})
	}
}

// A reader's file is replaced by another client, and the kernel cannot forget the name yet. After the
// reader's close the mount still gets an open of the old node for writing, and has the kernel look again.
func TestAnOpenOfANodeThatLeftItsFolder(t *testing.T) {
	withHeld(t, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		e.put("f", strings.Repeat("s", size+1))
		_, err = e.stat(file)
		require.NoError(t, err)
		e.close(h)
		now, err := e.stat(file)
		require.NoError(t, err)
		require.EqualValues(t, size+1, now)
		_, err = e.open(file, fuse.OpenReadWrite)
		require.Equal(t, syscall.ESTALE, err)
		again := e.lookup("f")
		require.False(t, again == file)
		h, err = e.open(again, fuse.OpenReadWrite)
		require.NoError(t, err)
		require.NoError(t, e.write(h, "new"))
		e.writtenThenGone(h, "deleted")
	})
}

// A program holds a file that another client changes. The first lookup of the name gives what HopsFS has,
// also after a listing, whose attributes live longer than a status.
func TestALookupOfAHeldFilesName(t *testing.T) {
	for _, change := range []string{"deleted", "saved over", "saved over and listed"} {
		t.Run(change, func(t *testing.T) {
			withHeld(t, func(e *nodeEnv, size int) {
				e.put("f", strings.Repeat("o", size))
				if change == "saved over and listed" {
					_, err := e.root.ReadDirAll(ctx)
					require.NoError(t, err)
				}
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadOnly)
				require.NoError(t, err)
				if change == "deleted" {
					require.NoError(t, e.ext.Remove(path.Join(e.dir, "f")))
				} else {
					e.put("f", strings.Repeat("s", size+1))
				}
				if change == "saved over and listed" {
					_, err := e.root.ReadDirAll(ctx)
					require.NoError(t, err)
				} else {
					file.InvalidateMetadataCache()
				}
				node, err := e.root.Lookup(ctx, "f")
				if change == "deleted" {
					assert.Equal(t, syscall.ENOENT, err)
				} else {
					require.NoError(t, err)
					var a fuse.Attr
					require.NoError(t, node.Attr(ctx, &a))
					assert.EqualValues(t, size+1, a.Size)
				}
				same(t, strings.Repeat("o", size), e.read(h, size+1), "the program reads")
				e.close(h)
			})
		})
	}
}

// A lookup holds the folder. So it does not wait for a held file that is busy, such as with the copy for
// its first write, which takes long for a large file.
func TestALookupDoesNotWaitForABusyFile(t *testing.T) {
	withReader(t, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(t, err)
		looked := make(chan error, 1)
		copying := func() {
			file.InvalidateMetadataCache()
			go func() { _, err := e.root.Lookup(ctx, "f"); looked <- err }()
			select {
			case err := <-looked:
				assert.NoError(t, err)
			case <-time.After(20 * time.Second):
				assert.Fail(t, "the lookup waits for the copy")
			}
		}
		e.acc.afterOpen.Store(&copying)
		require.NoError(t, e.write(h, "new"))
		e.close(h)
	})
}

// A save by rename through this mount: the kernel asks for the open file's size when HopsFS has the new
// file under the name, and the mount has not marked the old one as replaced yet.
func TestAStatDuringARenameKeepsTheOpenFilesSize(t *testing.T) {
	withReader(t, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		e.put("g", strings.Repeat("s", size+1000))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		stat := func() uint64 {
			size, err := e.stat(file)
			require.NoError(t, err)
			return size
		}
		var during uint64
		hook := func() { during = stat() }
		e.acc.afterRename.Store(&hook)
		e.rename("g", "f")
		assert.EqualValues(t, size, during, "during the rename")
		assert.EqualValues(t, size, stat(), "after it")
		e.close(h)
		assert.EqualValues(t, size+1000, e.lookup("f").attrs().Size, "the name is the new file's")
	})
}

// HopsFS answers a listing. Then another client saves over a file in it, and a program here opens the
// new one. The mount uses the listing's old answer after that, and the file is deleted or replaced
// here before the program's close: the close brings nothing back.
func TestAListingOlderThanTheOpenKeepsTheFilesNode(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withReader(t, func(e *nodeEnv, size int) {
				saved := strings.Repeat("s", size+1)
				e.put("f", strings.Repeat("o", size))
				if change == "replaced" {
					e.put("g", "content of g")
				}
				file := e.lookup("f")
				var h *FileHandle
				hook := func() {
					e.put("f", saved)
					_, err := e.stat(file)
					require.NoError(t, err)
					h, err = e.open(file, fuse.OpenReadWrite)
					require.NoError(t, err)
				}
				e.acc.afterList.Store(&hook)
				_, err := e.root.ReadDirAll(ctx)
				require.NoError(t, err)
				require.NoError(t, e.write(h, "new"))
				if change == "deleted" {
					require.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
				} else {
					e.rename("g", "f")
				}
				same(t, "new"+saved[3:], e.read(h, size+2), "the program reads")
				e.close(h)
				e.left(change)
			})
		})
	}
}

// openInMovedFolder has a program open d/f, and moves d to away here while a stat of the file is on its
// way to HopsFS: the file leaves its folder.
func (e *nodeEnv) openInMovedFolder(size int) (*DirINode, *FileINode, *FileHandle) {
	require.NoError(e.t, e.ext.Mkdir(path.Join(e.dir, "d"), 0755))
	e.put("d/f", strings.Repeat("o", size))
	node, err := e.root.Lookup(ctx, "d")
	require.NoError(e.t, err)
	dir := node.(*DirINode)
	node, err = dir.Lookup(ctx, "f")
	require.NoError(e.t, err)
	file := node.(*FileINode)
	require.True(e.t, file.Register()) // as the kernel does: a node that it does not hold is dropped
	h, err := e.open(file, fuse.OpenReadWrite)
	require.NoError(e.t, err)
	move := func() error {
		return e.root.Rename(ctx, &fuse.RenameRequest{OldName: "d", NewName: "away"}, e.root)
	}
	e.acc.beforeStat.Store(&move)
	held, err := e.stat(file)
	require.NoError(e.t, err)
	assert.EqualValues(e.t, size, held)
	return dir, file, h
}

// inAway is what HopsFS has in the moved folder once every upload has ended.
func (e *nodeEnv) inAway() map[string]string {
	e.drained()
	infos, err := e.ext.ReadDir(path.Join(e.dir, "away"))
	require.NoError(e.t, err)
	out := map[string]string{}
	for _, fi := range infos {
		out[fi.Name()] = e.onHopsFS("away/" + fi.Name())
	}
	return out
}

// The folder of an open file gets another name here while a status of the file is on its way, so HopsFS
// finds nothing under the old path. The program's file is there all the same, and takes its write.
func TestAStatDuringARenameOfTheFolder(t *testing.T) {
	withHeld(t, func(e *nodeEnv, size int) {
		dir, _, h := e.openInMovedFolder(size)
		require.NoError(t, e.write(h, "new"))
		require.NoError(t, dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
		e.close(h)
		assert.Empty(t, e.inAway())
	})
}

// The same file is deleted, renamed or saved over here while its first write asks HopsFS for it, before the
// answer or after it. The change waits for the write, as with write-behind it takes the file's lock. The
// close brings no deleted file back, and writes over no other one.
func TestAChangeDuringTheFirstWriteInAMovedFolder(t *testing.T) {
	for _, at := range []string{"open", "copy"} {
		for _, change := range []string{"deleted", "renamed", "replaced"} {
			t.Run(change+" at the "+at, func(t *testing.T) {
				withHeld(t, func(e *nodeEnv, size int) {
					dir, _, h := e.openInMovedFolder(size)
					if change == "replaced" {
						e.put("away/g", "content of g")
						_, err := dir.Lookup(ctx, "g")
						require.NoError(t, err)
					}
					changed := make(chan error, 1)
					hook := func() {
						done := make(chan struct{})
						go func() {
							defer close(done)
							switch change {
							case "deleted":
								changed <- dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"})
							case "renamed":
								changed <- dir.Rename(ctx, &fuse.RenameRequest{OldName: "f", NewName: "h"}, dir)
							case "replaced":
								changed <- dir.Rename(ctx, &fuse.RenameRequest{OldName: "g", NewName: "f"}, dir)
							}
						}()
						select {
						case <-done:
						case <-time.After(time.Second): // it waits for the write
						}
					}
					if at == "open" {
						e.beforeNextOpen(hook)
					} else {
						e.acc.afterOpen.Store(&hook)
					}
					require.NoError(t, e.write(h, "new"))
					require.NoError(t, <-changed)
					e.close(h)
					want := map[string]map[string]string{
						"deleted": {}, "renamed": {"h": "new" + strings.Repeat("o", size-3)}, "replaced": {"f": "content of g"},
					}[change]
					assert.True(t, assert.ObjectsAreEqual(want, e.inAway()), "HopsFS has other files or bytes")
				})
			})
		}
	}
}

// A delete or a rename of the same file's name is on its way to HopsFS when the first write starts. It
// has not found the file, so the write is refused, and the close changes nothing on HopsFS.
func TestAFirstWriteDuringAChangeInAMovedFolder(t *testing.T) {
	for _, change := range []string{"deleted", "renamed", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withHeld(t, func(e *nodeEnv, size int) {
				dir, _, h := e.openInMovedFolder(size)
				e.put("away/g", "content of g")
				write := func() { assert.Equal(t, syscall.ESTALE, e.write(h, "new")) }
				e.acc.beforeChange.Store(&write)
				var err error
				switch change {
				case "deleted":
					err = dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"})
				case "renamed":
					err = dir.Rename(ctx, &fuse.RenameRequest{OldName: "f", NewName: "h"}, dir)
				case "replaced":
					err = dir.Rename(ctx, &fuse.RenameRequest{OldName: "g", NewName: "f"}, dir)
				}
				require.NoError(t, err)
				assert.Error(t, e.write(h, "new"), "a write after the change")
				e.close(h)
				e.drained()
				if change == "replaced" {
					same(t, "content of g", e.onHopsFS("away/f"), "f on HopsFS")
					return
				}
				_, err = e.ext.Stat(path.Join(e.dir, "away/f"))
				assert.ErrorIs(t, err, os.ErrNotExist, "f on HopsFS")
				if change == "renamed" {
					same(t, strings.Repeat("o", size), e.onHopsFS("away/h"), "h on HopsFS")
				}
			})
		})
	}
}

// A lookup of the same file's name is on its way when the first write starts, and fails after it. The
// file keeps its name, so its delete is final.
func TestALookupThatFailsDuringTheFirstWrite(t *testing.T) {
	withHeld(t, func(e *nodeEnv, size int) {
		dir, _, h := e.openInMovedFolder(size)
		late := func() error {
			require.NoError(e.t, e.write(h, "new"))
			return syscall.ENOENT
		}
		e.acc.beforeStat.Store(&late)
		_, err := dir.Lookup(ctx, "f")
		require.Equal(e.t, syscall.ENOENT, err)
		require.NoError(e.t, dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
		e.close(h)
		assert.Empty(t, e.inAway())
	})
}

// The kernel sends a CREATE for a name that its lookup did not find. The open file that had the name
// got it back in between, so the kernel has to look again, and the file is not touched.
func TestACreateOfANameThatAnOpenFileGotBack(t *testing.T) {
	withHeld(t, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		require.True(t, file.Register())
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(t, err)
		inode := file.attrs().Inode
		require.NoError(t, e.ext.Rename(path.Join(e.dir, "f"), path.Join(e.dir, "away")))
		_, err = e.stat(file)
		require.NoError(t, err)
		_, err = e.root.Lookup(ctx, "f")
		require.Equal(t, syscall.ENOENT, err)
		require.NoError(t, e.ext.Rename(path.Join(e.dir, "away"), path.Join(e.dir, "f")))
		require.NoError(t, e.write(h, "new"))
		_, _, err = e.root.Create(ctx, &fuse.CreateRequest{Name: "f", Mode: 0644, Flags: fuse.OpenReadWrite | fuse.OpenCreate}, &fuse.CreateResponse{})
		require.Equal(t, syscall.ESTALE, err)
		assert.True(t, e.lookup("f") == file, "the name is not the open file's")
		assert.Equal(t, inode, file.attrs().Inode)
		e.close(h)
		e.drained()
		same(t, "new"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// Another client saves over the same file before its first write. The write is refused, and the name
// is the new file's.
func TestARefusedFirstWriteLeavesTheNameToTheNewFile(t *testing.T) {
	withHeld(t, func(e *nodeEnv, size int) {
		dir, file, h := e.openInMovedFolder(size)
		e.put("away/f", "content of the other client")
		require.Equal(e.t, syscall.ESTALE, e.write(h, "new"))
		again, err := dir.Lookup(ctx, "f")
		require.NoError(e.t, err)
		assert.False(e.t, again == fs.Node(file), "the lookup gives the old file")
		e.close(h)
		assert.Equal(t, map[string]string{"f": "content of the other client"}, e.inAway())
	})
}

// Another client saves over a file that a program reads, and the program asks for its size at each
// read. The mount asks HopsFS once for as long as attributes live, and has the kernel forget the name once.
func TestAHeldFileAsksHopsFSNoMoreThanAnother(t *testing.T) {
	withHeld(t, func(e *nodeEnv, size int) {
		var forgotten atomic.Int32
		e.root.FileSystem.invalidateEntry = func(fs.Node, string) error { forgotten.Add(1); return nil }
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		e.put("f", strings.Repeat("s", size+1))
		file.InvalidateMetadataCache()
		e.acc.stats.Store(0)
		start := time.Now()
		for i := 0; i < 100; i++ {
			var a fuse.Attr
			require.NoError(t, file.Attr(ctx, &a))
			require.EqualValues(t, size, a.Size)
		}
		assert.LessOrEqual(t, e.acc.stats.Load(), 1+int32(time.Since(start)/CacheAttrsTimeDuration), "calls to HopsFS")
		_, err = e.stat(file)
		require.NoError(t, err)
		time.Sleep(200 * time.Millisecond) // it runs outside the request
		assert.EqualValues(t, 1, forgotten.Load(), "times that the kernel forgets the name")
		e.close(h)
	})
}

// The name of a file that a program reads goes away. The program goes on with its file.
func TestAHeldFileOutlivesItsName(t *testing.T) {
	for _, change := range []string{"saved over by another client and deleted here", "deleted by another client"} {
		t.Run(change, func(t *testing.T) {
			withHeld(t, func(e *nodeEnv, size int) {
				old := strings.Repeat("o", size)
				e.put("f", old)
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadOnly)
				require.NoError(t, err)
				if change == "deleted by another client" {
					require.NoError(t, e.ext.Remove(path.Join(e.dir, "f")))
				} else {
					e.put("f", strings.Repeat("s", size+1))
					_, err = e.stat(file)
					require.NoError(t, err)
					e.lookup("f")
					require.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
				}
				held, err := e.stat(file)
				assert.NoError(t, err, "fstat of the open file")
				assert.EqualValues(t, size, held)
				same(t, old, e.read(h, size+1), "the program reads")
				assert.Error(t, e.write(h, "new"), "a write has no file to go to")
				e.close(h)
				_, err = e.root.Lookup(ctx, "f")
				assert.Equal(t, syscall.ENOENT, err, "the name")
				e.left("deleted")
			})
		})
	}
}

// A program reads a small file, of which the mount has a local copy. Another client saves over it, and a listing
// here finds the new one. An editor that opens the file then gets the new one, and its save lands there.
func TestAWriterBesideAReadersCopyGetsTheNewFile(t *testing.T) {
	setForTest(t, &WriteBehindEnabled, true)
	setForTest(t, &EnablePageCache, true)
	withNodes(t, true, func(e *nodeEnv, size int) {
		old, saved := strings.Repeat("o", size), strings.Repeat("s", size+1)
		e.put("f", old)
		file := e.lookup("f")
		reader, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		e.put("f", saved)
		_, err = e.root.ReadDirAll(ctx)
		require.NoError(t, err)
		_, err = e.open(e.lookup("f"), fuse.OpenReadWrite)
		require.Equal(t, syscall.ESTALE, err, "the kernel looks the name up again")
		again := e.lookup("f")
		require.False(t, again == file, "a node of its own for the new file")
		editor, err := e.open(again, fuse.OpenReadWrite)
		require.NoError(t, err)
		same(t, saved, e.read(editor, size+2), "the editor reads")
		require.NoError(t, e.write(editor, "new"))
		e.close(editor)
		same(t, old, e.read(reader, size+2), "the reader reads")
		e.close(reader)
		e.drained()
		same(t, "new"+saved[3:], e.onHopsFS("f"), "f on HopsFS")
	})
}

// The file that a program holds has left its folder, as another client saved over it. A chmod of it does not go to
// the other client's file. When only the folder moved, the file is the same one, and gets it.
func TestAChmodOfAFileThatLeftItsFolder(t *testing.T) {
	chmod := func(file *FileINode) error {
		return file.Setattr(ctx, &fuse.SetattrRequest{Valid: fuse.SetattrMode, Mode: 0600}, &fuse.SetattrResponse{})
	}
	withHeld(t, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		e.put("f", strings.Repeat("s", size+1))
		_, err = e.stat(file)
		require.NoError(t, err)
		before, err := e.ext.Stat(path.Join(e.dir, "f"))
		require.NoError(t, err)
		assert.Equal(t, syscall.ESTALE, chmod(file))
		after, err := e.ext.Stat(path.Join(e.dir, "f"))
		require.NoError(t, err)
		assert.Equal(t, before.Mode(), after.Mode(), "the other client's file")
		e.close(h)

		_, moved, h := e.openInMovedFolder(size)
		require.NoError(t, chmod(moved))
		after, err = e.ext.Stat(path.Join(e.dir, "away/f"))
		require.NoError(t, err)
		assert.EqualValues(t, 0600, after.Mode().Perm())
		e.close(h)
	})
}
