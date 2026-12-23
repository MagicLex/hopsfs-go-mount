// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests, against a real HopsFS as the write-behind tests, of what SQLite, numpy and joblib
// need from a file: it can be mapped, and its inode stays while the program has it open.

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func withPageCache(t *testing.T, fn func(e *wbEnv)) {
	setForTest(t, &EnablePageCache, true)
	withShortAttrs(t, fn)
}

// inAnotherProcess runs a Python program on the file, as f, its path being path. A map of a file that this
// process itself serves hangs: the page fault stops the thread, and the answer waits for Go's collector.
func (e *wbEnv) inAnotherProcess(name, program string) string {
	e.t.Helper()
	out, err := exec.Command("timeout", "20", "python3", "-c", "import ctypes, mmap, os, sys\npath = sys.argv[1]\nf = open(path, 'r+b', buffering=0)\n"+program, e.local(name)).CombinedOutput()
	require.NoError(e.t, err, "%s", out)
	return string(out)
}

// SQLite compares the inode of its open file with the path's before a write, and refuses the write when
// they differ.
func TestTheInodeStaysWhileAFileGrows(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "page cache"}[pageCache], func(t *testing.T) {
			setForTest(t, &EnablePageCache, pageCache)
			withShortAttrs(t, func(e *wbEnv) {
				e.writeLocal("f", "one")
				first := e.identity("f").ino
				e.settled()
				f, err := os.OpenFile(e.local("f"), os.O_RDWR|os.O_APPEND, 0)
				require.NoError(t, err)
				defer f.Close()
				for range 3 {
					_, err = f.WriteString(" and more")
					require.NoError(t, err)
					assert.Equal(t, first, e.identity("f").ino, "written")
					require.NoError(t, f.Sync())
					assert.Equal(t, first, e.identity("f").ino, "synced")
					e.settled()
					assert.Equal(t, first, e.identity("f").ino, "asked again")
				}
			})
		})
	}
}

func TestAnExistingFileIsMappedAndItsChangesLand(t *testing.T) {
	withPageCache(t, func(e *wbEnv) {
		e.writeLocal("f", string(make([]byte, 4096)))
		e.settled()
		out := e.inAnotherProcess("f", `
m = mmap.mmap(f.fileno(), 4096)
m[:10] = b"by the map"
m.flush()
os.pwrite(f.fileno(), b"by a write", 20)
print(os.pread(f.fileno(), 10, 0) + m[20:30])
`)
		assert.Equal(t, "b'by the mapby a write'\n", out, "each sees what the other wrote")
		require.Empty(t, e.drain())
		assert.Equal(t, "by the map", e.readRemote("f")[:10])
		assert.Equal(t, "by a write", e.readRemote("f")[20:30])
	})
}

// The kernel sends no FLUSH for a map, so the last one comes before these bytes do. Python's mmap keeps the
// file open and does not show it.
func TestWhatAMapWritesAfterTheCloseLands(t *testing.T) {
	for _, end := range []string{"libc.munmap(ctypes.c_void_p(m), 4096)", "os.kill(os.getpid(), 9)"} {
		t.Run(end[:7], func(t *testing.T) {
			withPageCache(t, func(e *wbEnv) {
				e.writeLocal("f", string(make([]byte, 4096)))
				e.settled()
				e.inAnotherProcess("f", `
if os.fork() == 0:
    libc = ctypes.CDLL(None)
    libc.mmap.restype = ctypes.c_void_p
    m = libc.mmap(None, ctypes.c_size_t(4096), mmap.PROT_READ | mmap.PROT_WRITE, mmap.MAP_SHARED, f.fileno(), ctypes.c_long(0))
    f.close()
    ctypes.memmove(m, b"late", 4)
    `+end+`
    os._exit(0)
f.close()
os.wait()
`)
				assert.Eventually(t, func() bool { return len(e.drain()) == 0 && e.readRemote("f")[:4] == "late" }, 5*time.Second, 100*time.Millisecond)
			})
		})
	}
}

// The file is not staged at its open, so the first write takes the longer version of another client.
func TestAnAppendGoesBehindWhatAnotherClientAppended(t *testing.T) {
	setForTest(t, &StagingCacheMaxFileSize, 1)
	withPageCache(t, func(e *wbEnv) {
		e.writeRemote("f", "one")
		f, err := os.OpenFile(e.local("f"), os.O_RDWR|os.O_APPEND, 0)
		require.NoError(t, err)
		defer f.Close()
		e.appendExternal("f", "+theirs")
		_, err = f.WriteString("+ours")
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		assert.Equal(t, "one+theirs+ours", e.readRemote("f"))
	})
}

// afterRename runs atEnd once HopsFS has renamed a file to the name to, and before the mount goes on.
type afterRename struct {
	HdfsAccessor
	to    string
	atEnd func()
}

func (a afterRename) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	err := a.HdfsAccessor.Rename2(oldPath, newPath, options)
	if newPath == a.to {
		a.atEnd()
	}
	return err
}

// A program reads f while "mv new f" replaces it. The kernel asks for the size of the open file when HopsFS
// has the new one under the name. The reader gets its own file, whole, and the next open the new one.
func TestAReaderKeepsItsFileWhileAnotherTakesTheName(t *testing.T) {
	setForTest(t, &StagingCacheMaxFileSize, 1)
	withPageCache(t, func(e *wbEnv) {
		e.writeRemote("f", strings.Repeat("a", 100_000))
		e.writeRemote("new", strings.Repeat("b", 101_000))
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		first := make([]byte, 4096)
		_, err = f.Read(first)
		require.NoError(t, err)
		e.fs.hdfsAccessorsLock.Lock()
		for _, acc := range []HdfsAccessor{newTestConnector(t), newTestConnector(t)} {
			e.fs.HdfsAccessors = append(e.fs.HdfsAccessors, acc)
		}
		for i, real := range e.fs.HdfsAccessors {
			e.fs.HdfsAccessors[i] = afterRename{real, e.remote("f"), func() {
				time.Sleep(2 * CacheAttrsTimeDuration)
				st, err := f.Stat()
				assert.NoError(t, err)
				assert.EqualValues(t, 100_000, st.Size())
			}}
		}
		e.fs.hdfsAccessorsLock.Unlock()
		require.NoError(t, os.Rename(e.local("new"), e.local("f")))
		rest, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, strings.Repeat("a", 100_000), string(first)+string(rest))
		assert.Eventually(t, func() bool {
			b, err := os.ReadFile(e.local("f"))
			return err == nil && string(b) == strings.Repeat("b", 101_000)
		}, 5*CacheAttrsTimeDuration, CacheAttrsTimeDuration/3)
	})
}

// The queue is full, so the close uploads by itself, and says no: another client changed the file. The release
// that follows does not try again, which would make a second conflict file.
func TestARefusedCloseIsNotTriedAgain(t *testing.T) {
	setForTest(t, &WriteBehindMaxFiles, 0)
	withPageCache(t, func(e *wbEnv) {
		e.writeExternal("f", "one")
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("ours"), 0)
		require.NoError(t, err)
		e.writeExternal("f", "theirs")
		assert.ErrorIs(t, f.Close(), syscall.EIO)
		time.Sleep(time.Second) // the release comes after the close has returned
		assert.Equal(t, "theirs", e.readRemote("f"))
		assert.Len(t, e.conflictFiles("f"), 1)
		assert.Len(t, e.drain(), 1, "a drain names the file")
	})
}

// An upload ends as a conflict while a program still has the file mapped. The kernel sends a page once, and drops
// it when the mount says no. So the mount takes the page. The program hears of the conflict from its msync, or
// without one the next program does.
func TestAMapsPagesAreTakenAfterARefusedUpload(t *testing.T) {
	for _, msync := range []bool{true, false} {
		t.Run(fmt.Sprintf("msync=%v", msync), func(t *testing.T) {
			withPageCache(t, func(e *wbEnv) {
				e.writeLocal("f", string(make([]byte, 8192)))
				e.settled()
				e.atPublish("f", 1, func(_, _ string) { e.writeExternal("f", "theirs") })
				told := e.inAnotherProcess("f", `
import time
libc = ctypes.CDLL(None)
libc.mmap.restype = ctypes.c_void_p
m = libc.mmap(None, ctypes.c_size_t(8192), mmap.PROT_READ | mmap.PROT_WRITE, mmap.MAP_SHARED, f.fileno(), ctypes.c_long(0))
os.pwrite(f.fileno(), b"write", 100)
f.close()
while not any(".conflict-" in name for name in os.listdir(os.path.dirname(path))): time.sleep(0.1)
for at, text in ((0, b"page one"), (4096, b"page two")):
    ctypes.memmove(m + at, text, 8)
    if `+map[bool]string{true: "True", false: "False"}[msync]+`: print(libc.msync(ctypes.c_void_p(m + at), ctypes.c_size_t(4096), 4))
libc.munmap(ctypes.c_void_p(m), ctypes.c_size_t(8192))
`)
				var ours string
				require.Eventually(t, func() bool {
					e.drain()
					for _, name := range e.conflictFiles("f") {
						if b := e.readRemote(name); b[4096:4104] == "page two" {
							ours = b
						}
					}
					return ours != ""
				}, 10*time.Second, 100*time.Millisecond, "no conflict file has the last page")
				assert.Equal(t, "page one", ours[:8], "the page that the kernel sent first after the conflict")
				assert.Equal(t, "write", ours[100:105])
				assert.Equal(t, "theirs", e.readRemote("f"))
				assert.Len(t, e.drain(), 1, "a drain names the file")
				_, err := os.ReadFile(e.local("f"))
				if msync {
					assert.Equal(t, "-1\n-1\n", told, "both calls of msync")
				} else {
					assert.ErrorIs(t, err, syscall.EIO)
				}
			})
		})
	}
}

// Another program only reads the file. What a map wrote does not wait for that one's close.
func TestWhatAMapWroteDoesNotWaitForAReader(t *testing.T) {
	withPageCache(t, func(e *wbEnv) {
		e.writeLocal("f", string(make([]byte, 4096)))
		e.settled()
		reader, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer reader.Close()
		e.mapped("f")()
		assert.Eventually(t, func() bool { return len(e.drain()) == 0 && e.readRemote("f")[:3] == "NEW" }, 5*time.Second, 100*time.Millisecond)
	})
}

// The queue is full, so the release uploads what the map wrote by itself, and HopsFS has another version. No
// program hears a release, so the next one to open the file is told.
func TestARefusedUploadAtTheReleaseIsTold(t *testing.T) {
	setForTest(t, &WriteBehindMaxFiles, 0)
	withPageCache(t, func(e *wbEnv) {
		e.writeExternal("f", string(make([]byte, 4096)))
		write := e.mapped("f")
		e.writeExternal("f", "theirs")
		write()
		require.Eventually(t, func() bool { return len(e.conflictFiles("f")) == 1 }, 10*time.Second, 100*time.Millisecond)
		require.Len(t, e.drain(), 1)
		_, err := os.ReadFile(e.local("f"))
		assert.ErrorIs(t, err, syscall.EIO)
		assert.Equal(t, "theirs", e.readRemote("f"))
	})
}
