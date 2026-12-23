// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of an upload that meets a rename of its file, or of a folder above it, against a real
// HopsFS as the write-behind tests. The kernel locks a file during its own rename, so a write, an fsync and a
// close of it wait. It does not lock the files below a folder, nor what a map of the file writes.

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"path"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metConnector runs atMove when the rename of from is on its way, and atPublish before a hidden file gets the name to.
type metConnector struct {
	HdfsAccessor
	from, to          string
	atMove, atPublish func()
}

func (m metConnector) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	if oldPath == m.from {
		m.atMove()
	}
	if newPath == m.to && wbTempTag(path.Base(oldPath)) != "" {
		m.atPublish()
	}
	return m.HdfsAccessor.Rename2(oldPath, newPath, options)
}

// saveDuringRename runs save while "mv from to" is on its way. An upload of file that starts then is held at its
// last call, after its last look at the path, until free runs. One that waits for the rename by itself gives
// no sign, and the rename goes on after 2 s.
func (e *wbEnv) saveDuringRename(from, to, file string, save func()) (free func()) {
	publishing, moved := make(chan struct{}), make(chan struct{})
	var met atomic.Bool
	e.fs.hdfsAccessorsLock.Lock()
	real := []HdfsAccessor{e.fs.HdfsAccessors[0], newTestConnector(e.t), newTestConnector(e.t)}
	e.fs.HdfsAccessors = nil
	for _, acc := range real {
		e.fs.HdfsAccessors = append(e.fs.HdfsAccessors, metConnector{acc, e.remote(from), e.remote(file), func() {
			save()
			select {
			case <-publishing:
			case <-time.After(2 * time.Second):
			}
		}, func() {
			if met.CompareAndSwap(false, true) {
				close(publishing)
				<-moved
			}
		}})
	}
	e.fs.hdfsAccessorsLock.Unlock()
	require.NoError(e.t, os.Rename(e.local(from), e.local(to)))
	return func() { close(moved) }
}

func TestAnFsyncReturnsOnceTheFileOfAMovedFolderHasLanded(t *testing.T) {
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("D"), 0755))
		e.writeLocal("D/f", "old")
		require.Empty(t, e.drain())
		f, err := os.OpenFile(e.local("D/f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		_, err = f.WriteAt([]byte("NEW"), 0)
		require.NoError(t, err)

		synced := make(chan error, 1)
		free := e.saveDuringRename("D", "E", "D/f", func() { go func() { synced <- f.Sync() }() })
		select {
		case err := <-synced:
			require.NoError(t, err)
			assert.Equal(t, "NEW", e.readRemote("E/f"), "fsync has returned")
			free()
		case <-time.After(10 * time.Second):
			free()
			require.NoError(t, <-synced)
		}
		require.Empty(t, e.drain())
		assert.Equal(t, "NEW", e.readRemote("E/f"))
	})
}

// mapped starts a process that has mapped the file and closed it. The returned function has it write
// through the map and end the map, which is all that the mount hears of.
func (e *wbEnv) mapped(name string) (write func()) {
	c := exec.Command("timeout", "40", "python3", "-c", `
import ctypes, mmap, sys
f = open(sys.argv[1], "r+b", buffering=0)
libc = ctypes.CDLL(None)
libc.mmap.restype = ctypes.c_void_p
m = libc.mmap(None, ctypes.c_size_t(4096), mmap.PROT_READ | mmap.PROT_WRITE, mmap.MAP_SHARED, f.fileno(), ctypes.c_long(0))
f.close()
print("mapped", flush=True)
sys.stdin.readline()
ctypes.memmove(m, b"NEW", 3)
libc.munmap(ctypes.c_void_p(m), ctypes.c_size_t(4096))
print("written", flush=True)
`, e.local(name))
	in, err := c.StdinPipe()
	require.NoError(e.t, err)
	out, err := c.StdoutPipe()
	require.NoError(e.t, err)
	require.NoError(e.t, c.Start())
	lines := bufio.NewReader(out)
	says := func(want string) {
		line, err := lines.ReadString('\n')
		assert.NoError(e.t, err)
		assert.Equal(e.t, want+"\n", line)
	}
	says("mapped")
	return func() {
		_, err := io.WriteString(in, "\n")
		assert.NoError(e.t, err)
		says("written")
		assert.NoError(e.t, c.Wait())
	}
}

func TestWhatAMapWritesDuringARenameLandsAtTheNewName(t *testing.T) {
	setForTest(t, &EnablePageCache, true)
	withOwnTag(t, func(e *wbEnv) {
		e.writeLocal("f", "old")
		require.Empty(t, e.drain())
		free := e.saveDuringRename("f", "g", "f", e.mapped("f"))
		free()
		assert.Eventually(t, func() bool { return len(e.drain()) == 0 && e.readRemote("g") == "NEW" }, 5*time.Second, 100*time.Millisecond)
		assert.Equal(t, map[string]string{"g": "NEW"}, e.onHopsFS())
	})
}

// The one worker uploads g, and "mv f g" waits for that. An upload of f meanwhile waits in the queue, and the
// rename ends as soon as g's upload does.
func TestAnUploadThatWaitsForARenameHoldsNoWorker(t *testing.T) {
	setForTest(t, &EnablePageCache, true)
	setForTest(t, &WriteBehindWorkers, 1)
	withOwnTag(t, func(e *wbEnv) {
		e.writeLocal("f", "old")
		require.Empty(t, e.drain())
		write := e.mapped("f")
		reached, release := e.hold("before-publish", "g")
		e.writeLocal("g", "old g")
		waitFor(t, reached)
		renamed := make(chan error, 1)
		go func() { renamed <- os.Rename(e.local("f"), e.local("g")) }()
		time.Sleep(time.Second)
		write()
		time.Sleep(time.Second)
		start := time.Now()
		release()
		require.NoError(t, <-renamed)
		assert.Less(t, time.Since(start), 10*time.Second)
		require.Empty(t, e.drain())
		assert.Equal(t, map[string]string{"g": "NEW"}, e.onHopsFS())
	})
}

// An app writes a file below the folder without an end: here its upload does not end. "mv D E" gives up after
// WriteBehindWait, changes nothing, and works once the uploads have ended.
func TestARenameGivesUpWhileUploadsBelowItGoOn(t *testing.T) {
	setForTest(t, &WriteBehindWait, time.Second)
	withOwnTag(t, func(e *wbEnv) {
		require.NoError(t, os.Mkdir(e.local("D"), 0755))
		reached, release := e.hold("before-publish", "D/f")
		e.writeLocal("D/f", "one")
		waitFor(t, reached)
		start := time.Now()
		assert.ErrorIs(t, os.Rename(e.local("D"), e.local("E")), syscall.EBUSY)
		assert.Less(t, time.Since(start), 5*time.Second)
		release()
		require.Empty(t, e.drain())
		e.writeLocal("D/f", "two")
		require.NoError(t, os.Rename(e.local("D"), e.local("E")))
		require.Empty(t, e.drain())
		assert.Equal(t, "two", e.readRemote("E/f"))
	})
}
