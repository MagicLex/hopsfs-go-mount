// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of what an open, a lookup and a first call cost in HopsFS calls, against a
// real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR, as the write-behind tests). Calls are counted by
// a wrapper around the real accessor; results are read back through a second client.

import (
	"context"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingAccessor passes every call to the real accessor and counts Stat, OpenRead and ReadDir
// per path and the bytes read from HopsFS. onStat and onList, when set, run before each Stat and
// ReadDir; onListed runs once a ReadDir has its answer, before the mount gets it.
type countingAccessor struct {
	HdfsAccessor
	mu        sync.Mutex
	stats     map[string]int
	opens     map[string]int
	bytesRead atomic.Int64
	onStat    func(path string)
	lists     map[string]int
	onList    func(path string)
	onListed  func(path string)
	accesses  map[string]int
	onAccess  func(path string, answered bool)
}

// CheckAccess runs onAccess before HopsFS is asked and once it has answered.
func (c *countingAccessor) CheckAccess(p string, mode os.FileMode) error {
	c.mu.Lock()
	if c.accesses == nil {
		c.accesses = map[string]int{}
	}
	c.accesses[p]++
	hook := c.onAccess
	c.mu.Unlock()
	if hook == nil {
		return c.HdfsAccessor.CheckAccess(p, mode)
	}
	hook(p, false)
	err := c.HdfsAccessor.CheckAccess(p, mode)
	hook(p, true)
	return err
}

func (c *countingAccessor) checks() (n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range c.accesses {
		n += k
	}
	return n
}

func (c *countingAccessor) ReadDir(p string) ([]Attrs, error) {
	c.mu.Lock()
	before := c.onList
	c.mu.Unlock()
	if before != nil {
		before(p)
	}
	attrs, err := c.HdfsAccessor.ReadDir(p)
	c.mu.Lock()
	if c.lists == nil {
		c.lists = map[string]int{}
	}
	c.lists[p]++
	hook := c.onListed
	c.mu.Unlock()
	if hook != nil {
		hook(p)
	}
	return attrs, err
}

func (c *countingAccessor) hook(onStat, onListed func(path string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onStat, c.onListed = onStat, onListed
}

// in counts the stats of names directly in dir, and the listings of dir.
func (c *countingAccessor) in(dir string) (stats, lists int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for p, n := range c.stats {
		if path.Dir(p) == dir {
			stats += n
		}
	}
	return stats, c.lists[dir]
}

func (c *countingAccessor) Stat(p string) (Attrs, error) {
	c.mu.Lock()
	c.stats[p]++
	hook := c.onStat
	c.mu.Unlock()
	if hook != nil {
		hook(p)
	}
	return c.HdfsAccessor.Stat(p)
}

func (c *countingAccessor) OpenRead(p string) (ReadSeekCloser, error) {
	c.mu.Lock()
	c.opens[p]++
	c.mu.Unlock()
	r, err := c.HdfsAccessor.OpenRead(p)
	if err != nil {
		return nil, err
	}
	return &countingReader{ReadSeekCloser: r, bytes: &c.bytesRead}, nil
}

func (c *countingAccessor) count(p string) (stats, opens int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats[p], c.opens[p]
}

type countingReader struct {
	ReadSeekCloser
	bytes *atomic.Int64
}

func (r *countingReader) Read(b []byte) (int, error) {
	n, err := r.ReadSeekCloser.Read(b)
	r.bytes.Add(int64(n))
	return n, err
}

// Status passes on the status the wrapped reader's open read.
func (r *countingReader) Status() Attrs {
	if sr, ok := r.ReadSeekCloser.(interface{ Status() Attrs }); ok {
		return sr.Status()
	}
	return Attrs{}
}

// counted wraps the mount's connectors, so every HopsFS call of the mount is counted.
func counted(e *wbEnv) *countingAccessor {
	c := &countingAccessor{stats: map[string]int{}, opens: map[string]int{}}
	e.fs.hdfsAccessorsLock.Lock()
	defer e.fs.hdfsAccessorsLock.Unlock()
	require.Len(e.t, e.fs.HdfsAccessors, 1)
	c.HdfsAccessor = e.fs.HdfsAccessors[0]
	e.fs.HdfsAccessors[0] = c
	return c
}

func newTestConnector(t *testing.T) HdfsAccessor {
	tlsEnabled, err := testTLSEnabled()
	require.NoError(t, err)
	accessor, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(t, err)
	t.Cleanup(func() { accessor.Close() })
	retryPolicy := NewDefaultRetryPolicy(WallClock{})
	retryPolicy.MaxAttempts = 1
	return NewFaultTolerantHdfsAccessor(accessor, retryPolicy)
}

func connected(connector HdfsAccessor) bool {
	impl := connector.(*FaultTolerantHdfsAccessor).Impl.(*HdfsAccessorImpl)
	impl.MetadataClientMutex.Lock()
	defer impl.MetadataClientMutex.Unlock()
	return impl.MetadataClient != nil
}

// Calls made one at a time use one connector, so one namenode connection: the others dial only
// when calls overlap.
func TestConnectorsDialOnlyWhenCallsOverlap(t *testing.T) {
	require.NoError(t, InitConnectionUser())
	connectors := []HdfsAccessor{newTestConnector(t), newTestConnector(t), newTestConnector(t)}
	retryPolicy := NewDefaultRetryPolicy(WallClock{})
	fileSystem, err := NewFileSystem(connectors, "/", []string{"*"}, true, false, retryPolicy, WallClock{})
	require.NoError(t, err)

	for i := 0; i < 10; i++ {
		_, err := fileSystem.getDFSConnector().Stat("/")
		require.NoError(t, err)
	}
	dialed := 0
	for _, connector := range connectors {
		if connected(connector) {
			dialed++
		}
	}
	require.Equal(t, 1, dialed, "connectors that dialed the namenode for 10 calls one at a time")

	// A call that overlaps one on the first connector takes the second.
	held := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	first := &countingAccessor{HdfsAccessor: connectors[0], stats: map[string]int{}, opens: map[string]int{}}
	first.onStat = func(string) { once.Do(func() { close(held); <-release }) }
	fileSystem.HdfsAccessors[0] = first
	done := make(chan error, 1)
	go func() {
		_, err := fileSystem.getDFSConnector().Stat("/")
		done <- err
	}()
	within(t, held, "the first connector taking a call")
	_, err = fileSystem.getDFSConnector().Stat("/")
	close(release)
	require.NoError(t, err)
	require.NoError(t, <-done)
	assert.True(t, connected(connectors[1]), "the second connector took the overlapping call")
	assert.False(t, connected(connectors[2]))
}

// addConnector gives the mount a second connector, counted with c.
func addConnector(e *wbEnv, c *countingAccessor) *countingAccessor {
	second := &countingAccessor{HdfsAccessor: newTestConnector(e.t), stats: map[string]int{}, opens: map[string]int{}}
	e.fs.hdfsAccessorsLock.Lock()
	e.fs.HdfsAccessors = append(e.fs.HdfsAccessors, second)
	e.fs.hdfsAccessorsLock.Unlock()
	return second
}

// Lookups of two names in one directory are in HopsFS at the same time.
func TestLookupsOfTwoNamesInOneDirectoryOverlap(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("a.txt", "a")
		e.writeExternal("b.txt", "b")
		dir := dirNode(e)
		require.NotEqual(t, dir.nameLockIndex("a.txt"), dir.nameLockIndex("b.txt"), "the two names share a name lock")

		c := counted(e)
		second := addConnector(e, c)

		// Each Stat of the two files waits, at most 5 s, until both are in flight.
		var mu sync.Mutex
		inFlight, peak := 0, 0
		both := make(chan struct{})
		hook := func(p string) {
			if p != e.remote("a.txt") && p != e.remote("b.txt") {
				return
			}
			mu.Lock()
			inFlight++
			if inFlight > peak {
				peak = inFlight
			}
			if inFlight == 2 {
				close(both)
			}
			mu.Unlock()
			select {
			case <-both:
			case <-time.After(5 * time.Second):
			}
			mu.Lock()
			inFlight--
			mu.Unlock()
		}
		for _, accessor := range []*countingAccessor{c, second} {
			accessor.mu.Lock()
			accessor.onStat = hook
			accessor.mu.Unlock()
		}

		var wg sync.WaitGroup
		for _, name := range []string{"a.txt", "b.txt"} {
			wg.Add(1)
			go func(name string) {
				defer wg.Done()
				_, err := os.Stat(e.local(name))
				assert.NoError(t, err)
			}(name)
		}
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, 2, peak, "lookups of two names of one directory in a Stat at once")
	})
}

// While a lookup of one name is in HopsFS, a create and a remove in that directory wait for it,
// and a lookup of another name does not. Called on the nodes, so no kernel lock orders them.
func TestCreateAndRemoveWaitForARunningLookup(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("held.txt", "h")
		e.writeExternal("other.txt", "o")
		e.writeExternal("gone.txt", "g")
		dir := dirNode(e)
		require.NotEqual(t, dir.nameLockIndex("held.txt"), dir.nameLockIndex("other.txt"), "the two names share a name lock")

		c := counted(e)
		addConnector(e, c)
		inStat := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		c.mu.Lock()
		c.onStat = func(p string) {
			if p == e.remote("held.txt") {
				once.Do(func() { close(inStat); <-release })
			}
		}
		c.mu.Unlock()

		ctx := context.Background()
		lookupDone := make(chan struct{})
		go func() {
			defer close(lookupDone)
			_, err := dir.Lookup(ctx, "held.txt")
			assert.NoError(t, err)
		}()
		within(t, inStat, "the lookup reaching its Stat")

		_, err := dir.Lookup(ctx, "other.txt")
		require.NoError(t, err, "a lookup of another name beside the held one")

		createDone := make(chan struct{})
		go func() {
			defer close(createDone)
			node, handle, err := dir.Create(ctx, &fuse.CreateRequest{Name: "new.txt", Flags: fuse.OpenWriteOnly | fuse.OpenCreate, Mode: 0644}, &fuse.CreateResponse{})
			if assert.NoError(t, err) {
				fh := handle.(*FileHandle)
				assert.NoError(t, fh.Flush(ctx, &fuse.FlushRequest{}))
				assert.NoError(t, fh.Release(ctx, &fuse.ReleaseRequest{}))
				assert.NotNil(t, node)
			}
		}()
		removeDone := make(chan struct{})
		go func() {
			defer close(removeDone)
			assert.NoError(t, dir.Remove(ctx, &fuse.RemoveRequest{Name: "gone.txt"}))
		}()
		select {
		case <-createDone:
			t.Fatal("the create returned while a lookup was running in its directory")
		case <-removeDone:
			t.Fatal("the remove returned while a lookup was running in its directory")
		case <-time.After(500 * time.Millisecond):
		}

		close(release)
		within(t, lookupDone, "the lookup returning")
		within(t, createDone, "the create returning")
		within(t, removeDone, "the remove returning")
		e.landed()
		assert.Equal(t, "", e.readRemote("new.txt"))
		_, err = e.ext.Stat(e.remote("gone.txt"))
		assert.True(t, os.IsNotExist(err), "gone.txt is removed")
	})
}

// Lookups beside creates and removes in one directory, through the mount: run with -race, and
// every file a writer closed last has its content. Under write-behind the lookups are of the names
// being created and removed. A synchronous flush removes and recreates its file on HopsFS, and a
// stat in that gap drops the node, with or without this test's lookups, so there they are of
// names that stay.
func TestLookupsBesideCreatesAndRemoves(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		addConnector(e, counted(e))
		names := []string{"x0", "x1", "x2", "x3"}
		looked := names
		if e.fs.WB == nil {
			looked = []string{"s0", "s1", "s2", "s3"}
			for _, name := range looked {
				e.writeExternal(name, name)
			}
		}
		stop := time.Now().Add(3 * time.Second)
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(2)
			go func(w int) {
				defer wg.Done()
				for i := 0; time.Now().Before(stop); i++ {
					_, err := os.Stat(e.local(looked[(w+i)%len(looked)]))
					if err != nil && !os.IsNotExist(err) {
						t.Errorf("stat: %v", err)
						return
					}
				}
			}(w)
			go func(w int) {
				defer wg.Done()
				name := names[w]
				for time.Now().Before(stop) {
					if err := os.WriteFile(e.local(name), []byte(name), 0644); err != nil {
						t.Errorf("write %s: %v", name, err)
						return
					}
					if err := os.Remove(e.local(name)); err != nil {
						t.Errorf("remove %s: %v", name, err)
						return
					}
				}
				if err := os.WriteFile(e.local(name), []byte("last "+name), 0644); err != nil {
					t.Errorf("last write %s: %v", name, err)
				}
			}(w)
		}
		wg.Wait()
		e.landed()
		for _, name := range names {
			assert.Equal(t, "last "+name, e.readRemote(name))
		}
	})
}

// A read open of a file the mount has not staged reads the file's status once, in its open.
func TestReadOpenOfAnUnstagedFileReadsItsStatusOnce(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("r.txt", "0123456789")
		c := counted(e)

		got, err := os.ReadFile(e.local("r.txt"))
		require.NoError(t, err)
		assert.Equal(t, "0123456789", string(got))

		stats, opens := c.count(e.remote("r.txt"))
		assert.Equal(t, 1, opens, "OpenRead calls")
		assert.Equal(t, 1, stats, "Stat calls: the lookup's, none for the load")
	})
}

// The status the open read is the base of an edit of a file that was not in the staging cache:
// with no other writer the edit lands; with an external write before the close, write-behind
// keeps the external version and puts ours beside it.
func TestEditOfAnUnstagedFileUsesTheStatusItsOpenRead(t *testing.T) {
	withAndWithoutWriteBehind(t, func(t *testing.T, e *wbEnv) {
		e.writeExternal("e.txt", "0123456789")
		f, err := os.OpenFile(e.local("e.txt"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("AB"), 0)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		e.landed()
		assert.Equal(t, "AB23456789", e.readRemote("e.txt"))
		assert.Empty(t, e.conflictFiles("e.txt"))
	})
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("c.txt", "0123456789")
		f, err := os.OpenFile(e.local("c.txt"), os.O_RDWR, 0)
		require.NoError(t, err)
		e.writeExternal("c.txt", "theirs, written after our open")
		_, err = f.WriteAt([]byte("AB"), 0)
		require.NoError(t, err)
		f.Close()

		require.Len(t, e.drain(), 1)
		assert.Equal(t, "theirs, written after our open", e.readRemote("c.txt"))
		conflicts := e.conflictFiles("c.txt")
		require.Len(t, conflicts, 1)
		assert.Equal(t, "AB23456789", e.readRemote(conflicts[0]))
	})
}

// An upload asks the pool at each of its calls: with the connector that wrote its temp taken
// by another call from then on, the rest of the upload goes through a free one.
func TestUploadUsesAFreeConnector(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.fs.hdfsAccessorsLock.Lock()
		first := e.fs.HdfsAccessors[0].(*FaultTolerantHdfsAccessor).Impl.(*HdfsAccessorImpl)
		e.fs.HdfsAccessors = append(e.fs.HdfsAccessors, newTestConnector(t))
		e.fs.hdfsAccessorsLock.Unlock()

		// The other call: it holds the first connector from the moment the temp is complete.
		var take, free sync.Once
		release := func() { free.Do(first.MetadataClientMutex.Unlock) }
		taken := make(chan struct{})
		hook := func(stage, p string) {
			if stage == "temp-complete" && p == e.remote("u.txt") {
				take.Do(func() { first.MetadataClientMutex.Lock(); close(taken) })
			}
		}
		wbStageHook.Store(&hook)
		defer wbStageHook.Store(nil)

		e.writeLocal("u.txt", "uploaded")
		within(t, taken, "the upload completing its temp")
		defer release()
		landed := make(chan struct{})
		go func() {
			defer close(landed)
			e.fs.WB.Drain(e.remote("u.txt"), 30*time.Second)
		}()
		within(t, landed, "the upload landing through the free connector")
		release()
		assert.Equal(t, "uploaded", e.readRemote("u.txt"))
	})
}

// Two lookups of one name that is not cached stat it once: the second waits for the first and
// finds its node.
func TestTwoLookupsOfOneNameStatOnce(t *testing.T) {
	withWriteBehind(t, func(e *wbEnv) {
		e.writeExternal("same.txt", "s")
		dir := dirNode(e)
		c := counted(e)
		addConnector(e, c)
		inStat := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		for _, accessor := range e.fs.HdfsAccessors {
			counting := accessor.(*countingAccessor)
			counting.mu.Lock()
			counting.onStat = func(p string) {
				if p == e.remote("same.txt") {
					once.Do(func() { close(inStat); <-release })
				}
			}
			counting.mu.Unlock()
		}

		ctx := context.Background()
		var wg sync.WaitGroup
		nodes := make([]fs.Node, 2)
		for i := range nodes {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				node, err := dir.Lookup(ctx, "same.txt")
				assert.NoError(t, err)
				nodes[i] = node
			}(i)
		}
		within(t, inStat, "a lookup reaching its Stat")
		time.Sleep(300 * time.Millisecond) // the other lookup is at the name lock, or in a Stat of its own
		close(release)
		wg.Wait()

		stats := 0
		for _, accessor := range e.fs.HdfsAccessors {
			n, _ := accessor.(*countingAccessor).count(e.remote("same.txt"))
			stats += n
		}
		assert.Equal(t, 1, stats, "Stat calls for two lookups of one name")
		assert.Same(t, nodes[0], nodes[1])
	})
}
