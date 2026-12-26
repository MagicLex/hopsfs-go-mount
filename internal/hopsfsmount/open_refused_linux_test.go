// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of an open while another client saves the file all the time, on a kernel mount against a
// real HopsFS (NAMENODE_ADDRESS). The kernel looks a name up, then opens what it found, and tries that once
// more after an ESTALE. So a mount that refuses an open whose file is not the one of the lookup has the
// program see "Stale file handle" when the file is saved twice in that time.

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// busySaver is another client that saves the file anew right before each call by which this mount asks HopsFS
// for it, until it is stopped. Each version is longer than the one before, or shorter.
type busySaver struct {
	HdfsAccessor
	e     *wbEnv
	name  string
	mutex sync.Mutex
	size  int
	step  int // by which a version differs from the one before
	saves int // -1: stopped
	last  string
}

func (s *busySaver) save(p string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.saves < 0 || p != s.e.remote(s.name) {
		return
	}
	s.saves++
	s.last = fmt.Sprintf("%s\nversion %d\n", strings.Repeat("s", s.size+s.saves*s.step), s.saves)
	s.e.replaceRemote(s.name, s.last)
}

// stop ends the saves, and is the last version and how many there were.
func (s *busySaver) stop() (string, int) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	n := s.saves
	s.saves = -1
	return s.last, n
}

func (s *busySaver) Stat(p string) (Attrs, error) {
	s.save(p)
	return s.HdfsAccessor.Stat(p)
}

func (s *busySaver) OpenRead(p string) (ReadSeekCloser, error) {
	s.save(p)
	return s.HdfsAccessor.OpenRead(p)
}

func (e *wbEnv) busySaver(name string, size, step int) *busySaver {
	s := &busySaver{e: e, name: name, size: size, step: step}
	e.writeRemote(name, strings.Repeat("o", size)+"\n")
	e.swapConnector(func(real HdfsAccessor) HdfsAccessor { s.HdfsAccessor = real; return s })
	return s
}

// A program opens a file that another client saves all the time. The open works, and the program has one whole
// version: its size, its bytes and its end are of that one, and a row goes behind it.
func TestAnOpenWhileAnotherClientSaves(t *testing.T) {
	for _, open := range []struct {
		name  string
		flags int
	}{
		{"read", os.O_RDONLY},
		{"append", os.O_WRONLY | os.O_APPEND},
		{"append or make", os.O_WRONLY | os.O_APPEND | os.O_CREATE},
		{"read and append", os.O_RDWR | os.O_APPEND},
		{"edit", os.O_RDWR},
	} {
		for _, step := range []int{10, -10} {
			t.Run(fmt.Sprintf("%s step=%d", open.name, step), func(t *testing.T) {
				held(t, func(t *testing.T, e *wbEnv, size int) {
					s := e.busySaver("log", size, step)
					f, err := os.OpenFile(e.local("log"), open.flags, 0644)
					last, saves := s.stop()
					require.NoError(t, err)
					defer f.Close()
					require.GreaterOrEqual(t, saves, 2, "the open met another version than the lookup")
					if open.flags&os.O_WRONLY == 0 {
						b, err := io.ReadAll(f)
						require.NoError(t, err)
						same(t, last, string(b), "the program reads")
						end, err := f.Seek(0, io.SeekEnd)
						require.NoError(t, err)
						assert.EqualValues(t, len(last), end, "the end")
						info, err := f.Stat()
						require.NoError(t, err)
						assert.EqualValues(t, len(last), info.Size(), "the size")
					}
					if open.flags == os.O_RDONLY {
						return
					}
					e.add(f, "ours\n")
					require.NoError(t, f.Close())
					e.landed()
					same(t, last+"ours\n", e.readRemote("log"), "the log")
					assert.Empty(t, e.conflictFiles("log"))
				})
			})
		}
	}
}

// Eight programs of one mount open the log at the same moment while another client saves it all the time.
// Each open works, and each row is there once.
func TestManyOpensWhileAnotherClientSaves(t *testing.T) {
	held(t, func(t *testing.T, e *wbEnv, size int) {
		s := e.busySaver("log", size, 10)
		files, errs := make([]*os.File, 8), make([]error, 8)
		var opens, closes sync.WaitGroup
		for i := range files {
			opens.Add(1)
			go func() {
				defer opens.Done()
				files[i], errs[i] = os.OpenFile(e.local("log"), os.O_WRONLY|os.O_APPEND, 0)
			}()
		}
		opens.Wait()
		last, _ := s.stop()
		want := []string{}
		for i, f := range files {
			if !assert.NoError(t, errs[i]) {
				continue
			}
			want = append(want, fmt.Sprintf("ours %d", i))
			closes.Add(1)
			go func() {
				defer closes.Done()
				_, err := fmt.Fprintf(f, "ours %d\n", i)
				assert.NoError(t, err)
				assert.NoError(t, f.Close())
			}()
		}
		closes.Wait()
		e.landed()
		log := e.readRemote("log")
		require.True(t, strings.HasPrefix(log, last), "the last version is there")
		assert.ElementsMatch(t, want, strings.Split(strings.TrimSuffix(log[len(last):], "\n"), "\n"))
		assert.Empty(t, e.conflictFiles("log"))
	})
}
