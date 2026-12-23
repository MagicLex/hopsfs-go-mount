// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that another client writes again, on a mount with the page cache on,
// against a real HopsFS (NAMENODE_ADDRESS).

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func withPageCache(t *testing.T, fn func(t *testing.T, e *openEnv)) {
	setForTest(t, &EnablePageCache, true)
	setForTest(t, &StagingCache, newTestCache(t, 100))
	withOpenEnv(t, fn)
}

// saveRemote is another client's save: a new file under the name.
func (e *openEnv) saveRemote(name, content string) {
	if err := e.ext.Remove(e.remote(name)); err != nil {
		require.ErrorIs(e.t, err, os.ErrNotExist)
	}
	w, err := e.ext.Create(e.remote(name))
	require.NoError(e.t, err)
	_, err = w.Write([]byte(content))
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

// readOnly opens and reads, with no fstat between the two that has the kernel ask for the size.
func (e *openEnv) readOnly(name string) string {
	fd, err := syscall.Open(e.local(name), syscall.O_RDONLY, 0)
	require.NoError(e.t, err)
	defer syscall.Close(fd)
	var out bytes.Buffer
	b := make([]byte, 1<<16)
	for {
		n, err := syscall.Read(fd, b)
		require.NoError(e.t, err)
		if n == 0 {
			return out.String()
		}
		out.Write(b[:n])
	}
}

func TestAnOpenSeesWhatAnotherClientSaved(t *testing.T) {
	for _, cached := range []bool{true, false} { // through the staging cache, or straight from HopsFS
		t.Run(fmt.Sprintf("stagingCache=%v", cached), func(t *testing.T) {
			withPageCache(t, func(t *testing.T, e *openEnv) {
				if !cached {
					setForTest(t, &StagingCache, nil)
				}
				for i, size := range []int{100, 9000, 9000, 50, 70000} {
					want := strings.Repeat(string(rune('a'+i)), size)
					e.saveRemote("f", want)
					if got := e.readOnly("f"); got != want {
						t.Errorf("save %d of %d bytes: read %d bytes that start with %.1q", i, size, len(got), got)
					}
				}
			})
		})
	}
}

func TestAppendsOfTwoClientsBothStay(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *openEnv) {
		want := "row 0\n"
		e.saveRemote("log", want)
		require.Equal(t, want, e.readOnly("log"))
		for i := 1; i < 5; i += 2 {
			want += fmt.Sprintf("row %d\n", i)
			e.saveRemote("log", want)
			f, err := os.OpenFile(e.local("log"), os.O_APPEND|os.O_WRONLY, 0)
			require.NoError(t, err)
			row := fmt.Sprintf("row %d\n", i+1)
			_, err = f.WriteString(row)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			want += row
			require.Equal(t, want, e.readRemote("log"))
		}
	})
}

// A program that saves a state file twice within a second reads the second version, though both have
// one size, one path and one mtime in whole seconds.
func TestAFolderSwappedWithinASecondIsReadAnew(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *openEnv) {
		for i := 0; i < 12; i++ {
			want := fmt.Sprintf("version %02d", i)
			require.NoError(t, os.Mkdir(e.local("m.tmp"), 0755))
			e.writeLocal("m.tmp/state", want)
			if i > 0 {
				require.NoError(t, os.Rename(e.local("m"), e.local("m.old")))
			}
			require.NoError(t, os.Rename(e.local("m.tmp"), e.local("m")))
			require.NoError(t, os.RemoveAll(e.local("m.old")))
			assert.Equal(t, want, e.readOnly("m/state"))
		}
	})
}

func TestAReadKeepsTheTimeOfTheFile(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *openEnv) {
		e.saveRemote("f", "content")
		before, err := os.Stat(e.local("f"))
		require.NoError(t, err)
		time.Sleep(1100 * time.Millisecond)
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		_, err = io.Copy(io.Discard, f)
		require.NoError(t, err)
		time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond) // the kernel asks again
		during, err := f.Stat()
		require.NoError(t, err)
		assert.Equal(t, before.ModTime(), during.ModTime())
	})
}

func TestATimeThatAProgramSetsIsKept(t *testing.T) {
	want := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	mtimeOf := func(e *openEnv, name string) time.Time {
		fi, err := e.ext.Stat(e.remote(name))
		require.NoError(e.t, err)
		return fi.ModTime().UTC()
	}
	withPageCache(t, func(t *testing.T, e *openEnv) {
		e.writeLocal("closed", "x")
		require.NoError(t, os.Chtimes(e.local("closed"), want, want))
		assert.Equal(t, want, mtimeOf(e, "closed"))

		for name, content := range map[string]string{"open": "x", "empty": ""} { // as tar and cp -p do it, before the close
			f, err := os.Create(e.local(name))
			require.NoError(t, err)
			_, err = f.WriteString(content)
			require.NoError(t, err)
			require.NoError(t, os.Chtimes(e.local(name), want, want))
			require.NoError(t, f.Close())
			assert.Equal(t, want, mtimeOf(e, name), name)
		}

		e.writeLocal("again", "x")
		require.NoError(t, os.Chtimes(e.local("again"), want, want))
		e.writeLocal("again", "y")
		assert.WithinDuration(t, time.Now(), mtimeOf(e, "again"), time.Minute, "a write after it has its own time")

		require.NoError(t, os.Mkdir(e.local("dir"), 0755))
		require.NoError(t, os.Chtimes(e.local("dir"), want, want))
		assert.Equal(t, want, mtimeOf(e, "dir"))
	})
}
