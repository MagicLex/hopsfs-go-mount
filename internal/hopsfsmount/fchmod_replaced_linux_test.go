// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a change of mode through an open file on a kernel mount against a real HopsFS
// (NAMENODE_ADDRESS, HOPSFS_TEST_DIR).

import (
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (e *wbEnv) remoteMode(name string) os.FileMode {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	return fi.Mode().Perm()
}

// Another client saves over a file that a program has open. HopsFS changes a mode by the file's name,
// so the program's fchmod is refused, and the other client's file keeps its mode. A chmod by name is
// for the file that has the name now.
func TestAnFchmodLeavesAnotherClientsFileAlone(t *testing.T) {
	eachKindOfFile(t, func(t *testing.T, e *wbEnv, size int) {
		e.writeRemote("f", strings.Repeat("o", size))
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		_, err = f.Read(make([]byte, 10))
		require.NoError(t, err)
		e.writeRemote("g", strings.Repeat("s", size))
		require.NoError(t, e.ext.Chmod(e.remote("g"), 0640))
		require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))

		assert.ErrorIs(t, f.Chmod(0600), syscall.ESTALE)
		assert.Equal(t, os.FileMode(0640), e.remoteMode("f"), "after the fchmod")
		require.NoError(t, os.Chmod(e.local("f"), 0600))
		assert.Equal(t, os.FileMode(0600), e.remoteMode("f"), "after the chmod")
	})
}

// A save of the program itself gives the file a new id on HopsFS, and the file is still its own.
func TestAnFchmodOfTheProgramsOwnFileLands(t *testing.T) {
	eachKindOfFile(t, func(t *testing.T, e *wbEnv, size int) {
		e.writeRemote("f", strings.Repeat("o", size))
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		require.NoError(t, f.Chmod(0600))
		assert.Equal(t, os.FileMode(0600), e.remoteMode("f"), "before a write")
		for _, mode := range []os.FileMode{0640, 0644} {
			_, err = f.WriteString("new")
			require.NoError(t, err)
			require.NoError(t, f.Chmod(mode))
			require.NoError(t, f.Sync())
			e.landed()
			assert.Equal(t, mode, e.remoteMode("f"), "after a write")
		}
		e.appendExternal("f", "their row")
		require.NoError(t, f.Chmod(0600), "another client's append leaves the file the same one")
	})
}
