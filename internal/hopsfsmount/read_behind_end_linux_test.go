// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration test of reads behind a file's end on a kernel mount against a real HopsFS
// (NAMENODE_ADDRESS, HOPSFS_TEST_DIR).

import (
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A read that begins at the end of a file or behind it gives 0 bytes and no error, and the program
// goes on with the file.
func TestAReadBehindTheEndIsEmpty(t *testing.T) {
	eachKindOfFile(t, func(t *testing.T, e *wbEnv, size int) {
		content := strings.Repeat("0123456789abcdef", size/16)
		e.writeRemote("f", content)
		fd, err := syscall.Open(e.local("f"), syscall.O_RDONLY, 0)
		require.NoError(t, err)
		defer syscall.Close(fd)
		b := make([]byte, 100)
		for _, behind := range []int{0, 1, 65536, 10 << 20} {
			n, err := syscall.Pread(fd, b, int64(len(content)+behind))
			assert.NoError(t, err, "%d bytes behind the end", behind)
			assert.Zero(t, n, "%d bytes behind the end", behind)
			n, err = syscall.Pread(fd, b, int64(len(content)-50))
			assert.NoError(t, err)
			assert.Equal(t, content[len(content)-50:], string(b[:max(n, 0)]), "a read over the end")
		}
	})
}
