// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a datanode that has just gone while the namenode still names it, on a kernel mount
// against a real HopsFS (NAMENODE_ADDRESS).

import (
	"context"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// silentAddress is an address where no connection comes up and none is refused: a listener that accepts nothing,
// whose queue is full, so that the kernel drops what else arrives.
func silentAddress(t *testing.T) string {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	t.Cleanup(func() { syscall.Close(fd) })
	require.NoError(t, syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	require.NoError(t, syscall.Listen(fd, 0))
	name, err := syscall.Getsockname(fd)
	require.NoError(t, err)
	address := (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: name.(*syscall.SockaddrInet4).Port}).String()
	for range 10 {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err != nil {
			require.ErrorContains(t, err, "i/o timeout")
			return address
		}
		t.Cleanup(func() { conn.Close() })
	}
	t.Fatal("the listener's queue does not fill")
	return ""
}

// The first connection of a save, and of a read, goes to a datanode that has just gone. The call goes on with
// another connection within half a minute, and the bytes are right.
func TestADatanodeThatHasGoneIsGivenUp(t *testing.T) {
	silent, real := silentAddress(t), dialDatanode
	var gone atomic.Bool
	setForTest(t, &dialDatanode, func(ctx context.Context, network, address string) (net.Conn, error) {
		if gone.CompareAndSwap(true, false) {
			address = silent
		}
		return real(ctx, network, address)
	})
	setForTest(t, &mountAttempts, 3)
	withWriteBehind(t, func(e *wbEnv) {
		content := strings.Repeat("a row of a table\n", inBlocks/17+1)
		bounded := func(what string, call func()) {
			gone.Store(true)
			begun := time.Now()
			call()
			require.False(t, gone.Load(), "%s asked the datanode that has gone", what)
			require.Less(t, time.Since(begun), 30*time.Second, what)
		}
		bounded("the save", func() {
			e.writeLocal("saved", content)
			e.landed()
		})
		same(t, content, e.readRemote("saved"), "the saved file")

		e.writeRemote("theirs", content)
		bounded("the read", func() {
			b, err := os.ReadFile(e.local("theirs"))
			require.NoError(t, err)
			same(t, content, string(b), "the program reads")
		})
	})
}
