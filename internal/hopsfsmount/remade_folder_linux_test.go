// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Another client deletes a file, or its folder and makes that again, as Hopsworks does for `hops files
// delete` and `hops files mkdir`. A program here writes the same name as before.
func TestANameThatAnotherClientDeletedIsMadeAgain(t *testing.T) {
	for _, gone := range []string{"file", "folder"} {
		for _, wait := range []time.Duration{0, 6 * time.Second} {
			t.Run(fmt.Sprintf("%s, after %v", gone, wait), func(t *testing.T) {
				held(t, func(t *testing.T, e *wbEnv, size int) {
					require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
					ways := []int{os.O_WRONLY, os.O_WRONLY | os.O_TRUNC, os.O_RDWR | os.O_APPEND, os.O_WRONLY | os.O_EXCL}
					if wait > 0 {
						ways = ways[:2]
					}
					for i, flags := range ways {
						content := strings.Repeat(fmt.Sprint(i), size)
						f, err := os.OpenFile(e.local("d/f"), flags|os.O_CREATE, 0644)
						if !assert.NoError(t, err, "time %d", i) {
							return
						}
						_, err = f.WriteString(content)
						require.NoError(t, err)
						require.NoError(t, f.Close())
						require.Empty(t, e.drain())
						same(t, content, e.readRemote("d/f"), "d/f")
						if gone == "file" {
							require.NoError(t, e.ext.Remove(e.remote("d/f")))
						} else {
							require.NoError(t, e.ext.RemoveAll(e.remote("d")))
							require.NoError(t, e.ext.Mkdir(e.remote("d"), 0755))
						}
						time.Sleep(wait)
					}
					_, err := os.ReadFile(e.local("d/f"))
					assert.ErrorIs(t, err, os.ErrNotExist)
				})
			})
		}
	}
}
