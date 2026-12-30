//go:build !windows

package desync

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// An invalid chunk that something else deletes before the repair does is not left
// in the store. The chunk is a pipe, so it can be removed while it's being read.
func TestLocalStoreVerifyRepairChunkDeleted(t *testing.T) {
	s, err := NewLocalStore(t.TempDir(), StoreOptions{})
	require.NoError(t, err)
	_, name := s.nameFromID(ChunkID{1})
	require.NoError(t, os.MkdirAll(filepath.Dir(name), 0755))
	require.NoError(t, syscall.Mkfifo(name, 0600))

	go func() {
		f, err := os.OpenFile(name, os.O_WRONLY, 0) // returns when Verify reads the chunk
		if err != nil {
			return
		}
		_ = os.Remove(name)
		_, _ = f.WriteString("invalid")
		_ = f.Close()
	}()
	require.NoError(t, s.Verify(context.Background(), 1, true, io.Discard))
	require.NoFileExists(t, name)
}
