package desync

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// Data in a file is kept as it's resized, and anything added to it reads as zeros.
func TestPreallocate(t *testing.T) {
	tests := map[string]struct {
		exists  bool
		size    int // if it exists
		newSize int
	}{
		"new":       {newSize: 2 * 1024 * 1024},
		"new empty": {newSize: 0},
		"grow":      {exists: true, size: 4096, newSize: 64 * 1024},
		"shrink":    {exists: true, size: 64 * 1024, newSize: 4096},
		"same size": {exists: true, size: 4096, newSize: 4096},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "file")
			data := bytes.Repeat([]byte{0xab}, test.size)
			if test.exists {
				require.NoError(t, os.WriteFile(file, data, 0666))
			}
			require.NoError(t, preallocateFile(file, int64(test.newSize)))

			expected := make([]byte, test.newSize)
			copy(expected, data)
			got, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Equal(t, expected, got)
		})
	}
}
