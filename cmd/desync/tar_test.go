//go:build !windows

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/folbricht/desync"
	"github.com/stretchr/testify/require"
)

// Archives and indexes have what's in the directory.
func TestTarCommand(t *testing.T) {
	expected := readTree(t, "testdata/tree")
	for _, test := range []struct {
		name  string
		index bool
	}{
		{"archive", false},
		{"index", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, out := filepath.Join(t.TempDir(), "tree"), t.TempDir()
			var args []string
			if test.index {
				args = []string{"-i", "-s", t.TempDir()}
			}
			require.NoError(t, runCommand(newTarCommand, append(args, file, "testdata/tree")...))
			require.NoError(t, runCommand(newUntarCommand, append(args, "--no-same-owner", file, out)...))
			require.Equal(t, expected, readTree(t, out))
		})
	}
}

func TestTarCommandIndexSHA256(t *testing.T) {
	old := desync.Digest
	desync.Digest = desync.SHA256{}
	t.Cleanup(func() { desync.Digest = old })

	out := t.TempDir()
	index := filepath.Join(out, "tree.caidx")

	cmd := newTarCommand(context.Background())
	cmd.SetArgs([]string{"-s", out, "-i", index, "testdata/tree"})
	_, err := cmd.ExecuteC()
	require.NoError(t, err)

	// The index must be marked as SHA256 so it can be read back
	f, err := os.Open(index)
	require.NoError(t, err)
	defer f.Close()
	idx, err := desync.IndexFromReader(f)
	require.NoError(t, err)
	require.Zero(t, idx.Index.FeatureFlags&desync.CaFormatSHA512256)
}
