//go:build !windows

package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUntarCommand(t *testing.T) {
	expected := readTree(t, "testdata/tree")
	for _, test := range []struct {
		name string
		args []string
	}{
		{"archive", []string{"testdata/tree.catar"}},
		{"index", []string{"-i", "-s", "testdata/tree.store", "testdata/tree.caidx"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			out := t.TempDir()
			args := append([]string{"--no-same-owner", "--no-same-permissions"}, test.args...)
			require.NoError(t, runCommand(newUntarCommand, append(args, out)...))
			require.Equal(t, expected, readTree(t, out))
		})
	}
}

// readTree returns what's in a directory, with the content of files and the target
// of symlinks.
func readTree(t *testing.T, root string) map[string]string {
	t.Helper()
	tree := make(map[string]string)
	require.NoError(t, filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		switch d.Type() {
		case fs.ModeDir:
			tree[name] = "directory"
		case fs.ModeSymlink:
			target, err := os.Readlink(p)
			tree[name] = "symlink: " + target
			return err
		default:
			b, err := os.ReadFile(p)
			tree[name] = "file: " + string(b)
			return err
		}
		return nil
	}))
	return tree
}

// Check that we repair broken chunks in cache
func TestUntarCommandRepair(t *testing.T) {
	// Create an output dir to extract into
	out := t.TempDir()

	// Create cache with invalid chunk by reading a chunk from another store, and writing it to the cache with the wrong id
	cache := t.TempDir()

	chunkId := "0589328ff916d08f5fe59a9aa0731571448e91341f37ca5484a85b9f0af14de3"
	badChunkHash := "0b2a199263ffb2600b6f8be2e03b7439ffb0ad05a00b867f427a716e3e386c2d"
	err := os.Mkdir(path.Join(cache, chunkId[:4]), os.ModePerm)
	require.NoError(t, err)
	b, err := os.ReadFile(path.Join("testdata/blob1.store", badChunkHash[:4], badChunkHash+".cacnk"))
	require.NoError(t, err)
	err = os.WriteFile(path.Join(cache, chunkId[:4], chunkId+".cacnk"), b, os.ModePerm)
	require.NoError(t, err)

	// Run "untar" with "--repair=false" -> get error
	cmd := newUntarCommand(context.Background())
	cmd.SetArgs([]string{"-s", "testdata/tree.store", "-c", cache, "--cache-repair=false", "-i", "--no-same-owner", "--no-same-permissions", "testdata/tree.caidx", out})
	_, err = cmd.ExecuteC()
	require.EqualError(t, err, fmt.Sprintf("chunk id %s does not match its hash %s", chunkId, badChunkHash))

	// Now run "untar" with "--repair=true" -> no error
	cmd = newUntarCommand(context.Background())
	cmd.SetArgs([]string{"-s", "testdata/tree.store", "-c", cache, "--cache-repair=true", "-i", "--no-same-owner", "--no-same-permissions", "testdata/tree.caidx", out})
	_, err = cmd.ExecuteC()
	require.NoError(t, err)
}
