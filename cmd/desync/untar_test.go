//go:build !windows

package main

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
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

// An archive made from a single file doesn't have the name of it, but there has to
// be one in a tar archive.
func TestUntarCommandSingleFileGnuTar(t *testing.T) {
	dir := t.TempDir()
	src, store := filepath.Join(dir, "src"), filepath.Join(dir, "store")
	require.NoError(t, os.WriteFile(src, []byte("hello"), 0644))
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink("target", link))
	require.NoError(t, os.Mkdir(store, 0755))

	catar, caidx := filepath.Join(dir, "a.txt.catar"), filepath.Join(dir, "b.txt.caidx")
	linkCatar := filepath.Join(dir, "c.catar")
	require.NoError(t, runCommand(newTarCommand, catar, src))
	require.NoError(t, runCommand(newTarCommand, linkCatar, link))
	require.NoError(t, runCommand(newTarCommand, "-i", "-s", store, caidx, src))

	for _, test := range []struct {
		name     string
		args     []string
		expected string
		typ      byte
		content  string
	}{
		{"archive", []string{catar}, "a.txt", tar.TypeReg, "hello"},
		{"index", []string{"-i", "-s", store, caidx}, "b.txt", tar.TypeReg, "hello"},
		{"symlink", []string{linkCatar}, "c", tar.TypeSymlink, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "out.tar")
			require.NoError(t, runCommand(newUntarCommand, append([]string{"--output-format=gnu-tar"}, append(test.args, out)...)...))
			f, err := os.Open(out)
			require.NoError(t, err)
			defer f.Close()
			r := tar.NewReader(f)
			h, err := r.Next()
			require.NoError(t, err)
			require.Equal(t, test.expected, h.Name)
			require.Equal(t, test.typ, h.Typeflag)
			b, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, test.content, string(b))
			_, err = r.Next()
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestSingleFileName(t *testing.T) {
	for input, expected := range map[string]string{
		"file.txt.catar":                        "file.txt",
		"/some/dir/file.caidx":                  "file",
		"no-extension":                          "no-extension",
		"https://host/path/file.caidx?token=ab": "file",
		"https://host":                          "file",
		"-":                                     "file",
		".catar":                                "file",
		"...catar":                              "file",
	} {
		require.Equal(t, expected, singleFileName(input), input)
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
