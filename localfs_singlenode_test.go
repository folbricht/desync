package desync

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// untarSingle extracts an archive to target, as the untar command does.
func untarSingle(b []byte, target string) error {
	fs := NewLocalFS(target, LocalFSOptions{NoSameOwner: true})
	err := UnTar(context.Background(), bytes.NewReader(b), fs)
	if cerr := fs.Close(); err == nil {
		err = cerr
	}
	return err
}

// TestLocalFSSingleFile confirms that an archive made from a file rather than a
// directory is extracted to a file.
func TestLocalFSSingleFile(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	mtime := time.Unix(1500000000, 0)
	require.NoError(t, os.WriteFile(src, []byte("hello"), 0600))
	require.NoError(t, os.Chtimes(src, mtime, mtime))

	var b bytes.Buffer
	require.NoError(t, Tar(context.Background(), &b, NewLocalFS(src, LocalFSOptions{})))

	for name, prepare := range map[string]func(target string) error{
		"new":            func(string) error { return nil },
		"existing file":  func(target string) error { return os.WriteFile(target, []byte("previous"), 0644) },
		"read-only file": func(target string) error { return os.WriteFile(target, []byte("previous"), 0444) },
		"empty dir":      func(target string) error { return os.Mkdir(target, 0755) },
		"missing parent": func(target string) error { return os.Remove(filepath.Dir(target)) },
	} {
		t.Run(name, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "parent", "out")
			require.NoError(t, os.Mkdir(filepath.Dir(target), 0755))
			require.NoError(t, prepare(target))
			require.NoError(t, untarSingle(b.Bytes(), target))

			content, err := os.ReadFile(target)
			require.NoError(t, err)
			assert.Equal(t, "hello", string(content))
			info, err := os.Lstat(target)
			require.NoError(t, err)
			assert.True(t, info.ModTime().Equal(mtime))
			if runtime.GOOS != "windows" {
				assert.Equal(t, os.FileMode(0600), info.Mode())
			}
		})
	}

	t.Run("relative target", func(t *testing.T) {
		t.Chdir(t.TempDir())
		require.NoError(t, untarSingle(b.Bytes(), "out"))
		assert.FileExists(t, "out")
	})

	// Unlike an entry in a tree, this must not replace a directory with content
	t.Run("populated dir", func(t *testing.T) {
		target := t.TempDir()
		keep := filepath.Join(target, "keep")
		require.NoError(t, os.WriteFile(keep, nil, 0644))
		require.Error(t, untarSingle(b.Bytes(), target))
		assert.FileExists(t, keep)
	})
}

// TestLocalFSSingleSymlink confirms that an archive of just a symlink is
// extracted to a symlink, replacing one that exists rather than following it.
func TestLocalFSSingleSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("creating symlinks needs privileges on Windows")
	}
	dir := t.TempDir()
	src, target := filepath.Join(dir, "src"), filepath.Join(dir, "out")
	require.NoError(t, os.Symlink("some/where", src))
	require.NoError(t, os.Symlink(t.TempDir(), target))

	var b bytes.Buffer
	require.NoError(t, Tar(context.Background(), &b, NewLocalFS(src, LocalFSOptions{})))
	require.NoError(t, untarSingle(b.Bytes(), target))

	got, err := os.Readlink(target)
	require.NoError(t, err)
	assert.Equal(t, "some/where", got)
}

// TestLocalFSSingleFileEscape confirms that nothing can be written next to the
// target by adding more entries to an archive of a single file, and that the
// root directory can't be replaced by a file.
func TestLocalFSSingleFileEscape(t *testing.T) {
	const dir, file = os.ModeDir | 0755, os.FileMode(0644)
	link := FormatSymlink{FormatHeader: FormatHeader{16 + 2, CaFormatSymlink}, Target: "x"}
	for name, elements := range map[string][]any{
		"file":           {file, FormatPayload{}, FormatFilename{Name: "evil"}, file, FormatPayload{}},
		"symlink":        {file, FormatPayload{}, FormatFilename{Name: "evil"}, os.ModeSymlink | 0777, link},
		"directory":      {file, FormatPayload{}, FormatFilename{Name: "evil"}, dir, FormatGoodbye{}},
		"second root":    {file, FormatPayload{}, file, FormatPayload{}},
		"root directory": {file, FormatPayload{}, dir, FormatGoodbye{}},
	} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			err := untarSingle(encodeArchive(t, elements...), filepath.Join(parent, "out"))
			require.ErrorAs(t, err, &InvalidFormat{})

			entries, err := os.ReadDir(parent)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, "out", entries[0].Name())
		})
	}

	// The decoder doesn't return a file for the root once there's a directory
	target := t.TempDir()
	tree := NewLocalFS(target, LocalFSOptions{NoSameOwner: true})
	defer tree.Close()
	require.NoError(t, tree.CreateDir(NodeDirectory{Name: ".", Mode: dir}))
	require.ErrorAs(t, tree.CreateFile(NodeFile{Name: ".", Mode: file, Data: strings.NewReader("x")}), &InvalidFormat{})
	require.DirExists(t, target)

	// Devices need privileges to create, but this fails before it gets there
	if runtime.GOOS != "windows" {
		fs := NewLocalFS(filepath.Join(t.TempDir(), "out"), LocalFSOptions{NoSameOwner: true})
		defer fs.Close()
		require.NoError(t, fs.CreateFile(NodeFile{Name: ".", Mode: 0644, Data: strings.NewReader("x")}))
		require.ErrorAs(t, fs.CreateDevice(NodeDevice{Name: "evil"}), &InvalidFormat{})
	}
}

// TestLocalFSSingleFileTarget confirms that the target of a single file is where
// the path leads, and that only things that can be meant to are replaced.
func TestLocalFSSingleFileTarget(t *testing.T) {
	b := encodeArchive(t, os.FileMode(0644), FormatPayload{})

	for _, target := range []string{"", ".", "..", "./", "sub/..", "/"} {
		t.Run("invalid "+target, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "dir")
			require.NoError(t, os.Mkdir(dir, 0755))
			t.Chdir(dir)
			require.Error(t, untarSingle(b, target))
			require.DirExists(t, dir)
		})
	}

	if runtime.GOOS == "windows" {
		return
	}

	t.Run("parent of symlink", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "a", "b"), 0755))
		require.NoError(t, os.Symlink("a/b", filepath.Join(dir, "link")))
		require.NoError(t, untarSingle(b, dir+"/link/../out"))
		require.FileExists(t, filepath.Join(dir, "a", "out"))
		require.NoFileExists(t, filepath.Join(dir, "out"))
	})

	t.Run("special file", func(t *testing.T) {
		// Unix socket paths have a short limit, which t.TempDir() can exceed
		dir, err := os.MkdirTemp("", "")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(dir) }()
		sock, link := filepath.Join(dir, "sock"), filepath.Join(dir, "link")
		l, err := net.Listen("unix", sock)
		require.NoError(t, err)
		defer l.Close()
		require.NoError(t, os.Symlink("sock", link))

		symlink := encodeArchive(t, os.ModeSymlink|0777,
			FormatSymlink{FormatHeader: FormatHeader{16 + 2, CaFormatSymlink}, Target: "x"})
		for _, archive := range [][]byte{b, symlink} {
			require.Error(t, untarSingle(archive, sock))
			require.Error(t, untarSingle(archive, link))
		}
		info, err := os.Lstat(sock)
		require.NoError(t, err)
		require.NotZero(t, info.Mode()&os.ModeSocket)
		info, err = os.Lstat(link)
		require.NoError(t, err)
		require.NotZero(t, info.Mode()&os.ModeSymlink)
	})
}

// TestLocalFSSingleFileFailure confirms that a file is kept if what is meant to
// replace it can't be extracted, with nothing else left behind.
func TestLocalFSSingleFileFailure(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "out")
	require.NoError(t, os.WriteFile(target, []byte("previous"), 0644))

	b := encodeArchive(t, os.FileMode(0644), FormatPayload{})
	require.Error(t, untarSingle(b[:len(b)-2], target))

	content, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "previous", string(content))

	// Same for an empty directory
	require.NoError(t, os.Remove(target))
	require.NoError(t, os.Mkdir(target, 0755))
	require.Error(t, untarSingle(b[:len(b)-2], target))
	require.DirExists(t, target)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

// modeReader records the permissions of the only file in a directory when read.
type modeReader struct {
	dir   string
	modes []os.FileMode
}

func (r *modeReader) Read([]byte) (int, error) {
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			return 0, err
		}
		r.modes = append(r.modes, info.Mode())
	}
	return 0, io.EOF
}

// TestLocalFSFilePrivateWhileWriting confirms that nobody else can open a file
// before it has the permissions from the archive.
func TestLocalFSFilePrivateWhileWriting(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no permissions on Windows")
	}
	for name, node := range map[string]string{"single": ".", "tree": "file"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			root := dir
			if node == "." {
				root = filepath.Join(dir, "file")
			}
			fs := NewLocalFS(root, LocalFSOptions{NoSameOwner: true})
			defer fs.Close()
			r := &modeReader{dir: dir}
			require.NoError(t, fs.CreateFile(NodeFile{Name: node, Mode: 0640, Data: r}))
			require.Equal(t, []os.FileMode{0600}, r.modes)
			info, err := os.Lstat(filepath.Join(dir, "file"))
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0640), info.Mode())
		})
	}
}
