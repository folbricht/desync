//go:build !windows

package desync

import (
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLocalFSSingleNodeReplace goes through every type of single node and
// everything that can be at the target, with extractions that succeed and ones
// that fail. The target must have been replaced after a success, be unchanged
// after a failure, and nothing else may be left behind in either case.
func TestLocalFSSingleNodeReplace(t *testing.T) {
	mknod := func(t *testing.T, name string) {
		if os.Geteuid() != 0 || runtime.GOOS == "dragonfly" {
			t.Skip("creating device nodes requires root, and support for device numbers")
		}
		fs := NewLocalFS(filepath.Dir(name), LocalFSOptions{NoSameOwner: true})
		defer fs.Close()
		require.NoError(t, fs.CreateDevice(NodeDevice{Name: filepath.Base(name), Mode: os.ModeDevice | os.ModeCharDevice | 0600, Major: 1, Minor: 3}))
	}
	socket := func(t *testing.T, name string) {
		l, err := net.Listen("unix", name)
		require.NoError(t, err)
		t.Cleanup(func() { _ = l.Close() })
	}

	const all, files, symlinks, devices, none = "all", "file", "symlink", "device", "none"
	targets := []struct {
		name       string
		replacedBy string
		create     func(t *testing.T, target, other string)
	}{
		{"nothing", all, func(t *testing.T, target, other string) {}},
		{"file", files, func(t *testing.T, target, other string) {
			require.NoError(t, os.WriteFile(target, []byte("old"), 0644))
		}},
		{"read-only file", files, func(t *testing.T, target, other string) {
			require.NoError(t, os.WriteFile(target, []byte("old"), 0444))
		}},
		{"empty dir", all, func(t *testing.T, target, other string) {
			require.NoError(t, os.Mkdir(target, 0755))
		}},
		{"populated dir", none, func(t *testing.T, target, other string) {
			require.NoError(t, os.MkdirAll(filepath.Join(target, "sub"), 0755))
		}},
		{"socket", none, func(t *testing.T, target, other string) { socket(t, target) }},
		{"device", devices, func(t *testing.T, target, other string) { mknod(t, target) }},
		{"symlink to nothing", symlinks, func(t *testing.T, target, other string) {
			require.NoError(t, os.Symlink(other, target))
		}},
		{"symlink to file", symlinks, func(t *testing.T, target, other string) {
			require.NoError(t, os.WriteFile(other, []byte("old"), 0644))
			require.NoError(t, os.Symlink(other, target))
		}},
		{"symlink to populated dir", symlinks, func(t *testing.T, target, other string) {
			require.NoError(t, os.MkdirAll(filepath.Join(other, "sub"), 0755))
			require.NoError(t, os.Symlink(other, target))
		}},
		{"symlink to socket", symlinks, func(t *testing.T, target, other string) {
			socket(t, other)
			require.NoError(t, os.Symlink(other, target))
		}},
		{"symlink to device", symlinks, func(t *testing.T, target, other string) {
			mknod(t, other)
			require.NoError(t, os.Symlink(other, target))
		}},
	}

	nodes := []struct {
		name   string
		typ    os.FileMode
		create func(fs *LocalFS, fail bool) error
	}{
		{"file", 0, func(fs *LocalFS, fail bool) error {
			n := NodeFile{Name: ".", Mode: 0640, Data: strings.NewReader("new")}
			if fail {
				n.Data = failingReader{}
			}
			return fs.CreateFile(n)
		}},
		{"symlink", os.ModeSymlink, func(fs *LocalFS, fail bool) error {
			n := NodeSymlink{Name: ".", Target: "new"}
			if fail {
				n.Target = strings.Repeat("x", 1<<17) // Too long
			}
			return fs.CreateSymlink(n)
		}},
		{"device", os.ModeDevice | os.ModeCharDevice, func(fs *LocalFS, fail bool) error {
			n := NodeDevice{Name: ".", Mode: os.ModeDevice | os.ModeCharDevice | 0640, Major: 1, Minor: 5}
			if fail {
				n.Major = 1 << 40 // Out of range
			}
			return fs.CreateDevice(n)
		}},
	}

	for _, node := range nodes {
		for _, target := range targets {
			for i := range 4 {
				fail, suffix := i&1 != 0, strings.Repeat("/", i>>1)
				name := node.name + " over " + target.name + suffix
				if fail {
					name += " failing"
				}
				t.Run(name, func(t *testing.T) {
					if node.name == "device" && !fail && (os.Geteuid() != 0 || runtime.GOOS == "dragonfly") {
						t.Skip("creating device nodes requires root, and support for device numbers")
					}
					// Paths of sockets have a short limit that t.TempDir() can exceed
					dir, err := os.MkdirTemp("", "")
					require.NoError(t, err)
					defer func() { _ = os.RemoveAll(dir) }()
					parent, root := filepath.Join(dir, "p"), filepath.Join(dir, "p", "out")
					require.NoError(t, os.Mkdir(parent, 0755))
					target.create(t, root, filepath.Join(dir, "other"))
					entries := func() []string {
						var names []string
						list, err := os.ReadDir(parent)
						require.NoError(t, err)
						for _, e := range list {
							names = append(names, e.Name())
						}
						return names
					}
					before, namesBefore := lstat(t, root), entries()
					otherBefore := lstat(t, filepath.Join(dir, "other"))

					// A separator at the end makes no difference
					fs := NewLocalFS(root+suffix, LocalFSOptions{NoSameOwner: true})
					err = node.create(fs, fail)
					require.NoError(t, fs.Close())

					// What a symlink leads to is never touched
					otherAfter := lstat(t, filepath.Join(dir, "other"))
					assert.True(t, sameFile(otherBefore, otherAfter))

					after := lstat(t, root)
					replace := target.replacedBy == all || target.replacedBy == node.name
					if fail || !replace {
						require.Error(t, err)
						assert.True(t, sameFile(before, after), "target changed")
						assert.Equal(t, namesBefore, entries())
						return
					}
					require.NoError(t, err)
					require.NotNil(t, after)
					assert.Equal(t, node.typ, after.Mode().Type())
					assert.Equal(t, []string{"out"}, entries())
				})
			}
		}
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, os.ErrInvalid }

// lstat returns nil if there is nothing with that name.
func lstat(t *testing.T, name string) os.FileInfo {
	t.Helper()
	info, err := os.Lstat(name)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	return info
}

func sameFile(a, b os.FileInfo) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return os.SameFile(a, b) && a.Mode() == b.Mode() && a.Size() == b.Size()
}
