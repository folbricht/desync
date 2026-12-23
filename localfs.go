package desync

import (
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

// LocalFS uses the local filesystem for tar/untar operations.
type LocalFS struct {
	// Base directory
	Root string

	opts LocalFSOptions

	// Device the root is on, and how to find the device of anything else in
	// the tree. Used to stay on one filesystem with OneFileSystem. A function
	// to allow tests to simulate a tree that spans more than one.
	dev      uint64
	deviceOf func(os.FileInfo) (uint64, bool)

	once    sync.Once
	entries chan walkEntry
	sErr    error

	// Writer side. All write/metadata operations are performed through an
	// os.Root handle which confines them to Root and refuses to follow any
	// symlink (planted by the archive itself) that would escape it.
	wonce    sync.Once
	wroot    *os.Root
	wErr     error
	rootReal string

	// Set when the archive is just a single file, symlink or device, without
	// a directory around it. That node is written to Root itself, so wroot and
	// rootReal refer to the parent directory of Root in that case.
	singleNode bool

	// Directories whose metadata (owner, xattrs, permissions and timestamps)
	// hasn't been applied yet because they may still be populated. Held in
	// the order they were created, i.e. a directory is always preceded by its
	// parent.
	pending []NodeDirectory
}

// LocalFSOptions influence the behavior of the filesystem when reading from or writing to it.
type LocalFSOptions struct {
	// Only used when reading from the filesystem. Will only return
	// files from the same device as the first read operation.
	OneFileSystem bool

	// When writing files, use the current owner and don't try to apply the original owner.
	NoSameOwner bool

	// Ignore the incoming permissions when writing files. Use the current default instead.
	NoSamePermissions bool

	// Don't apply the extended attributes from the archive when writing files.
	// Without this, an archive carrying attributes cannot be extracted onto a
	// filesystem that has no support for them, which is the right default: the
	// alternative is writing files that silently lack what the archive said
	// they should have.
	NoSameXattrs bool

	// Reads all timestamps as zero. Used in tar operations to avoid unnecessary changes.
	NoTime bool
}

var _ FilesystemWriter = &LocalFS{}
var _ FilesystemReader = &LocalFS{}
var _ FilesystemFinalizer = &LocalFS{}

// writeRoot lazily creates the extraction root directory and opens an os.Root
// handle anchored to it. Every write/metadata operation goes through the
// returned handle so that no path component (including symlinks created earlier
// by the same archive) can be used to escape Root. The handle is opened only
// once; the result (or error) is cached for the lifetime of the LocalFS.
func (fs *LocalFS) writeRoot() (*os.Root, error) {
	fs.wonce.Do(func() {
		fs.openWriteRoot(fs.Root)
	})
	return fs.wroot, fs.wErr
}

// openWriteRoot creates dir if necessary and makes it the directory all write
// operations are confined to. Only to be called through wonce.
func (fs *LocalFS) openWriteRoot(dir string) {
	if err := os.MkdirAll(dir, 0777); err != nil {
		fs.wErr = err
		return
	}
	// Resolved real path of the root, used for the rare symlink/device
	// xattr fallback that has no fd-based equivalent.
	if real, err := filepath.EvalSymlinks(dir); err == nil {
		fs.rootReal = real
	} else {
		fs.rootReal = dir
	}
	fs.wroot, fs.wErr = os.OpenRoot(dir)
}

// treeRoot returns the handle to write an entry of a directory tree with. The
// handle isn't confined to Root after a single node, so nothing else can be
// allowed to use it then.
func (fs *LocalFS) treeRoot(name string) (*os.Root, error) {
	if fs.singleNode {
		return nil, InvalidFormat{Msg: fmt.Sprintf("entry %q is not in a directory", name)}
	}
	return fs.writeRoot()
}

// singleNodeRoot opens the parent directory of Root, for an archive that consists
// of a single file, symlink or device. Such a node is called "." and takes the
// place of Root. Returns the handle and the name of Root relative to it.
func (fs *LocalFS) singleNodeRoot() (*os.Root, string, error) {
	target := fs.Root
	for len(target) > 0 && os.IsPathSeparator(target[len(target)-1]) {
		target = target[:len(target)-1]
	}
	// The parent is used as it is. Cleaning the path would remove ".." elements
	// along with what's in front of them, which is wrong if that's a symlink.
	dir, name := filepath.Split(target)
	switch name {
	case "", ".", "..":
		return nil, "", fmt.Errorf("%q can't be replaced with a file, the archive doesn't contain a directory", fs.Root)
	}
	if dir == "" {
		dir = "."
	}

	// Has to be the first and only node, Root is a directory otherwise
	first := false
	fs.wonce.Do(func() {
		first = true
		fs.singleNode = true
		fs.openWriteRoot(dir)
	})
	if !first {
		return nil, "", InvalidFormat{Msg: "more than one root entry in archive"}
	}
	return fs.wroot, name, fs.wErr
}

// createSingleNode writes the only node of an archive that has no directory. The
// create function is given a temporary name in the parent directory of Root. That
// is renamed once complete, so what's been at Root is kept if there's a failure.
func (fs *LocalFS) createSingleNode(create func(r *os.Root, name string) error) error {
	r, name, err := fs.singleNodeRoot()
	if err != nil {
		return err
	}

	// This is the target given by the user, not something from an earlier
	// extraction. Only replace what can reasonably be meant to be replaced.
	info, err := r.Lstat(name)
	if err == nil && info.Mode()&os.ModeSymlink != 0 {
		// Replaced, unless it leads to something special like /dev/stdout does.
		// One that leads nowhere is fine.
		if t, err := os.Stat(fs.Root); err == nil && !t.IsDir() {
			info = t
		}
	}
	// Renaming replaces an existing file, but not a directory. And not a read-only
	// file on Windows, while that can be removed.
	remove := err == nil && (info.IsDir() || runtime.GOOS == "windows")
	switch {
	case os.IsNotExist(err):
	case err != nil:
		return fmt.Errorf("%s: %w", fs.Root, err)
	case info.IsDir():
		// Removing it would fail if there's anything in it, but that is only
		// done at the end. Find out before extracting everything.
		if d, err := r.Open(name); err == nil {
			names, _ := d.Readdirnames(1)
			_ = d.Close()
			if len(names) > 0 {
				return fmt.Errorf("%s exists and is a directory that is not empty", fs.Root)
			}
		}
	case info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0:
	default:
		return fmt.Errorf("%s exists and is not a regular file", fs.Root)
	}

	tmp := ".tmp-untar" + rand.Text()
	if err := create(r, tmp); err != nil {
		_ = r.Remove(tmp)
		return err
	}
	if remove {
		if err := r.Remove(name); err != nil {
			_ = r.Remove(tmp)
			return fmt.Errorf("%s: %w", fs.Root, err)
		}
	}
	if err := r.Rename(tmp, name); err != nil {
		_ = r.Remove(tmp)
		return fmt.Errorf("%s: %w", fs.Root, err)
	}
	return nil
}

// Close applies any outstanding directory metadata on a best-effort basis and
// releases the os.Root handle used for writing. It is safe to call even if no
// write operation was ever performed. On a successful untar the metadata has
// normally been applied by Finalize() already.
func (fs *LocalFS) Close() error {
	err := fs.Finalize()
	if fs.wroot != nil {
		if cerr := fs.wroot.Close(); err == nil {
			err = cerr
		}
	}
	return err
}

// Finalize applies the deferred metadata of all directories that are still
// pending, deepest first. It's called at the end of an untar operation, once
// no further entries can be written. Safe to call more than once.
func (fs *LocalFS) Finalize() error {
	var err error
	for _, n := range slices.Backward(fs.pending) {
		if e := fs.applyDirMetadata(n); e != nil && err == nil {
			err = e
		}
	}
	fs.pending = nil
	return err
}

// contains reports whether name refers to something inside the directory dir.
// Both are clean slash-separated paths relative to the extraction root, with
// "." being the root itself.
func contains(dir, name string) bool {
	return dir == "." || strings.HasPrefix(name, dir+"/")
}

// completeDirs applies the deferred metadata of every pending directory that
// doesn't contain name, deepest first. Those directories are complete since
// entries arrive depth-first.
func (fs *LocalFS) completeDirs(name string) error {
	for len(fs.pending) > 0 {
		n := fs.pending[len(fs.pending)-1]
		if contains(n.Name, name) {
			return nil
		}
		// Only drop it once it's done, so a failure here can still be retried
		// by the best-effort Finalize() in Close().
		if err := fs.applyDirMetadata(n); err != nil {
			return err
		}
		fs.pending = fs.pending[:len(fs.pending)-1]
	}
	return nil
}

// applyDirMetadata sets owner, xattrs, permissions and timestamps of a
// directory that has been fully populated.
func (fs *LocalFS) applyDirMetadata(n NodeDirectory) error {
	r, err := fs.writeRoot()
	if err != nil {
		return err
	}
	if err := fs.SetDirPermissions(n); err != nil {
		return err
	}
	// Use Equal() rather than ==, which also compares the monotonic reading
	// and the location and would miss an epoch mtime in a different location.
	if n.MTime.Equal(time.Unix(0, 0)) {
		return nil
	}
	return r.Chtimes(n.Name, n.MTime, n.MTime)
}

func (fs *LocalFS) CreateDir(n NodeDirectory) error {
	r, err := fs.treeRoot(n.Name)
	if err != nil {
		return err
	}

	// Everything that isn't an ancestor of this new directory is complete now.
	if err := fs.completeDirs(n.Name); err != nil {
		return err
	}

	// Let's see if there is a dir with the same name already
	var (
		created  bool
		existing os.FileMode
	)
	if info, err := r.Lstat(n.Name); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s exists and is not a directory", n.Name)
		}
		existing = info.Mode().Perm()
	} else {
		// Stat error'ed out, presumably because the dir doesn't exist. Create it.
		// (n.Name == "." is the extraction root itself, which already exists.)
		// The mode from the archive is the upper bound of what the directory
		// gets here, so its contents are never written into a directory more
		// permissive than the archive says. The exact mode, including any
		// setuid/setgid/sticky bits, is applied by prepareDirWrite below and
		// again by applyDirMetadata once the directory is complete.
		mode := os.FileMode(0777)
		if !fs.opts.NoSamePermissions {
			mode = n.Mode.Perm() | 0700
		}
		if err := r.Mkdir(n.Name, mode); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
		created = true
	}

	fs.prepareDirWrite(r, n, existing, created)

	// The remaining metadata is applied once the directory is complete. Doing
	// it now would not only prevent writing into a read-only directory, it'd
	// also see the timestamps overwritten by those very writes.
	fs.pending = append(fs.pending, n)
	return nil
}

func (fs *LocalFS) CreateFile(n NodeFile) error {
	if n.Name == "." {
		return fs.createSingleNode(func(r *os.Root, name string) error {
			n.Name = name
			return fs.writeFile(r, n)
		})
	}

	r, err := fs.treeRoot(n.Name)
	if err != nil {
		return err
	}

	if err := fs.completeDirs(n.Name); err != nil {
		return err
	}

	if err := r.RemoveAll(n.Name); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("%s: %w", n.Name, err)
	}
	return fs.writeFile(r, n)
}

// writeFile creates a file, which must not exist yet, with its content and metadata.
func (fs *LocalFS) writeFile(r *os.Root, n NodeFile) error {
	// The mode from the archive is applied last. Don't let anyone else open the
	// file before that, it may not be meant for them.
	mode := os.FileMode(0600)
	if fs.opts.NoSamePermissions {
		mode = 0666
	}
	f, err := r.OpenFile(n.Name, os.O_CREATE|os.O_WRONLY|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("%s: %w", n.Name, err)
	}
	defer f.Close()
	if _, err = io.Copy(f, n.Data); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}

	if err := fs.SetFilePermissions(n); err != nil {
		return err
	}

	if n.MTime.Equal(time.Unix(0, 0)) {
		return nil
	}
	return r.Chtimes(n.Name, n.MTime, n.MTime)
}

func (fs *LocalFS) CreateSymlink(n NodeSymlink) error {
	if n.Name == "." {
		return fs.createSingleNode(func(r *os.Root, name string) error {
			n.Name = name
			return fs.writeSymlink(r, n)
		})
	}

	r, err := fs.treeRoot(n.Name)
	if err != nil {
		return err
	}

	if err := fs.completeDirs(n.Name); err != nil {
		return err
	}

	if err := r.Remove(n.Name); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("%s: %w", n.Name, err)
	}
	return fs.writeSymlink(r, n)
}

// writeSymlink creates a symlink, which must not exist yet, with its metadata.
func (fs *LocalFS) writeSymlink(r *os.Root, n NodeSymlink) error {
	// The target is stored verbatim (an archive may legitimately contain
	// absolute or relative symlinks, same as GNU tar/casync). It is never
	// followed during extraction: subsequent operations go through os.Root,
	// which refuses to traverse a symlink that escapes the root.
	if err := r.Symlink(n.Target, n.Name); err != nil {
		return fmt.Errorf("%s: %w", n.Name, err)
	}

	if err := fs.SetSymlinkPermissions(n); err != nil {
		return err
	}

	return nil
}

type walkEntry struct {
	path string
	info os.FileInfo
	err  error
}
