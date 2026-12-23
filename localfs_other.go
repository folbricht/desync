//go:build !windows

package desync

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"time"

	"github.com/pkg/xattr"
	"golang.org/x/sys/unix"
)

// NewLocalFS initializes a new instance of a local filesystem that
// can be used for tar/untar operations.
func NewLocalFS(root string, opts LocalFSOptions) *LocalFS {
	return &LocalFS{
		Root:     root,
		opts:     opts,
		entries:  make(chan walkEntry),
		deviceOf: deviceOf,
	}
}

// skipXattrs reports whether a node has any extended attributes worth applying,
// and refuses to carry on quietly where the platform has no support for them at
// all. pkg/xattr compiles in stubs that report success and do nothing on those
// platforms - OpenBSD and DragonFly today - so without this check an archive's
// attributes would be dropped without a word. Callers who don't want them can
// say so with NoSameXattrs.
func (fs *LocalFS) skipXattrs(name string, xattrs Xattrs) (bool, error) {
	if len(xattrs) == 0 || fs.opts.NoSameXattrs {
		return true, nil
	}
	if !xattr.XATTR_SUPPORTED {
		return false, fmt.Errorf("%s: extended attributes are not supported on this platform", name)
	}
	return false, nil
}

// xattrWriteError names the filesystem as the reason an attribute couldn't be
// written, since the bare errno for it reads only "operation not supported".
// Worded to match the platform-level case in skipXattrs.
func xattrWriteError(name string, err error) error {
	if xattrUnsupported(err) {
		return fmt.Errorf("%s: extended attributes are not supported by this filesystem: %w", name, err)
	}
	return fmt.Errorf("%s: %w", name, err)
}

// setXattrs applies extended attributes to a directory using
// an fd opened through the root handle, so that no symlink in the path can be
// followed.
func (fs *LocalFS) setXattrs(r *os.Root, name string, xattrs Xattrs) error {
	if skip, err := fs.skipXattrs(name, xattrs); skip || err != nil {
		return err
	}
	f, err := r.Open(name)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	defer f.Close()
	return setFileXattrs(f, name, xattrs)
}

// setFileXattrs applies extended attributes to an open file or directory.
func setFileXattrs(f *os.File, name string, xattrs Xattrs) error {
	for key, value := range xattrs {
		if err := xattr.FSet(f, key, []byte(value)); err != nil {
			return xattrWriteError(name, err)
		}
	}
	return nil
}

// setXattrsNoFollow applies extended attributes to a symlink or device node.
// There is no fd-based equivalent for these, so a path under the resolved real
// root is used. All intermediate components were created by us through the
// root handle and are therefore confined to it.
func (fs *LocalFS) setXattrsNoFollow(name string, xattrs Xattrs) error {
	if skip, err := fs.skipXattrs(name, xattrs); skip || err != nil {
		return err
	}
	dst := filepath.Join(fs.rootReal, name)
	for key, value := range xattrs {
		if err := xattr.LSet(dst, key, []byte(value)); err != nil {
			return xattrWriteError(name, err)
		}
	}
	return nil
}

// prepareDirWrite gives us the permissions needed to populate a directory,
// which the mode in the archive may not include. GNU tar does the same. The
// mode from the archive is restored by applyDirMetadata() once the directory
// is complete. Best-effort, if it fails the write that needs the permissions
// reports the real error.
func (fs *LocalFS) prepareDirWrite(r *os.Root, n NodeDirectory, existing os.FileMode, created bool) {
	if fs.opts.NoSamePermissions {
		// Nothing to restore later, so only relax what has to be relaxed.
		// Newly created directories use the umask default and are writable.
		if !created && existing&0300 != 0300 {
			_ = r.Chmod(n.Name, existing|0700)
		}
		return
	}
	// Newly created directories are chmod'ed as well, both to undo a umask
	// that stripped the bits we need and to set the setuid/setgid/sticky bits
	// that mkdir doesn't apply. A setgid directory has to carry that bit while
	// its contents are created for them to inherit the group.
	if created || existing&0300 != 0300 {
		_ = r.Chmod(n.Name, n.Mode|0700)
	}
}

func (fs *LocalFS) SetDirPermissions(n NodeDirectory) error {
	r, err := fs.writeRoot()
	if err != nil {
		return err
	}

	// The dir exists now, fix the UID/GID if needed
	if !fs.opts.NoSameOwner {
		if err := r.Chown(n.Name, n.UID, n.GID); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
		if err := fs.setXattrs(r, n.Name, n.Xattrs); err != nil {
			return err
		}
	}
	if !fs.opts.NoSamePermissions {
		if err := r.Chmod(n.Name, n.Mode); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
	}

	return nil
}

func (fs *LocalFS) SetFilePermissions(n NodeFile) error {
	r, err := fs.writeRoot()
	if err != nil {
		return err
	}

	if !fs.opts.NoSameOwner {
		skip, err := fs.skipXattrs(n.Name, n.Xattrs)
		if err != nil {
			return err
		}
		// The attributes are set after the owner, since changing that drops file
		// capabilities. But the file has to be opened before, only its owner has
		// access at this point and even root may not have the capability to
		// ignore that.
		var f *os.File
		if !skip {
			if f, err = r.Open(n.Name); err != nil {
				return fmt.Errorf("%s: %w", n.Name, err)
			}
			defer f.Close()
		}
		if err := r.Chown(n.Name, n.UID, n.GID); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
		if !skip {
			if err := setFileXattrs(f, n.Name, n.Xattrs); err != nil {
				return err
			}
		}
	}
	if !fs.opts.NoSamePermissions {
		if err := r.Chmod(n.Name, n.Mode); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
	}

	return nil
}

func (fs *LocalFS) SetSymlinkPermissions(n NodeSymlink) error {
	r, err := fs.writeRoot()
	if err != nil {
		return err
	}

	// TODO: On Linux, the permissions of the link don't matter so we don't
	// set them here. But they do matter somewhat on Mac, so should probably
	// add some Mac-specific logic for that here.
	// fchmodat() with flag AT_SYMLINK_NOFOLLOW
	if !fs.opts.NoSameOwner {
		if err := r.Lchown(n.Name, n.UID, n.GID); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
		if err := fs.setXattrsNoFollow(n.Name, n.Xattrs); err != nil {
			return err
		}
	}

	return nil
}

// verifyDeviceNode reads back a device node just created and confirms it
// carries the major and minor it was asked for.
//
// mknod can report success and still not record the device number, and whether
// it does depends on the kernel and on the filesystem underneath rather than
// on the operating system alone. DragonFly stores NODEV, and NetBSD did the
// same through mknodat until desync stopped using it there. Neither is
// distinguishable from success without reading the node back, and a device
// node pointing at the wrong device is a worse outcome than an extraction that
// stops and says so.
func verifyDeviceNode(r *os.Root, n NodeDevice) error {
	fi, err := r.Lstat(n.Name)
	if err != nil {
		return fmt.Errorf("mknod %s: %w", n.Name, err)
	}
	sys, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("mknod %s: unsupported platform", n.Name)
	}
	// As in Next, both accessors mask the value, so sign-extending a signed
	// dev_t on the way in is harmless.
	major := uint64(unix.Major(uint64(sys.Rdev)))
	minor := uint64(unix.Minor(uint64(sys.Rdev)))
	if major != n.Major || minor != n.Minor {
		return fmt.Errorf("mknod %s: filesystem recorded device %d:%d, not %d:%d",
			n.Name, major, minor, n.Major, n.Minor)
	}
	return nil
}

func (fs *LocalFS) CreateDevice(n NodeDevice) error {
	if n.Name == "." {
		return fs.createSingleNode(os.ModeDevice, func(r *os.Root, name string) error {
			n.Name = name
			return fs.writeDevice(r, n)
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

	return fs.writeDevice(r, n)
}

// deviceMode returns the mode to create a device node with. As with files, the
// permissions from the archive are applied last.
func (fs *LocalFS) deviceMode(n NodeDevice) uint32 {
	mode := FilemodeToStatMode(n.Mode)
	if fs.opts.NoSamePermissions {
		return mode | 0666
	}
	return mode&^0777 | 0600
}

// writeDevice creates a device node, which must not exist yet, with its metadata.
func (fs *LocalFS) writeDevice(r *os.Root, n NodeDevice) error {
	// os.Root has no Mknod. createDeviceNode is implemented per platform but
	// always confines the operation to the extraction root.
	if err := fs.createDeviceNode(r, n); err != nil {
		return fmt.Errorf("mknod %s: %w", n.Name, err)
	}

	if err := verifyDeviceNode(r, n); err != nil {
		return err
	}

	if !fs.opts.NoSameOwner {
		if err := r.Chown(n.Name, n.UID, n.GID); err != nil {
			return fmt.Errorf("%s: %w", n.Name, err)
		}
		if err := fs.setXattrsNoFollow(n.Name, n.Xattrs); err != nil {
			return err
		}
	}
	if !fs.opts.NoSamePermissions {
		if err := r.Chmod(n.Name, n.Mode); err != nil {
			return fmt.Errorf("chmod %s: %w", n.Name, err)
		}
	}
	if n.MTime.Equal(time.Unix(0, 0)) {
		return nil
	}
	return r.Chtimes(n.Name, n.MTime, n.MTime)
}

// mkdev encodes a major/minor pair from a catar into a device number. The
// layout of dev_t differs between operating systems, so this defers to
// x/sys/unix rather than hard-coding one platform's encoding.
func mkdev(major, minor uint64) (uint64, error) {
	if major > math.MaxUint32 || minor > math.MaxUint32 {
		return 0, fmt.Errorf("device number %d:%d out of range", major, minor)
	}
	return unix.Mkdev(uint32(major), uint32(minor)), nil
}

// xattrUnsupported reports whether an extended attribute call failed because
// the filesystem has no support for them, rather than for a real reason. Where
// that support is per-filesystem rather than per-system - NetBSD has none on
// tmpfs, and the same is true of vfat on Linux - a tree walk would otherwise
// fail on its first entry, so a store with no xattrs to read is treated as a
// store with none rather than as an error.
//
// ENOTSUP and EOPNOTSUPP are the same value on Linux but not on the BSDs, so
// both are tested.
func xattrUnsupported(err error) bool {
	return errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOTSUP)
}

// Next returns the next filesystem entry or io.EOF when done. The caller is responsible
// for closing the returned File object.
func (fs *LocalFS) Next() (*File, error) {
	fs.once.Do(func() {
		fs.initForReading()
	})

	entry, ok := <-fs.entries
	if !ok {
		return nil, fs.sErr
	}
	if entry.err != nil {
		return nil, entry.err
	}

	var (
		uid, gid     int
		major, minor uint64
	)
	switch sys := entry.info.Sys().(type) {
	case *syscall.Stat_t:
		uid = int(sys.Uid)
		gid = int(sys.Gid)
		// As with mkdev, the split of dev_t into major/minor is
		// platform-specific. Both accessors mask the value, so the
		// sign-extension of the signed dev_t on Darwin is harmless.
		major = uint64(unix.Major(uint64(sys.Rdev)))
		minor = uint64(unix.Minor(uint64(sys.Rdev)))
	default:
		// Unreachable on every platform this file builds for, but a returned
		// error is what the write side does for the same assertion in
		// verifyDeviceNode, and a walk has somewhere to report to.
		return nil, fmt.Errorf("%s: unsupported platform", entry.path)
	}

	// Extract the Xattrs if any
	xa := make(map[string]string)
	keys, err := xattr.LList(entry.path)
	if err != nil && !xattrUnsupported(err) {
		return nil, err
	}
	for _, key := range keys {
		value, err := xattr.LGet(entry.path, key)
		if err != nil {
			return nil, err
		}
		xa[key] = string(value)
	}

	// If it's a file, open it and return a ReadCloser
	var r io.ReadCloser
	if entry.info.Mode().IsRegular() {
		data, err := os.Open(entry.path)
		if err != nil {
			return nil, err
		}
		r = data
	}

	// If this is a symlink we need to get the link target
	var linkTarget string
	if entry.info.Mode()&os.ModeSymlink != 0 {
		linkTarget, err = os.Readlink(entry.path)
		if err != nil {
			return nil, err
		}
	}

	mtime := entry.info.ModTime()
	if fs.opts.NoTime {
		mtime = time.Unix(0, 0)
	}

	f := &File{
		Name:       entry.info.Name(),
		Path:       path.Clean(entry.path),
		Mode:       entry.info.Mode(),
		ModTime:    mtime,
		Size:       uint64(entry.info.Size()),
		LinkTarget: linkTarget,
		Uid:        uid,
		Gid:        gid,
		Xattrs:     xa,
		DevMajor:   major,
		DevMinor:   minor,
		Data:       r,
	}

	return f, nil
}

// deviceOf returns the ID of the device a file is on.
func deviceOf(info os.FileInfo) (uint64, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	// Dev (and Rdev) elements of syscall.Stat_t are uint64 on Linux, but
	// int32 on MacOS. Cast it to uint64 everywhere.
	return uint64(st.Dev), true
}

func (fs *LocalFS) initForReading() {
	if fs.opts.OneFileSystem {
		if info, err := os.Lstat(fs.Root); err == nil {
			fs.dev, _ = fs.deviceOf(info)
		}
	}
	fs.startSerializer()
}

func (fs *LocalFS) startSerializer() {
	go func() {
		err := filepath.Walk(fs.Root, func(path string, info os.FileInfo, err error) error {
			// There is no info for an entry that couldn't be stat'ed, only the
			// error, which is passed on for Next() to return.
			if fs.dev != 0 && info != nil && info.IsDir() {
				// one-file-system is set. A directory on another filesystem
				// is left out along with everything in it. Leaving out just
				// the directory would have the walk carry on inside it, with
				// entries that have no place in the tree being read.
				if dev, ok := fs.deviceOf(info); ok && dev != fs.dev {
					return filepath.SkipDir
				}
			}
			fs.entries <- walkEntry{path, info, err}
			return nil
		})
		fs.sErr = err
		if err == nil {
			fs.sErr = io.EOF
		}
		close(fs.entries)
	}()
}
