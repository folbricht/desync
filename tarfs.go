package desync

import (
	gnutar "archive/tar"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

// paxSchilyXattr is the PAX-record key prefix GNU tar / star (and casync) use
// for extended attributes. It matches the prefix archive/tar uses internally
// for the deprecated Header.Xattrs field, so storing xattrs via PAXRecords
// directly keeps the tar wire format byte-for-byte unchanged.
const paxSchilyXattr = "SCHILY.xattr."

// xattrsToPAXRecords converts a set of extended attributes into the PAX
// records archive/tar writes them as. Returns nil when there are none so the
// header stays in the same (non-PAX) format as before.
func xattrsToPAXRecords(x Xattrs) map[string]string {
	if len(x) == 0 {
		return nil
	}
	r := make(map[string]string, len(x))
	for k, v := range x {
		r[paxSchilyXattr+k] = v
	}
	return r
}

// paxRecordsToXattrs extracts extended attributes from PAX records, mirroring
// how archive/tar populates the deprecated Header.Xattrs field on read. The
// map is allocated lazily so the result is nil when no xattrs are present.
func paxRecordsToXattrs(r map[string]string) map[string]string {
	var x map[string]string
	for k, v := range r {
		if name, ok := strings.CutPrefix(k, paxSchilyXattr); ok {
			if x == nil {
				x = make(map[string]string)
			}
			x[name] = v
		}
	}
	return x
}

// TarWriter uses a GNU tar archive for tar/untar operations of a catar archive.
type TarWriter struct {
	// RootName is the name given to the entry of a catar archive that consists
	// of just a file, symlink or device. Such an archive has no name for it, and
	// without one here it's written as ".", which tar can't extract.
	RootName string

	w      *gnutar.Writer
	format gnutar.Format
}

var _ FilesystemWriter = TarWriter{}

// NewTarFS initializes a new instance of a GNU tar archive that can be used
// for catar archive tar/untar operations.
func NewTarWriter(w io.Writer) TarWriter {
	return TarWriter{w: gnutar.NewWriter(w), format: gnutar.FormatGNU}
}

// formatFor returns the format of the header for an entry with the given
// xattrs. The GNU format doesn't support them, those entries use PAX headers
// which can be mixed with others in the same archive.
func (fs TarWriter) formatFor(x Xattrs) gnutar.Format {
	if len(x) > 0 {
		return gnutar.FormatPAX
	}
	return fs.format
}

// nodeName returns the name in the tar archive for anything but a directory.
func (fs TarWriter) nodeName(name string) string {
	if name == "." && fs.RootName != "" {
		return fs.RootName
	}
	return name
}

// tarMode returns the permission, setuid, setgid and sticky bits as used in tar
// headers. Other bits of os.FileMode have no meaning there and don't fit into
// the mode field of PAX headers.
func tarMode(mode os.FileMode) int64 {
	return int64(FilemodeToStatMode(mode) & 07777)
}

func (fs TarWriter) CreateDir(n NodeDirectory) error {
	hdr := &gnutar.Header{
		Typeflag:   gnutar.TypeDir,
		Name:       n.Name,
		Uid:        n.UID,
		Gid:        n.GID,
		Mode:       tarMode(n.Mode),
		ModTime:    n.MTime,
		PAXRecords: xattrsToPAXRecords(n.Xattrs),
		Format:     fs.formatFor(n.Xattrs),
	}
	return fs.w.WriteHeader(hdr)
}

func (fs TarWriter) CreateFile(n NodeFile) error {
	hdr := &gnutar.Header{
		Typeflag:   gnutar.TypeReg,
		Name:       fs.nodeName(n.Name),
		Uid:        n.UID,
		Gid:        n.GID,
		Mode:       tarMode(n.Mode),
		ModTime:    n.MTime,
		Size:       int64(n.Size),
		PAXRecords: xattrsToPAXRecords(n.Xattrs),
		Format:     fs.formatFor(n.Xattrs),
	}
	if err := fs.w.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := io.Copy(fs.w, n.Data)
	return err
}

func (fs TarWriter) CreateSymlink(n NodeSymlink) error {
	hdr := &gnutar.Header{
		Typeflag:   gnutar.TypeSymlink,
		Linkname:   n.Target,
		Name:       fs.nodeName(n.Name),
		Uid:        n.UID,
		Gid:        n.GID,
		Mode:       tarMode(n.Mode),
		ModTime:    n.MTime,
		PAXRecords: xattrsToPAXRecords(n.Xattrs),
		Format:     fs.formatFor(n.Xattrs),
	}
	return fs.w.WriteHeader(hdr)
}

func (fs TarWriter) CreateDevice(n NodeDevice) error {
	var typ byte = gnutar.TypeBlock
	if n.Mode&os.ModeCharDevice != 0 {
		typ = gnutar.TypeChar
	}
	hdr := &gnutar.Header{
		Typeflag:   typ,
		Name:       fs.nodeName(n.Name),
		Uid:        n.UID,
		Gid:        n.GID,
		Mode:       tarMode(n.Mode),
		ModTime:    n.MTime,
		PAXRecords: xattrsToPAXRecords(n.Xattrs),
		Devmajor:   int64(n.Major),
		Devminor:   int64(n.Minor),
		Format:     fs.formatFor(n.Xattrs),
	}
	return fs.w.WriteHeader(hdr)
}

func (fs TarWriter) Close() error {
	return fs.w.Close()
}

// TarReader uses a GNU tar archive as source for a tar operation (to produce
// a catar).
type TarReader struct {
	r    *gnutar.Reader
	root *File
}

type TarReaderOptions struct {
	AddRoot bool
}

var _ FilesystemReader = &TarReader{}

// NewTarFS initializes a new instance of a GNU tar archive that can be used
// for catar archive tar/untar operations.
func NewTarReader(r io.Reader, opts TarReaderOptions) *TarReader {
	var root *File
	if opts.AddRoot {
		root = &File{
			Name: ".",
			Path: ".",
			Mode: os.ModeDir | 0755,
		}
	}
	return &TarReader{
		r:    gnutar.NewReader(r),
		root: root,
	}
}

// Next returns the next filesystem entry or io.EOF when done. The caller is responsible
// for closing the returned File object.
func (fs *TarReader) Next() (f *File, err error) {
	if fs.root != nil {
		f = fs.root
		fs.root = nil
		return f, nil
	}

	h, err := fs.r.Next()
	if err != nil {
		return nil, err
	}

	// A hard link has no content of its own and would become an empty file
	if h.Typeflag == gnutar.TypeLink {
		return nil, fmt.Errorf("'%s' is a hard link to '%s' which is not supported, dereference hard links in the tar input", h.Name, h.Linkname)
	}

	info := h.FileInfo()

	f = &File{
		Name:       info.Name(),
		Path:       path.Clean(h.Name),
		Mode:       info.Mode(),
		ModTime:    info.ModTime(),
		Size:       uint64(info.Size()),
		LinkTarget: h.Linkname,
		Uid:        h.Uid,
		Gid:        h.Gid,
		Xattrs:     paxRecordsToXattrs(h.PAXRecords),
		DevMajor:   uint64(h.Devmajor),
		DevMinor:   uint64(h.Devminor),
		Data:       io.NopCloser(fs.r),
	}

	return f, nil
}
