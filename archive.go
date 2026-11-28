package desync

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/folbricht/desync/pkg/chunkers"
)

type Xattrs map[string]string

// NodeDirectory represents a directory in a catar archive
type NodeDirectory struct {
	Name   string
	UID    int
	GID    int
	Mode   os.FileMode
	MTime  time.Time
	Xattrs Xattrs
}

// NodeFile holds file permissions and data in a catar archive
type NodeFile struct {
	UID    int
	GID    int
	Mode   os.FileMode
	Name   string
	MTime  time.Time
	Xattrs Xattrs
	Size   uint64
	Data   io.Reader
}

// NodeSymlink holds symlink information in a catar archive
type NodeSymlink struct {
	Name   string
	UID    int
	GID    int
	Mode   os.FileMode
	MTime  time.Time
	Xattrs Xattrs
	Target string
}

// NodeDevice holds device information in a catar archive
type NodeDevice struct {
	Name   string
	UID    int
	GID    int
	Mode   os.FileMode
	Major  uint64
	Minor  uint64
	Xattrs Xattrs
	MTime  time.Time
}

// ArchiveDecoder is used to decode a catar archive.
type ArchiveDecoder struct {
	d    FormatDecoder
	dir  string
	last any

	// To tell the end of the archive from one that's been cut short
	depth   int  // number of directories that haven't ended
	started bool // true once there was a node
}

// NewArchiveDecoder initializes a decoder for a catar archive.
func NewArchiveDecoder(r io.Reader) ArchiveDecoder {
	return ArchiveDecoder{d: NewFormatDecoder(r), dir: "."}
}

// safeComponent validates a single path component as it appears in a catar
// FormatFilename element. casync filenames are always a single, non-empty
// path component. Anything else (empty, ".", "..", containing a path
// separator, or absolute) is rejected so that a crafted archive cannot place
// or traverse entries outside the extraction root - this catches the
// embedded-slash trick (e.g. "evil/passwd") regardless of the writer in use.
func safeComponent(name string) error {
	switch name {
	case "", ".", "..":
		return InvalidFormat{Msg: fmt.Sprintf("invalid filename %q in archive", name)}
	}
	if strings.ContainsRune(name, '/') || strings.ContainsRune(name, '\\') {
		return InvalidFormat{Msg: fmt.Sprintf("filename %q contains a path separator", name)}
	}
	if path.IsAbs(name) || filepath.IsAbs(name) {
		return InvalidFormat{Msg: fmt.Sprintf("absolute filename %q in archive", name)}
	}
	return nil
}

// confined reports whether p, the cumulative path of an archive entry, stays
// within the archive root (".").
func confined(p string) bool {
	if path.IsAbs(p) {
		return false
	}
	c := path.Clean(p)
	return c == "." || (c != ".." && !strings.HasPrefix(c, "../"))
}

// Next returns a node from an archive, or nil if the end is reached. If NodeFile
// is returned, the caller should read the file body before calling Next() again
// as that invalidates the reader. Returns io.ErrUnexpectedEOF if the input ends
// before the archive does. FIFOs and sockets are not supported, they are skipped
// with a warning.
func (a *ArchiveDecoder) Next() (any, error) {
	for {
		node, err := a.next()
		if n, ok := node.(nodeUnsupported); ok {
			fmt.Fprintf(os.Stderr, "skipping %q : unsupported node type\n", n.name)
			continue
		}
		return node, err
	}
}

// nodeUnsupported is something in an archive that can be decoded, but not
// extracted.
type nodeUnsupported struct {
	name string
}

// next returns the next node, or nodeUnsupported.
func (a *ArchiveDecoder) next() (any, error) {
	var (
		entry   *FormatEntry
		payload *FormatPayload
		symlink *FormatSymlink
		device  *FormatDevice
		xattrs  map[string]string
		name    string
		c       any
		err     error
	)

loop:
	for {
		// First process any elements left over from the last loop before reading
		// new ones from the decoder
		if a.last != nil {
			c = a.last
			a.last = nil
		} else {
			c, err = a.d.Next()
			if err != nil {
				return nil, err
			}
		}

		switch d := c.(type) {
		case FormatEntry:
			if entry != nil {
				return nil, InvalidFormat{}
			}
			entry = &d
		case FormatUser: // Not supported yet
		case FormatGroup:
		case FormatSELinux:
		case FormatACLUser:
		case FormatACLGroup:
		case FormatACLGroupObj:
		case FormatACLDefault:
		case FormatFCaps:
		case FormatPayload:
			if entry == nil {
				return nil, InvalidFormat{}
			}
			payload = &d
			break loop
		case FormatXAttr:
			idx := strings.IndexRune(d.NameAndValue, '\000')
			if entry == nil || idx == -1 {
				return nil, InvalidFormat{}
			}
			if xattrs == nil {
				xattrs = make(map[string]string)
			}
			xattrs[d.NameAndValue[0:idx]] = d.NameAndValue[idx+1:]
		case FormatSymlink:
			if entry == nil {
				return nil, InvalidFormat{}
			}
			symlink = &d
		case FormatDevice:
			if entry == nil {
				return nil, InvalidFormat{}
			}
			device = &d
		case FormatFilename:
			if entry != nil { // Store and come back to it in the next iteration
				a.last = c
				break loop
			}
			if err := safeComponent(d.Name); err != nil {
				return nil, err
			}
			name = d.Name
		case FormatGoodbye: // This will effectively be a "cd .."
			if entry != nil {
				a.last = c
				break loop
			}
			// path.Dir, not filepath.Dir: node names are slash-separated
			// (built with path.Join below) and have to stay that way on
			// Windows too, where filepath.Dir would rewrite the separators.
			a.dir = path.Dir(a.dir)
			a.depth = max(0, a.depth-1)
		case nil:
			if a.depth > 0 {
				return nil, io.ErrUnexpectedEOF
			}
			// An archive of just one of these ends without anything that
			// marks the end.
			if symlink != nil || device != nil || (entry != nil && entry.Mode&(os.ModeNamedPipe|os.ModeSocket) != 0) {
				break loop
			}
			if entry != nil || !a.started {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, nil

		default:
			return nil, fmt.Errorf("unsupported element %s in archive", reflect.TypeOf(d))
		}
	}

	a.started = true

	// If it doesn't have a payload or is a device/symlink, it must be a directory,
	// or one of the types that consist of nothing but an entry.
	if payload == nil && device == nil && symlink == nil {
		if entry.Mode&(os.ModeNamedPipe|os.ModeSocket) != 0 {
			return nodeUnsupported{path.Join(a.dir, name)}, nil
		}
		if !entry.Mode.IsDir() {
			return nil, InvalidFormat{Msg: fmt.Sprintf("entry %q has no content", path.Join(a.dir, name))}
		}
		a.dir = path.Join(a.dir, name)
		if !confined(a.dir) {
			return nil, InvalidFormat{Msg: fmt.Sprintf("entry %q escapes the archive root", a.dir)}
		}
		a.depth++
		return NodeDirectory{
			Name:   a.dir,
			UID:    entry.UID,
			GID:    entry.GID,
			Mode:   entry.Mode,
			MTime:  entry.MTime,
			Xattrs: xattrs,
		}, nil
	}

	p := path.Join(a.dir, name)
	if !confined(p) {
		return nil, InvalidFormat{Msg: fmt.Sprintf("entry %q escapes the archive root", p)}
	}

	// Regular file
	if payload != nil {
		return NodeFile{
			Name:   p,
			UID:    entry.UID,
			GID:    entry.GID,
			Mode:   entry.Mode,
			MTime:  entry.MTime,
			Xattrs: xattrs,
			Size:   payload.Size - 16,
			Data:   payload.Data,
		}, nil
	}

	// Device
	if device != nil {
		return NodeDevice{
			Name:   p,
			UID:    entry.UID,
			GID:    entry.GID,
			Mode:   entry.Mode,
			MTime:  entry.MTime,
			Xattrs: xattrs,
			Major:  device.Major,
			Minor:  device.Minor,
		}, nil
	}

	// Symlink
	if symlink != nil {
		return NodeSymlink{
			Name:   p,
			UID:    entry.UID,
			GID:    entry.GID,
			Mode:   entry.Mode,
			MTime:  entry.MTime,
			Xattrs: xattrs,
			Target: symlink.Target,
		}, nil
	}

	return nil, nil
}

func splitSegmentsFromCatar(r io.Reader) ([]uint64, error) {
	// Very simple split: every casync format element as a separate segment.
	// TODO: Files are our main concern, so form segments around them, attaching "preamble" to the file body?
	decoder := NewFormatDecoder(bufio.NewReader(r))

	result := make([]uint64, 0, 1024)

	var entrySize uint64
	for {
		c, err := decoder.Next()
		if err != nil {
			return nil, fmt.Errorf("splitSegmentsFromCatar: %w", err)
		}

		switch d := c.(type) {
		case FormatEntry:
			entrySize = d.FormatHeader.Size
		case FormatUser:
			entrySize = d.FormatHeader.Size
		case FormatGroup:
			entrySize = d.FormatHeader.Size
		case FormatSELinux:
			entrySize = d.FormatHeader.Size
		case FormatACLUser:
			entrySize = d.FormatHeader.Size
		case FormatACLGroup:
			entrySize = d.FormatHeader.Size
		case FormatACLGroupObj:
			entrySize = d.FormatHeader.Size
		case FormatACLDefault:
			entrySize = d.FormatHeader.Size
		case FormatFCaps:
			entrySize = d.FormatHeader.Size
		case FormatPayload:
			entrySize = d.FormatHeader.Size
		case FormatXAttr:
			entrySize = d.FormatHeader.Size
		case FormatSymlink:
			entrySize = d.FormatHeader.Size
		case FormatDevice:
			entrySize = d.FormatHeader.Size
		case FormatFilename:
			entrySize = d.FormatHeader.Size
		case FormatGoodbye:
			entrySize = d.FormatHeader.Size

		case nil:
			return result, nil

		default:
			return nil, fmt.Errorf("splitSegmentsFromCatar: unsupported element %s in archive", reflect.TypeOf(d))
		}

		result = append(result, entrySize)
	}
}

func init() {
	chunkers.Segmenters["catar"] = splitSegmentsFromCatar
}
