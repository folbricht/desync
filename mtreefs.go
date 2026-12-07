package desync

import (
	"crypto"
	"fmt"
	"io"
	"os"
	"strings"
)

// MtreeFS prints the filesystem operations to a writer (which can be os.Stdout)
// in mtree format.
type MtreeFS struct {
	w io.Writer
}

var _ FilesystemWriter = MtreeFS{}

// NewMtreeFS initializes a new instance of an mtree decoder that
// writes its output into the provided stream.
func NewMtreeFS(w io.Writer) (MtreeFS, error) {
	_, err := fmt.Fprintln(w, "#mtree v1.0")
	return MtreeFS{w: w}, err
}

func (fs MtreeFS) CreateDir(n NodeDirectory) error {
	attr := []string{mtreeFilename(n.Name), "type=dir"}
	attr = append(attr, fmt.Sprintf("mode=%04o", n.Mode.Perm()))
	attr = append(attr, fmt.Sprintf("uid=%d", n.UID))
	attr = append(attr, fmt.Sprintf("gid=%d", n.GID))
	attr = append(attr, fmt.Sprintf("time=%d.%09d", n.MTime.Unix(), n.MTime.Nanosecond()))
	return fs.write(attr)
}

func (fs MtreeFS) CreateFile(n NodeFile) error {
	attr := []string{mtreeFilename(n.Name), "type=file"}
	attr = append(attr, fmt.Sprintf("mode=%04o", n.Mode.Perm()))
	attr = append(attr, fmt.Sprintf("uid=%d", n.UID))
	attr = append(attr, fmt.Sprintf("gid=%d", n.GID))
	attr = append(attr, fmt.Sprintf("size=%d", n.Size))
	attr = append(attr, fmt.Sprintf("time=%d.%09d", n.MTime.Unix(), n.MTime.Nanosecond()))

	switch Digest.Algorithm() {
	case crypto.SHA512_256:
		h := Digest.Algorithm().New()
		if _, err := io.Copy(h, n.Data); err != nil {
			return err
		}
		attr = append(attr, fmt.Sprintf("sha512256digest=%x", h.Sum(nil)))
	case crypto.SHA256:
		h := Digest.Algorithm().New()
		if _, err := io.Copy(h, n.Data); err != nil {
			return err
		}
		attr = append(attr, fmt.Sprintf("sha256digest=%x", h.Sum(nil)))
	default:
		return fmt.Errorf("unsupported mtree hash algorithm %d", Digest.Algorithm())
	}
	return fs.write(attr)
}

func (fs MtreeFS) CreateSymlink(n NodeSymlink) error {
	attr := []string{mtreeFilename(n.Name), "type=link"}
	attr = append(attr, fmt.Sprintf("mode=%04o", n.Mode.Perm()))
	attr = append(attr, fmt.Sprintf("target=%s", mtreeFilename(n.Target)))
	attr = append(attr, fmt.Sprintf("uid=%d", n.UID))
	attr = append(attr, fmt.Sprintf("gid=%d", n.GID))
	attr = append(attr, fmt.Sprintf("time=%d.%09d", n.MTime.Unix(), n.MTime.Nanosecond()))
	return fs.write(attr)
}

func (fs MtreeFS) CreateDevice(n NodeDevice) error {
	attr := []string{mtreeFilename(n.Name)}
	if n.Mode&os.ModeCharDevice != 0 {
		attr = append(attr, "type=char")
	} else {
		attr = append(attr, "type=block")
	}
	attr = append(attr, fmt.Sprintf("mode=%04o", n.Mode.Perm()))
	attr = append(attr, fmt.Sprintf("uid=%d", n.UID))
	attr = append(attr, fmt.Sprintf("gid=%d", n.GID))
	attr = append(attr, fmt.Sprintf("time=%d.%09d", n.MTime.Unix(), n.MTime.Nanosecond()))
	return fs.write(attr)
}

// write emits one mtree line. The error matters: a listing that stopped
// half-way through is not the one the caller asked for, and nothing further
// down reports a short write.
func (fs MtreeFS) write(attr []string) error {
	_, err := fmt.Fprintln(fs.w, strings.Join(attr, " "))
	return err
}

// Converts filenames into an mtree-compatible format following the rules outlined in mtree(5):
//
// When encoding file or pathnames, any backslash character or character outside of the 95
// printable ASCII characters must be encoded as a backslash followed by three octal digits.
// When reading mtree files, any appearance of a backslash followed by three octal digits should
// be converted into the corresponding character.
//
// The space character is also escaped even though it is printable ASCII. mtree(5) lines are
// space-delimited keyword=value pairs following the filename, so an unescaped space in an
// untrusted entry name would let it inject keywords (e.g. "ignore", "optional", "nochange")
// that suppress integrity checks. This matches the escaped set used by libarchive and BSD
// mtree (non-printable, '\', ' ', '\t', '#'); tab and other control bytes are covered by c < 32.
func mtreeFilename(s string) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		switch {
		case c == '\\' || c == '#' || c == ' ' || c < 32 || c > 126:
			fmt.Fprintf(&b, "\\%03o", c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}
