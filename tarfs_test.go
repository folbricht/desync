package desync

import (
	gnutar "archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGnuTarWrite(t *testing.T) {
	// Input catar archive
	r, err := os.Open("testdata/complex.catar")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Expected output
	exp, err := os.ReadFile("testdata/complex.gnu-tar")
	if err != nil {
		t.Fatal(err)
	}

	// Output GNU tar archive
	b := new(bytes.Buffer)

	// Write in GNU tar format
	fs := NewTarWriter(b)
	if err := UnTar(context.Background(), r, fs); err != nil {
		t.Fatal(err)
	}
	_ = fs.Close()

	// Compare to expected
	if !bytes.Equal(b.Bytes(), exp) {
		t.Fatal("tar file does not match expected")
	}
}

func TestTarXattrHelpers(t *testing.T) {
	// Empty/nil input must yield a nil map so the header stays in its
	// original (non-PAX) format.
	require.Nil(t, xattrsToPAXRecords(nil), "expected nil for nil xattrs")
	require.Nil(t, xattrsToPAXRecords(Xattrs{}), "expected nil for empty xattrs")

	// Keys must get the SCHILY.xattr. prefix archive/tar uses internally.
	in := Xattrs{"user.comment": "hello", "security.selinux": "ctx"}
	rec := xattrsToPAXRecords(in)
	want := map[string]string{
		"SCHILY.xattr.user.comment":     "hello",
		"SCHILY.xattr.security.selinux": "ctx",
	}
	require.Equal(t, want, rec)

	// Reverse must strip the prefix and ignore unrelated PAX records.
	rec["mtime"] = "12345"
	rec["path"] = "some/file"
	require.Equal(t, map[string]string(in), paxRecordsToXattrs(rec))
	require.Nil(t, paxRecordsToXattrs(map[string]string{"mtime": "1"}),
		"expected nil when no SCHILY records present")
	require.Nil(t, paxRecordsToXattrs(nil), "expected nil for nil records")
}

func TestTarXattrsRoundTrip(t *testing.T) {
	xattrs := Xattrs{"user.comment": "hello", "user.tag": "v1"}

	// Write every type of entry, with and without xattrs
	tests := map[string]struct {
		mode  os.FileMode
		write func(w TarWriter, name string, mode os.FileMode, x Xattrs) error
	}{
		"dir": {os.ModeDir | os.ModeSticky | 0755, func(w TarWriter, name string, mode os.FileMode, x Xattrs) error {
			return w.CreateDir(NodeDirectory{Name: name, Mode: mode, Xattrs: x})
		}},
		"file": {os.ModeSetuid | os.ModeSetgid | 0755, func(w TarWriter, name string, mode os.FileMode, x Xattrs) error {
			return w.CreateFile(NodeFile{Name: name, Mode: mode, Xattrs: x, Size: 4, Data: strings.NewReader("data")})
		}},
		"symlink": {os.ModeSymlink | 0777, func(w TarWriter, name string, mode os.FileMode, x Xattrs) error {
			return w.CreateSymlink(NodeSymlink{Name: name, Mode: mode, Xattrs: x, Target: "target"})
		}},
		"device": {os.ModeDevice | 0644, func(w TarWriter, name string, mode os.FileMode, x Xattrs) error {
			return w.CreateDevice(NodeDevice{Name: name, Mode: mode, Xattrs: x, Major: 8, Minor: 1})
		}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewTarWriter(&buf)
			require.NoError(t, test.write(w, "with", test.mode, xattrs))
			require.NoError(t, test.write(w, "without", test.mode, nil))
			require.NoError(t, w.Close())

			// In the archive, the xattrs must be SCHILY.xattr.<name> PAX
			// records. Entries that have none remain in GNU format.
			r := gnutar.NewReader(bytes.NewReader(buf.Bytes()))
			h, err := r.Next()
			require.NoError(t, err)
			for k, v := range xattrs {
				require.Equal(t, v, h.PAXRecords["SCHILY.xattr."+k], "PAX record SCHILY.xattr.%s", k)
			}
			h, err = r.Next()
			require.NoError(t, err)
			require.Equal(t, gnutar.FormatGNU, h.Format)
			require.Empty(t, h.PAXRecords)

			// Reading it back must return the same mode and xattrs
			rd := NewTarReader(&buf, TarReaderOptions{})
			f, err := rd.Next()
			require.NoError(t, err)
			require.Equal(t, "with", f.Name)
			require.Equal(t, test.mode, f.Mode)
			require.Equal(t, map[string]string(xattrs), f.Xattrs)
			f, err = rd.Next()
			require.NoError(t, err)
			require.Equal(t, "without", f.Name)
			require.Equal(t, test.mode, f.Mode)
			require.Nil(t, f.Xattrs)
			_, err = rd.Next()
			require.ErrorIs(t, err, io.EOF)
		})
	}
}
