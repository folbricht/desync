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

// Device types have to survive the conversion from tar to catar, and from that
// to tar or mtree.
func TestUnTarDeviceType(t *testing.T) {
	// Make a catar with one device of each type
	var in bytes.Buffer
	tw := gnutar.NewWriter(&in)
	for _, hdr := range []*gnutar.Header{
		{Name: "block", Typeflag: gnutar.TypeBlock, Mode: 0644, Devmajor: 8, Devminor: 1},
		{Name: "char", Typeflag: gnutar.TypeChar, Mode: 0644, Devmajor: 1, Devminor: 3},
	} {
		require.NoError(t, tw.WriteHeader(hdr))
	}
	require.NoError(t, tw.Close())
	var catar bytes.Buffer
	require.NoError(t, Tar(context.Background(), &catar, NewTarReader(&in, TarReaderOptions{AddRoot: true})))

	t.Run("gnu-tar", func(t *testing.T) {
		var out bytes.Buffer
		w := NewTarWriter(&out)
		require.NoError(t, UnTar(context.Background(), bytes.NewReader(catar.Bytes()), w))
		require.NoError(t, w.Close())

		types := make(map[string]byte)
		r := gnutar.NewReader(&out)
		for {
			h, err := r.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			types[h.Name] = h.Typeflag
		}
		require.Equal(t, map[string]byte{
			".":     gnutar.TypeDir,
			"block": gnutar.TypeBlock,
			"char":  gnutar.TypeChar,
		}, types)
	})

	t.Run("mtree", func(t *testing.T) {
		var out bytes.Buffer
		fs, err := NewMtreeFS(&out)
		require.NoError(t, err)
		require.NoError(t, UnTar(context.Background(), bytes.NewReader(catar.Bytes()), fs))
		require.Contains(t, out.String(), "\nblock type=block ")
		require.Contains(t, out.String(), "\nchar type=char ")
	})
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

// Entries of a tar archive that don't fit into the catar have to be an error,
// rather than being left out or losing their content.
func TestTarReaderUnsupportedInput(t *testing.T) {
	dir := func(name string) *gnutar.Header {
		return &gnutar.Header{Name: name, Typeflag: gnutar.TypeDir, Mode: 0755}
	}
	file := func(name string) *gnutar.Header {
		return &gnutar.Header{Name: name, Typeflag: gnutar.TypeReg, Mode: 0644, Size: 4}
	}
	for name, test := range map[string]struct {
		headers []*gnutar.Header
		addRoot bool
		err     string // empty if the input is valid
	}{
		"ordered":               {headers: []*gnutar.Header{dir("./"), dir("./a/"), file("./a/1"), file("./b")}},
		"added root":            {headers: []*gnutar.Header{dir("a/"), file("a/1"), file("b")}, addRoot: true},
		"single file":           {headers: []*gnutar.Header{file("a")}},
		"missing root":          {headers: []*gnutar.Header{file("a"), file("b")}, err: "'b'"},
		"missing parent":        {headers: []*gnutar.Header{dir("./"), file("./a/1"), file("./b")}, err: "'a/1'"},
		"back to a directory":   {headers: []*gnutar.Header{dir("./"), dir("./a/"), dir("./b/"), file("./b/1"), file("./a/1")}, err: "'a/1'"},
		"missing parent at end": {headers: []*gnutar.Header{dir("a/"), file("b/1")}, addRoot: true, err: "'b/1'"},
		"hard link": {headers: []*gnutar.Header{
			dir("./"), file("./a"), {Name: "./b", Linkname: "./a", Typeflag: gnutar.TypeLink, Mode: 0644},
		}, err: "'./b' is a hard link to './a'"},
	} {
		t.Run(name, func(t *testing.T) {
			var in bytes.Buffer
			tw := gnutar.NewWriter(&in)
			for _, hdr := range test.headers {
				require.NoError(t, tw.WriteHeader(hdr))
				if hdr.Size > 0 {
					_, err := tw.Write([]byte("data"))
					require.NoError(t, err)
				}
			}
			require.NoError(t, tw.Close())

			var out bytes.Buffer
			err := Tar(context.Background(), &out, NewTarReader(&in, TarReaderOptions{AddRoot: test.addRoot}))
			if test.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.err)
		})
	}
}
