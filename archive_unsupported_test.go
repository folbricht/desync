package desync

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// encodeArchive builds an archive from format elements, filling in what they
// have in common.
func encodeArchive(t *testing.T, elements ...any) []byte {
	var b bytes.Buffer
	enc := NewFormatEncoder(&b)
	for _, e := range elements {
		switch v := e.(type) {
		case os.FileMode:
			e = FormatEntry{FormatHeader: FormatHeader{64, CaFormatEntry}, Mode: v, MTime: time.Unix(0, 0)}
		case FormatFilename:
			v.FormatHeader = FormatHeader{uint64(16 + len(v.Name) + 1), CaFormatFilename}
			e = v
		case FormatXAttr:
			v.FormatHeader = FormatHeader{uint64(16 + len(v.NameAndValue) + 1), CaFormatXAttr}
			e = v
		case FormatPayload:
			v.FormatHeader = FormatHeader{16 + 4, CaFormatPayload}
			v.Data = bytes.NewReader([]byte("data"))
			e = v
		case FormatGoodbye:
			v.FormatHeader = FormatHeader{16 + 24, CaFormatGoodbye}
			v.Items = []FormatGoodbyeItem{{Hash: CaFormatGoodbyeTailMarker}}
			e = v
		}
		_, err := enc.Encode(e)
		require.NoError(t, err)
	}
	return b.Bytes()
}

// TestArchiveDecoderUnsupportedNodes confirms that FIFOs and sockets, which
// consist of just an entry, are left out without an effect on other nodes.
func TestArchiveDecoderUnsupportedNodes(t *testing.T) {
	const dir, file = os.ModeDir | 0755, os.FileMode(0644)
	for name, mode := range map[string]os.FileMode{
		"fifo":   os.ModeNamedPipe | 0644,
		"socket": os.ModeSocket | 0755,
	} {
		t.Run(name, func(t *testing.T) {
			b := encodeArchive(t,
				dir,
				FormatFilename{Name: "a-first"}, mode,
				FormatFilename{Name: "b-file"}, file, FormatPayload{},
				FormatFilename{Name: "c-dir"}, dir,
				/**/ FormatFilename{Name: "file"}, file, FormatPayload{},
				/**/ FormatFilename{Name: "last"}, mode, FormatXAttr{NameAndValue: "user.a\x00b"},
				/**/ FormatGoodbye{},
				FormatFilename{Name: "d-dir"}, dir,
				/**/ FormatFilename{Name: "only"}, mode,
				/**/ FormatGoodbye{},
				FormatFilename{Name: "e-next"}, mode,
				FormatFilename{Name: "f-next"}, mode,
				FormatFilename{Name: "g-file"}, file, FormatPayload{},
				FormatGoodbye{},
			)
			nodes, err := readArchive(bytes.NewReader(b))
			require.NoError(t, err)
			var names []string
			for _, n := range nodes {
				switch n := n.(type) {
				case NodeDirectory:
					names = append(names, n.Name+"/")
				case NodeFile:
					names = append(names, n.Name)
					assert.Empty(t, n.Xattrs)
				default:
					assert.Fail(t, "unexpected node", "%T", n)
				}
			}
			require.Equal(t, []string{"./", "b-file", "c-dir/", "c-dir/file", "d-dir/", "g-file"}, names)

			// They don't hide an archive that is cut short
			short := encodeArchive(t, dir, FormatFilename{Name: "a"}, mode, FormatGoodbye{})
			for i := range short {
				_, err := readArchive(bytes.NewReader(short[:i]))
				require.ErrorIs(t, err, io.ErrUnexpectedEOF, "cut after %d of %d bytes", i, len(short))
			}

			// Extracted, nothing is in the place of those left out
			target := t.TempDir()
			fs := NewLocalFS(target, LocalFSOptions{NoSameOwner: true})
			defer fs.Close()
			require.NoError(t, UnTar(context.Background(), bytes.NewReader(b), fs))
			for _, name := range []string{"b-file", "c-dir/file", "g-file"} {
				content, err := os.ReadFile(filepath.Join(target, name))
				require.NoError(t, err)
				assert.Equal(t, "data", string(content))
			}
			for _, name := range []string{"a-first", "c-dir/last", "d-dir/only", "e-next", "f-next"} {
				assert.NoFileExists(t, filepath.Join(target, name))
				assert.NoDirExists(t, filepath.Join(target, name))
			}

			// Nothing else in the archive
			nodes, err = readArchive(bytes.NewReader(encodeArchive(t, mode)))
			require.NoError(t, err)
			require.Empty(t, nodes)
		})
	}
}

// TestArchiveDecoderMissingContent confirms that an entry without the element
// that has to come with it is an error, rather than being taken for a directory.
func TestArchiveDecoderMissingContent(t *testing.T) {
	for name, mode := range map[string]os.FileMode{
		"file":    0644,
		"symlink": os.ModeSymlink | 0777,
		"device":  os.ModeDevice | 0600,
	} {
		t.Run(name, func(t *testing.T) {
			b := encodeArchive(t,
				os.ModeDir|0755,
				FormatFilename{Name: "a"}, mode,
				FormatFilename{Name: "b"}, os.FileMode(0644), FormatPayload{},
				FormatGoodbye{},
			)
			_, err := readArchive(bytes.NewReader(b))
			require.ErrorAs(t, err, &InvalidFormat{})
		})
	}
}
