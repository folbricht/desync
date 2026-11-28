package desync

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// formatElement builds a format element with a size in the header that doesn't
// have to match what follows it.
func formatElement(size, elementType uint64, data ...byte) []byte {
	b := binary.LittleEndian.AppendUint64(nil, size)
	b = binary.LittleEndian.AppendUint64(b, elementType)
	return append(b, data...)
}

// TestFormatDecoderElementSize confirms that a size in an element header that
// the element can't have is reported as invalid format. There is plenty of data
// to read after the header, so it's not just running out of that.
func TestFormatDecoderElementSize(t *testing.T) {
	tests := map[string]struct {
		elementType uint64
		sizes       []uint64
	}{
		"entry":       {CaFormatEntry, []uint64{0, 16, 63, 65}},
		"user":        {CaFormatUser, []uint64{0, 8, 15, 16}},
		"group":       {CaFormatGroup, []uint64{0, 8, 15, 16}},
		"xattr":       {CaFormatXAttr, []uint64{0, 8, 15, 16}},
		"selinux":     {CaFormatSELinux, []uint64{0, 8, 15, 16}},
		"filename":    {CaFormatFilename, []uint64{0, 8, 15, 16}},
		"symlink":     {CaFormatSymlink, []uint64{0, 8, 15, 16}},
		"device":      {CaFormatDevice, []uint64{0, 16, 31, 33}},
		"payload":     {CaFormatPayload, []uint64{0, 8, 15, math.MaxInt64 + 17, math.MaxUint64}},
		"fcaps":       {CaFormatFCaps, []uint64{0, 8, 15}},
		"aclUser":     {CaFormatACLUser, []uint64{0, 16, 31}},
		"aclGroup":    {CaFormatACLGroup, []uint64{0, 16, 31}},
		"aclGroupObj": {CaFormatACLGroupObj, []uint64{0, 16, 23, 25}},
		"aclDefault":  {CaFormatACLDefault, []uint64{0, 16, 47, 49}},
		"goodbye":     {CaFormatGoodbye, []uint64{0, 8, 15, 16, 39, 41}},
		"index":       {CaFormatIndex, []uint64{0, 16, 47, 49}},
	}
	for name, test := range tests {
		for _, size := range test.sizes {
			t.Run(fmt.Sprintf("%s/%d", name, size), func(t *testing.T) {
				b := formatElement(size, test.elementType, make([]byte, 256)...)
				d := NewFormatDecoder(bytes.NewReader(b))
				_, err := d.Next()
				require.ErrorAs(t, err, &InvalidFormat{})
			})
		}
	}
}

// TestFormatDecoderTruncatedElement confirms that an element claiming to be a
// lot larger than the input fails without first allocating memory for it.
func TestFormatDecoderTruncatedElement(t *testing.T) {
	types := map[string]uint64{
		"user":     CaFormatUser,
		"group":    CaFormatGroup,
		"xattr":    CaFormatXAttr,
		"selinux":  CaFormatSELinux,
		"filename": CaFormatFilename,
		"symlink":  CaFormatSymlink,
		"fcaps":    CaFormatFCaps,
		"aclUser":  CaFormatACLUser,
		"aclGroup": CaFormatACLGroup,
		"goodbye":  CaFormatGoodbye,
	}
	for name, elementType := range types {
		// 16 + a multiple of 24, to be a valid size for a goodbye element too
		for _, size := range []uint64{16 + 24*1000, 16 + 24<<40, 16 + 24<<58} {
			t.Run(fmt.Sprintf("%s/%d", name, size), func(t *testing.T) {
				b := formatElement(size, elementType, make([]byte, 256)...)
				d := NewFormatDecoder(bytes.NewReader(b))
				_, err := d.Next()
				require.Error(t, err)
			})
		}
	}
}

// TestFormatDecoderACLWithoutName decodes ACL elements that don't have a name.
// Those end after the permissions, without even a 0 byte.
func TestFormatDecoderACLWithoutName(t *testing.T) {
	ids := binary.LittleEndian.AppendUint64(nil, 1000)
	ids = binary.LittleEndian.AppendUint64(ids, 5)
	var b []byte
	b = append(b, formatElement(32, CaFormatACLUser, ids...)...)
	b = append(b, formatElement(37, CaFormatACLUser, append(bytes.Clone(ids), "user\x00"...)...)...)
	b = append(b, formatElement(32, CaFormatACLGroup, ids...)...)
	b = append(b, formatElement(38, CaFormatACLGroup, append(bytes.Clone(ids), "group\x00"...)...)...)

	d := NewFormatDecoder(bytes.NewReader(b))
	for _, expected := range []any{
		FormatACLUser{FormatHeader{32, CaFormatACLUser}, 1000, 5, ""},
		FormatACLUser{FormatHeader{37, CaFormatACLUser}, 1000, 5, "user"},
		FormatACLGroup{FormatHeader{32, CaFormatACLGroup}, 1000, 5, ""},
		FormatACLGroup{FormatHeader{38, CaFormatACLGroup}, 1000, 5, "group"},
		nil,
	} {
		v, err := d.Next()
		require.NoError(t, err)
		require.Equal(t, expected, v)
	}
}

// TestFormatDecoderLargeElement decodes an element that is too large to
// allocate memory for based on its header alone.
func TestFormatDecoderLargeElement(t *testing.T) {
	value := "user.large\x00" + strings.Repeat("value", 1<<20)
	b := formatElement(uint64(16+len(value)+1), CaFormatXAttr, append([]byte(value), 0)...)
	b = append(b, formatElement(16+5, CaFormatUser, []byte("user\x00")...)...)

	d := NewFormatDecoder(bytes.NewReader(b))
	v, err := d.Next()
	require.NoError(t, err)
	assert.True(t, v.(FormatXAttr).NameAndValue == value, "unexpected value")

	v, err = d.Next()
	require.NoError(t, err)
	assert.Equal(t, "user", v.(FormatUser).Name)

	// Cut short, it's an error
	d = NewFormatDecoder(bytes.NewReader(b[:len(b)/2]))
	_, err = d.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

// addFormatSeeds seeds a fuzz test with the archives and indexes in testdata.
func addFormatSeeds(f *testing.F) {
	for _, pattern := range []string{"testdata/*.catar", "testdata/*.caibx"} {
		names, err := filepath.Glob(pattern)
		require.NoError(f, err)
		require.NotEmpty(f, names)
		for _, name := range names {
			b, err := os.ReadFile(name)
			require.NoError(f, err)
			f.Add(b)
		}
	}
}

// FuzzFormatDecoder reads elements until there are no more. Invalid input is
// expected to fail, not to panic.
func FuzzFormatDecoder(f *testing.F) {
	addFormatSeeds(f)
	f.Fuzz(func(t *testing.T, b []byte) {
		d := NewFormatDecoder(bytes.NewReader(b))
		for {
			v, err := d.Next()
			if v == nil || err != nil {
				return
			}
		}
	})
}

// FuzzArchiveDecoder does the same for the nodes in an archive. Those that are
// returned have to be inside the archive.
func FuzzArchiveDecoder(f *testing.F) {
	addFormatSeeds(f)
	f.Fuzz(func(t *testing.T, b []byte) {
		d := NewArchiveDecoder(bytes.NewReader(b))
		for {
			v, err := d.Next()
			if v == nil || err != nil {
				return
			}
			var name string
			switch n := v.(type) {
			case NodeDirectory:
				name = n.Name
			case NodeFile:
				name = n.Name
				if _, err := io.Copy(io.Discard, n.Data); err != nil {
					return // cut short
				}
			case NodeSymlink:
				name = n.Name
			case NodeDevice:
				name = n.Name
			default:
				require.Fail(t, "unexpected node", "%T", v)
			}
			require.True(t, confined(name), "%q is outside of the archive", name)
		}
	})
}

// FuzzIndexFromReader reads indexes. One that can be read has chunks that
// follow each other and aren't larger than the maximum.
func FuzzIndexFromReader(f *testing.F) {
	addFormatSeeds(f)
	f.Fuzz(func(t *testing.T, b []byte) {
		index, err := IndexFromReader(bytes.NewReader(b))
		if err != nil {
			return
		}
		var offset uint64
		for _, c := range index.Chunks {
			require.Equal(t, offset, c.Start)
			require.LessOrEqual(t, c.Size, index.Index.ChunkSizeMax)
			offset += c.Size
		}
	})
}

// TestReaderReadN confirms a read for more than is available fails, whether
// or not it's small enough to allocate memory for it up front.
func TestReaderReadN(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 1<<18)
	for _, n := range []int{0, 1, 1000, readNPrealloc, readNPrealloc + 1, len(data)} {
		b, err := reader{bytes.NewReader(data)}.ReadN(uint64(n))
		require.NoError(t, err)
		require.True(t, bytes.Equal(data[:n], b), "unexpected data reading %d bytes", n)
	}
	for _, n := range []uint64{uint64(len(data)) + 1, 1 << 40, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64} {
		_, err := reader{bytes.NewReader(data)}.ReadN(n)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	}
	_, err := reader{bytes.NewReader(nil)}.ReadN(1)
	require.ErrorIs(t, err, io.EOF)
	_, err = reader{iotestErrReader{}}.ReadN(readNPrealloc + 1)
	require.ErrorIs(t, err, errRead)
}

var errRead = errors.New("read failed")

type iotestErrReader struct{}

func (iotestErrReader) Read([]byte) (int, error) { return 0, errRead }
