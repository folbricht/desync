package desync

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readArchive reads all nodes from an archive as well as the content of files.
func readArchive(r io.Reader) (nodes []any, err error) {
	d := NewArchiveDecoder(r)
	for {
		v, err := d.Next()
		if v == nil || err != nil {
			return nodes, err
		}
		if f, ok := v.(NodeFile); ok {
			n, err := io.Copy(io.Discard, f.Data)
			if err != nil {
				return nodes, err
			}
			if uint64(n) != f.Size {
				return nodes, errors.New("file content doesn't have the size in the archive")
			}
		}
		nodes = append(nodes, v)
	}
}

// TestArchiveDecoderTruncated cuts archives short at every possible position.
// That should never look like an archive that ends there.
func TestArchiveDecoderTruncated(t *testing.T) {
	names, err := filepath.Glob("testdata/*.catar")
	require.NoError(t, err)
	require.NotEmpty(t, names)
	for _, name := range names {
		t.Run(filepath.Base(name), func(t *testing.T) {
			b, err := os.ReadFile(name)
			require.NoError(t, err)

			// Some readers return the last of the data along with io.EOF
			for _, r := range []io.Reader{
				bytes.NewReader(b),
				iotest.DataErrReader(bytes.NewReader(b)),
				iotest.OneByteReader(bytes.NewReader(b)),
			} {
				nodes, err := readArchive(r)
				require.NoError(t, err)
				require.NotEmpty(t, nodes)
			}

			// Every position for small archives, and a good number of them
			// in larger ones.
			step := max(1, len(b)/5000)
			for i := 0; i < len(b); i += step {
				_, err := readArchive(bytes.NewReader(b[:i]))
				require.ErrorIs(t, err, io.ErrUnexpectedEOF, "cut after %d of %d bytes", i, len(b))
			}
		})
	}
}

// TestFormatDecoderTruncatedPayload confirms a payload that is shorter than it
// should be fails for whoever reads it, or when moving on to the next element.
func TestFormatDecoderTruncatedPayload(t *testing.T) {
	b := formatElement(16+10, CaFormatPayload, []byte("12345")...)

	d := NewFormatDecoder(bytes.NewReader(b))
	v, err := d.Next()
	require.NoError(t, err)
	content, err := io.ReadAll(v.(FormatPayload).Data)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, "12345", string(content))

	d = NewFormatDecoder(bytes.NewReader(b))
	_, err = d.Next()
	require.NoError(t, err)
	_, err = d.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

// TestArchiveDecoderRootNode decodes archives of something other than a
// directory. Those don't have a goodbye element that marks the end.
func TestArchiveDecoderRootNode(t *testing.T) {
	encode := func(t *testing.T, mode os.FileMode, elements ...any) []byte {
		var b bytes.Buffer
		enc := NewFormatEncoder(&b)
		entry := FormatEntry{FormatHeader: FormatHeader{Size: 64, Type: CaFormatEntry}, Mode: mode, MTime: time.Unix(0, 0)}
		for _, e := range append([]any{entry}, elements...) {
			_, err := enc.Encode(e)
			require.NoError(t, err)
		}
		return b.Bytes()
	}
	for name, test := range map[string]struct {
		archive  []byte
		expected any
	}{
		"file": {
			encode(t, 0644, FormatPayload{FormatHeader{16 + 4, CaFormatPayload}, bytes.NewReader([]byte("data"))}),
			NodeFile{},
		},
		"empty file": {
			encode(t, 0644, FormatPayload{FormatHeader{16, CaFormatPayload}, bytes.NewReader(nil)}),
			NodeFile{},
		},
		"symlink": {
			encode(t, os.ModeSymlink|0777, FormatSymlink{FormatHeader{16 + 7, CaFormatSymlink}, "target"}),
			NodeSymlink{},
		},
		"device": {
			encode(t, os.ModeDevice|0600, FormatDevice{FormatHeader{32, CaFormatDevice}, 1, 2}),
			NodeDevice{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			nodes, err := readArchive(bytes.NewReader(test.archive))
			require.NoError(t, err)
			require.Len(t, nodes, 1)
			require.IsType(t, test.expected, nodes[0])

			for i := range test.archive {
				_, err := readArchive(bytes.NewReader(test.archive[:i]))
				require.ErrorIs(t, err, io.ErrUnexpectedEOF, "cut after %d of %d bytes", i, len(test.archive))
			}
		})
	}
}

// chunkedArchive chunks an archive and returns the index and store for it.
func chunkedArchive(t *testing.T, name string) (Index, *TestStore) {
	b, err := os.ReadFile(name)
	require.NoError(t, err)
	store := &TestStore{}
	var index Index
	const size = 64
	for start := 0; start < len(b); start += size {
		chunk := NewChunk(b[start:min(start+size, len(b))])
		require.NoError(t, store.StoreChunk(chunk))
		data, err := chunk.Data()
		require.NoError(t, err)
		index.Chunks = append(index.Chunks, IndexChunk{ID: chunk.ID(), Start: uint64(start), Size: uint64(len(data))})
	}
	return index, store
}

// untarIndex unpacks an index, discarding what's in it.
func untarIndex(ctx context.Context, t *testing.T, index Index, s Store, n int) error {
	fs, err := NewMtreeFS(io.Discard)
	require.NoError(t, err)
	return UnTarIndex(ctx, fs, index, s, n, NewProgressBar(""))
}

// TestUnTarIndexStoreError confirms that failing to read a chunk is what's
// reported, not that the archive ends early as a result of that.
func TestUnTarIndexStoreError(t *testing.T) {
	index, store := chunkedArchive(t, "testdata/nested.catar")
	expected := errors.New("store failed")
	for i, c := range index.Chunks {
		for range 20 {
			s := &TestStore{GetChunkFunc: func(id ChunkID) (*Chunk, error) {
				if id == c.ID {
					return nil, expected
				}
				return store.GetChunk(id)
			}}
			err := untarIndex(context.Background(), t, index, s, 4)
			require.ErrorIs(t, err, expected, "chunk %d", i)
		}
	}
	require.NoError(t, untarIndex(context.Background(), t, index, store, 4))
}

// TestUnTarIndexInterrupted confirms that stopping early is reported as such,
// rather than as success or an archive that isn't complete.
func TestUnTarIndexInterrupted(t *testing.T) {
	index, store := chunkedArchive(t, "testdata/nested.catar")
	for i, c := range index.Chunks[:len(index.Chunks)/2] {
		for range 20 {
			ctx, cancel := context.WithCancel(context.Background())
			s := &TestStore{GetChunkFunc: func(id ChunkID) (*Chunk, error) {
				if id == c.ID {
					cancel()
				}
				return store.GetChunk(id)
			}}
			err := untarIndex(ctx, t, index, s, 1)
			cancel()
			assert.ErrorIs(t, err, Interrupted{}, "chunk %d", i)
		}
	}
}
