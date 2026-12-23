package desync

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"testing"
	"testing/iotest"

	"github.com/folbricht/desync/pkg/chunkers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIndexLoad(t *testing.T) {
	f, err := os.Open("testdata/index.caibx")
	require.NoError(t, err)
	defer f.Close()

	index, err := IndexFromReader(f)
	require.NoError(t, err)

	type chunk struct {
		chunk string
		start uint64
		size  uint64
	}
	expected := []chunk{
		{"437884da2d1e61cf50b43b263ff15f25a870b0eae84bc22e4b5c307a0428764d", 0, 242168},
		{"985462e6b3293bbe61e43882686b481751ecf4b285bae4dffc2dfa8829f971ac", 242168, 75740},
		{"fadff4b303624f2be3d0e04c2f105306118a9f608ef1e4f83c1babbd23a2315f", 317908, 20012},
	}
	for i := range expected {
		id, _ := ChunkIDFromString(expected[i].chunk)
		exp := IndexChunk{ID: id, Start: expected[i].start, Size: expected[i].size}
		require.Equal(t, exp, index.Chunks[i])
	}
}

func TestIndexWrite(t *testing.T) {
	in, err := os.ReadFile("testdata/index.caibx")
	require.NoError(t, err)

	idx, err := IndexFromReader(bytes.NewReader(in))
	require.NoError(t, err)

	out := new(bytes.Buffer)
	n, err := idx.WriteTo(out)
	require.NoError(t, err)

	// in/out should match
	require.Equal(t, in, out.Bytes(), "decoded/encoded don't match")
	require.Equal(t, int64(out.Len()), n, "unexpected length")
}

func TestIndexChunking(t *testing.T) {
	// Open the blob
	f, err := os.Open("testdata/chunker.input")
	require.NoError(t, err)
	defer f.Close()

	// Create a chunker
	c, err := chunkers.NewChunker(chunkers.DefaultChunkerName, f, chunkers.DefaultChunkerParams())
	require.NoError(t, err)

	// Make a temp local store
	dir := t.TempDir()
	s, err := NewLocalStore(dir, StoreOptions{})
	require.NoError(t, err)

	// Split up the blob into chunks and return the index
	idx, err := ChunkStream(context.Background(), c, s, 10)
	require.NoError(t, err)

	// Write the index and compare it to the expected one
	b := new(bytes.Buffer)
	_, err = idx.WriteTo(b)
	require.NoError(t, err)
	i, err := os.ReadFile("testdata/chunker.index")
	require.NoError(t, err)
	require.Equal(t, i, b.Bytes(), "index doesn't match expected")

	// Make sure the local store contains all the expected chunks
	for _, c := range idx.Chunks {
		hasChunk, err := s.HasChunk(c.ID)
		require.NoError(t, err)
		require.True(t, hasChunk, "store is missing chunk %s", c.ID)
	}
}

// TestChunkStreamIntegrity verifies that chunks stored by ChunkStream match
// their IDs. This catches buffer-reuse races where the chunker's internal
// backing buffer is overwritten by fillBuffer() before workers finish
// processing the slice sent through the channel. The input must be large
// enough to trigger multiple fillBuffer() calls (> 10*ChunkSizeMaxDefault).
func TestChunkStreamIntegrity(t *testing.T) {
	// 8MB of pseudo-random data ensures multiple fillBuffer() cycles.
	// The chunker's internal buffer is 10*max = 2.5MB, so this triggers
	// at least 3 refills and produces ~125 chunks at 64KB average.
	data := make([]byte, 8*1024*1024)
	for i := range len(data) / 8 {
		binary.LittleEndian.PutUint64(data[i*8:], uint64(i)*0x9E3779B97F4A7C15)
	}

	c, err := chunkers.NewChunker(chunkers.DefaultChunkerName, bytes.NewReader(data), chunkers.DefaultChunkerParams())
	require.NoError(t, err)

	dir := t.TempDir()
	s, err := NewLocalStore(dir, StoreOptions{})
	require.NoError(t, err)

	index, err := ChunkStream(context.Background(), c, s, 10)
	require.NoError(t, err)

	// Verify every stored chunk: read it back, decompress, and check
	// that its content hashes to the expected ChunkID. GetChunk with
	// SkipVerify=false (the default) returns ChunkInvalid on mismatch.
	for i, chunk := range index.Chunks {
		_, err := s.GetChunk(chunk.ID)
		assert.NoError(t, err, "chunk %d (%s)", i, chunk.ID)
	}
}

// TestChunkStreamDigestFlag verifies the index written by ChunkStream records
// the digest algorithm the chunk IDs were hashed with, so that it can be read
// back with the same algorithm.
func TestChunkStreamDigestFlag(t *testing.T) {
	tests := map[string]struct {
		digest HashAlgorithm
		flag   uint64
	}{
		"sha512-256": {SHA512256{}, CaFormatSHA512256},
		"sha256":     {SHA256{}, 0},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			withDigest(t, test.digest)

			data := make([]byte, 4*chunkers.DefaultChunkSizeMax)
			for i := range len(data) / 8 {
				binary.LittleEndian.PutUint64(data[i*8:], uint64(i)*0x9E3779B97F4A7C15)
			}
			c, err := chunkers.NewChunker(chunkers.DefaultChunkerName, bytes.NewReader(data), chunkers.DefaultChunkerParams())
			require.NoError(t, err)
			s, err := NewLocalStore(t.TempDir(), StoreOptions{})
			require.NoError(t, err)

			index, err := ChunkStream(context.Background(), c, s, 4)
			require.NoError(t, err)
			assert.Equal(t, test.flag, index.Index.FeatureFlags&CaFormatSHA512256)

			// The index must pass the digest check when read back
			var buf bytes.Buffer
			_, err = index.WriteTo(&buf)
			require.NoError(t, err)
			_, err = IndexFromReader(&buf)
			require.NoError(t, err)
		})
	}
}

// withDigest sets the global Digest for the duration of the test.
func withDigest(t *testing.T, h HashAlgorithm) {
	old := Digest
	Digest = h
	t.Cleanup(func() { Digest = old })
}

// Global var to store benchmark output
var idx Index

func BenchmarkBlobChunking(b *testing.B) {
	for n := 0; n < b.N; n++ {
		splitBlob(b)
	}
}

func splitBlob(b *testing.B) {
	b.StopTimer()
	// Open the blob
	f, err := os.Open("testdata/chunker.input")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()

	// Create a chunker
	c, err := chunkers.NewChunkerFromSettings(f, chunkers.DefaultChunkingSettings())
	if err != nil {
		b.Fatal(err)
	}

	// Make a temp local store
	dir := b.TempDir()
	s, err := NewLocalStore(dir, StoreOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.StartTimer()
	// Split up the blob into chunks and return the index
	idx, err = ChunkStream(context.Background(), c, s, 10)
	if err != nil {
		b.Fatal(err)
	}
}

func TestIndexInvalid(t *testing.T) {
	in, err := os.ReadFile("testdata/index.caibx")
	require.NoError(t, err)
	truncated := in[:len(in)/2]

	var invalid IndexInvalid
	_, err = IndexFromReader(bytes.NewReader(nil))
	require.ErrorAs(t, err, &invalid)
	_, err = IndexFromReader(bytes.NewReader(truncated))
	require.ErrorAs(t, err, &invalid)

	// Failing to read the index says nothing about its content
	r := io.MultiReader(bytes.NewReader(truncated), iotest.ErrReader(io.ErrUnexpectedEOF))
	_, err = IndexFromReader(r)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.False(t, errors.As(err, &invalid))
}
