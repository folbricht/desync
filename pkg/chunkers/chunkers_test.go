package chunkers

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type chunkerTestFn func(t *testing.T, chunkerName string)

func runTestForChunkers(t *testing.T, testFn chunkerTestFn) {
	for _, chunkerName := range RegisteredNames() {
		if chunkerName == "segmentaware" {
			// TODO: Skip it for now, as we have no segment data for test cases
			continue
		}
		t.Run(chunkerName, func(t *testing.T) { testFn(t, chunkerName) })
	}
}

// There are no chunk boundaries when all data is nil, so chunks are as large as they
// can be.
func testChunkNoBoundary(t *testing.T, chunkerName string) {
	const min, avg, max = DefaultChunkSizeMin, DefaultChunkSizeAvg, DefaultChunkSizeMax
	for _, test := range []struct {
		name     string
		size     uint64
		expected []uint64 // chunk sizes
	}{
		{"empty", 0, nil},
		{"small", 16, []uint64{16}},
		{"min", min, []uint64{min}},
		{"avg", avg, []uint64{avg}},
		{"max", max, []uint64{max}},
		{"more than max", max + 1, []uint64{max, 1}},
		{"multiple of max", 4 * max, []uint64{max, max, max, max}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, err := NewChunker(chunkerName, bytes.NewReader(make([]byte, test.size)), DefaultChunkerParams())
			require.NoError(t, err)
			var (
				pos   uint64
				sizes []uint64
			)
			for {
				start, buf, err := c.Next()
				require.NoError(t, err)
				if len(buf) == 0 {
					break
				}
				require.Equal(t, pos, start)
				pos += uint64(len(buf))
				sizes = append(sizes, uint64(len(buf)))
			}
			require.Equal(t, test.expected, sizes)
		})
	}
}

func TestChunkNoBoundary(t *testing.T) {
	runTestForChunkers(t, testChunkNoBoundary)
}

// Test to confirm advancing through the input without producing chunks works.
func testChunkerAdvance(t *testing.T, chunkerName string) {
	// Build an input slice that is NullChunk + <dataA> + Nullchunk + <dataB>.
	// Then skip over the data slices and we should be left with only Null chunks.
	dataA := make([]byte, 128) // Short slice
	for i := range dataA {
		dataA[i] = 'a'
	}

	dataB := make([]byte, 12*DefaultChunkSizeMax) // Long slice to ensure we read past the chunker-internal buffer
	for i := range dataB {
		dataB[i] = 'b'
	}

	//nullChunk := NewNullChunk(DefaultChunkSizeMax)
	nullChunk := make([]byte, DefaultChunkSizeMax)

	// Build the input slice consisting of Null+dataA+Null+dataB
	input := join(nullChunk, dataA, nullChunk, dataB)

	c, err := NewChunker(chunkerName, bytes.NewReader(input), DefaultChunkerParams())
	require.NoError(t, err)

	// Chunk the first part, this should be a null chunk
	_, buf, err := c.Next()
	require.NoError(t, err)
	require.Equal(t, nullChunk, buf, "expected null chunk")

	// Now skip the dataA slice
	require.NoError(t, c.Advance(len(dataA)))

	// Read the 2nd null chunk
	_, buf, err = c.Next()
	require.NoError(t, err)
	require.Equal(t, nullChunk, buf, "expected null chunk")

	// Skip over dataB
	require.NoError(t, c.Advance(len(dataB)))

	// Should be at the end, nothing more to chunk
	_, buf, err = c.Next()
	require.NoError(t, err)
	require.Empty(t, buf, "expected end of input")
}

func TestChunkerAdvance(t *testing.T) {
	runTestForChunkers(t, testChunkerAdvance)
}

func TestChunkersContiguous(t *testing.T) {
	data := make([]byte, 4<<20)
	rand.New(rand.NewSource(1)).Read(data)
	for _, chunkerName := range RegisteredNames() {
		if chunkerName == "segmentaware" {
			continue // needs a segment source; cover separately
		}
		t.Run(chunkerName, func(t *testing.T) {
			c, err := NewChunker(chunkerName, bytes.NewReader(data),
				ChunkerParams{Min: 256, Avg: 256 * 4, Max: 256 * 4 * 4})
			require.NoError(t, err)
			var pos uint64
			var out []byte
			for {
				start, b, err := c.Next()
				require.NoError(t, err)
				if len(b) == 0 {
					break
				}
				require.Equal(t, pos, start, "gap or overlap")
				require.LessOrEqual(t, len(b), 4096)
				pos += uint64(len(b))
				out = append(out, b...)
			}
			require.Equal(t, data, out)
		})
	}
}

// Chunk boundaries can't change. Data that's split up differently has other
// chunks than the ones in existing stores, none of which would be used again.
// The small chunk sizes make for enough chunks to depend on every part of the
// algorithm, including all values in the hash tables.
func TestChunkerBoundaries(t *testing.T) {
	expected := map[string]struct {
		chunks int
		hash   string // SHA256 of the chunk sizes, one per line
	}{
		"buzhash":        {1014, "83ecb41fb8cdc1a8b0a3353cb7ac44018a9d088298330909152880531f39f8fa"},
		"fastcdc":        {892, "e93524525c79be7503c6d7cf5e6b03fea148873760b556e34af6529555071461"},
		"fastcdc4stadia": {1007, "8b1264d4f0db1660f4afb5a46086dff39b4082973e1aa887286df80a62949d56"},
	}
	data, err := os.ReadFile("../../testdata/chunker.input")
	require.NoError(t, err)

	runTestForChunkers(t, func(t *testing.T, chunkerName string) {
		require.Contains(t, expected, chunkerName)
		c, err := NewChunker(chunkerName, bytes.NewReader(data), ChunkerParams{Min: 256, Avg: 1024, Max: 4096})
		require.NoError(t, err)

		var chunks int
		h := sha256.New()
		for {
			_, b, err := c.Next()
			require.NoError(t, err)
			if len(b) == 0 {
				break
			}
			chunks++
			fmt.Fprintln(h, len(b))
		}
		assert.Equal(t, expected[chunkerName].chunks, chunks, "number of chunks")
		require.Equal(t, expected[chunkerName].hash, hex.EncodeToString(h.Sum(nil)), "chunk sizes")
	})
}

func join(slices ...[]byte) []byte {
	var out []byte
	for _, b := range slices {
		out = append(out, b...)
	}
	return out
}

type chunkerBenchFn func(b *testing.B, chunkerName string)

func runBenchForChunkers(b *testing.B, benchFn chunkerBenchFn) {
	for _, chunkerName := range RegisteredNames() {
		if chunkerName == "segmentaware" {
			// TODO: Skip it for now, as we have no segment data for test cases
			continue
		}
		b.Run(chunkerName, func(b *testing.B) { benchFn(b, chunkerName) })
	}
}

func benchmarkChunker(b *testing.B, chunkerName string) {
	data, err := os.ReadFile("../../testdata/chunker.input")
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for b.Loop() {
		c, err := NewChunker(chunkerName, bytes.NewReader(data), DefaultChunkerParams())
		if err != nil {
			b.Fatal(err)
		}
		for {
			start, buf, err := c.Next()
			if err != nil {
				b.Fatal(err)
			}
			if len(buf) == 0 {
				break
			}
			chunkStart = start
			chunkBuf = buf
		}
	}
}

func BenchmarkChunkers(b *testing.B) {
	runBenchForChunkers(b, benchmarkChunker)
}

func benchmarkChunkNull(b *testing.B, chunkerName string, size int) {
	in := make([]byte, size)
	b.SetBytes(int64(size))
	for b.Loop() {
		c, err := NewChunker(chunkerName, bytes.NewReader(in), DefaultChunkerParams())
		if err != nil {
			b.Fatal(err)
		}
		for {
			start, buf, err := c.Next()
			if err != nil {
				b.Fatal(err)
			}
			if len(buf) == 0 {
				break
			}
			chunkStart = start
			chunkBuf = buf
		}
	}
}

func BenchmarkChunkNull(b *testing.B) {
	scales := []int{1, 10, 50, 100}
	for _, scale := range scales {
		b.Run(fmt.Sprintf("%vM", scale), func(b *testing.B) {
			runBenchForChunkers(b, func(b *testing.B, chunkerName string) {
				benchmarkChunkNull(b, chunkerName, scale*1024*1024)
			})

		})
	}
}
