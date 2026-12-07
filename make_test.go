package desync

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/folbricht/desync/pkg/chunkers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunking a file with any number of workers has to produce the same chunks as
// reading it from start to end. The files are a random mix of data and nulls,
// which workers skip ahead in. Run with -race, this also confirms that workers
// have stopped by the time the index is returned.
func TestParallelChunking(t *testing.T) {
	const chunkMax = 4096
	params := chunkers.ChunkerParams{Min: 256, Avg: 1024, Max: chunkMax}

	for _, name := range chunkers.RegisteredNames() {
		t.Run(name, func(t *testing.T) {
			rng := mrand.New(mrand.NewPCG(1, 2))
			dir := t.TempDir()
			f := filepath.Join(dir, "input")
			settings := chunkers.ChunkingSettings{ChunkerName: name, ChunkerParams: params}

			// Most chunkers only use one worker
			files := 5
			if chunkers.FindChunkerByName(name).Parallelizable {
				files = 50
			}
			for i := range files {
				var (
					b      []byte
					pieces [][]byte
					sizes  strings.Builder
				)
				for range rng.IntN(8) + 1 {
					piece := make([]byte, rng.IntN(10*chunkMax)+1)
					switch rng.IntN(3) {
					case 0: // random data
						for i := range piece {
							piece[i] = byte(rng.Uint32())
						}
						pieces = append(pieces, piece)
					case 1: // data that's in the file already
						if len(pieces) > 0 {
							piece = pieces[rng.IntN(len(pieces))]
						}
					}
					b = append(b, piece...)
					fmt.Fprintln(&sizes, len(piece))
				}
				require.NoError(t, os.WriteFile(f, b, 0644))
				if name == "segmentaware" {
					source := filepath.Join(dir, "segments.csv")
					require.NoError(t, os.WriteFile(source, []byte(sizes.String()), 0644))
					settings.ChunkerParams.Options = "segmentsSource=" + source
				}

				// Chunk it as a single stream to get the expected result
				c, err := chunkers.NewChunkerFromSettings(bytes.NewReader(b), settings)
				require.NoError(t, err)
				var expected []IndexChunk
				for {
					start, buf, err := c.Next()
					require.NoError(t, err)
					if len(buf) == 0 {
						break
					}
					expected = append(expected, IndexChunk{Start: start, Size: uint64(len(buf)), ID: Digest.Sum(buf)})
				}

				for _, n := range []int{1, 2, 3, 8} {
					index, _, err := IndexFromFile(context.Background(), f, n, settings, NullProgressBar{})
					require.NoError(t, err)
					require.True(t, slices.Equal(expected, index.Chunks),
						"file %d, n=%d: chunks don't match those of a single stream", i, n)
				}
			}
		})
	}
}

// An index is only returned if the whole file could be read.
func TestIndexFromFileError(t *testing.T) {
	t.Run("read error", func(t *testing.T) {
		// A directory can be opened, but not read
		_, _, err := IndexFromFile(context.Background(), t.TempDir(), 4, chunkers.DefaultChunkingSettings(), NullProgressBar{})
		require.Error(t, err)
	})

	t.Run("interrupted", func(t *testing.T) {
		f := filepath.Join(t.TempDir(), "input")
		require.NoError(t, os.WriteFile(f, make([]byte, 10*chunkers.DefaultChunkSizeMax), 0644))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := IndexFromFile(ctx, f, 4, chunkers.DefaultChunkingSettings(), NullProgressBar{})
		require.ErrorIs(t, err, Interrupted{})
	})
}

// TestIndexFromFileDigestFlag verifies that when chunking a catar, the index
// takes the archive's feature flags but records the digest in use, not the
// digest flag stored in the archive.
func TestIndexFromFileDigestFlag(t *testing.T) {
	tests := map[string]struct {
		digest HashAlgorithm
		flag   uint64
	}{
		"sha512-256": {SHA512256{}, CaFormatSHA512256},
		"sha256":     {SHA256{}, 0},
	}

	// An archive written with SHA512-256 carries CaFormatSHA512256 in its entry
	var archive bytes.Buffer
	enc := NewFormatEncoder(&archive)
	_, err := enc.Encode(FormatEntry{
		FormatHeader: FormatHeader{Size: 64, Type: CaFormatEntry},
		FeatureFlags: TarFeatureFlags | CaFormatSHA512256,
		Mode:         os.ModeDir | 0755,
		MTime:        time.Unix(0, 0),
	})
	require.NoError(t, err)
	rnd := make([]byte, 4*chunkers.DefaultChunkSizeMax)
	rand.Read(rnd)
	archive.Write(rnd)
	f := filepath.Join(t.TempDir(), "input.catar")
	require.NoError(t, os.WriteFile(f, archive.Bytes(), 0644))

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			withDigest(t, test.digest)

			index, _, err := IndexFromFile(
				context.Background(),
				f,
				2,
				chunkers.DefaultChunkingSettings(),
				NewProgressBar(""),
			)
			require.NoError(t, err)
			assert.Equal(t, TarFeatureFlags|test.flag, index.Index.FeatureFlags)

			// The index must pass the digest check when read back
			var buf bytes.Buffer
			_, err = index.WriteTo(&buf)
			require.NoError(t, err)
			_, err = IndexFromReader(&buf)
			require.NoError(t, err)
		})
	}
}

// TestIndexFromFileInvalidChunkSizes verifies that invalid chunk sizes are
// rejected before they're used to plan the workers.
func TestIndexFromFileInvalidChunkSizes(t *testing.T) {
	f := filepath.Join(t.TempDir(), "input")
	require.NoError(t, os.WriteFile(f, make([]byte, chunkers.DefaultChunkSizeMax), 0644))

	tests := map[string][3]uint64{
		"zero min":     {0, chunkers.DefaultChunkSizeAvg, chunkers.DefaultChunkSizeMax},
		"all zero":     {0, 0, 0},
		"min too low":  {chunkers.BuzhashWindowSize - 1, chunkers.DefaultChunkSizeAvg, chunkers.DefaultChunkSizeMax},
		"min over avg": {chunkers.DefaultChunkSizeAvg + 1, chunkers.DefaultChunkSizeAvg, chunkers.DefaultChunkSizeMax},
		"avg over max": {chunkers.DefaultChunkSizeMin, chunkers.DefaultChunkSizeMax + 1, chunkers.DefaultChunkSizeMax},
	}
	for testName, sizes := range tests {
		t.Run(testName, func(t *testing.T) {
			for _, chunkerName := range chunkers.RegisteredNames() {
				settings := chunkers.ChunkingSettings{ChunkerName: chunkerName, ChunkerParams: chunkers.ChunkerParams{
					Min:     sizes[0],
					Avg:     sizes[1],
					Max:     sizes[2],
					Options: ""}}
				_, _, err := IndexFromFile(context.Background(), f, 4, settings, NewProgressBar(""))
				require.Error(t, err)
			}
		})
	}
}
