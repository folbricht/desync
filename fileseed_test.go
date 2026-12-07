package desync

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubCloneRange replaces the function used to clone blocks for the test.
func stubCloneRange(t *testing.T, clone func(dst, src *os.File, srcOffset, srcLength, dstOffset uint64) error) {
	t.Helper()
	orig := cloneRange
	cloneRange = clone
	t.Cleanup(func() { cloneRange = orig })
}

// copyAsClone stands in for cloning blocks on filesystems without support for
// it, by copying them.
func copyAsClone(dst, src *os.File, srcOffset, srcLength, dstOffset uint64) error {
	b := make([]byte, srcLength)
	if _, err := src.ReadAt(b, int64(srcOffset)); err != nil {
		return err
	}
	_, err := dst.WriteAt(b, int64(dstOffset))
	return err
}

// Whole blocks of a segment are cloned, and what's before and after those is
// copied. Nothing is written outside of the segment's place in the target. A
// segment without a whole block is copied, which is common with large blocks,
// like on ZFS where st_blksize reports the recordsize of 128k by default.
func TestFileSeedSegmentClone(t *testing.T) {
	const blocksize = 64
	data := randomChunks(20 * blocksize)[0].data

	tests := map[string]struct {
		src, length, dst uint64
		cloned           bool
	}{
		"aligned":                       {src: 2 * blocksize, length: 5 * blocksize, dst: 7 * blocksize, cloned: true},
		"aligned at the start":          {src: 0, length: 5 * blocksize, dst: 0, cloned: true},
		"unaligned tail":                {src: 2 * blocksize, length: 5*blocksize + 10, dst: 7 * blocksize, cloned: true},
		"unaligned head":                {src: 2*blocksize + 10, length: 5*blocksize - 10, dst: 7*blocksize + 10, cloned: true},
		"unaligned head and tail":       {src: 2*blocksize + 10, length: 5 * blocksize, dst: 7*blocksize + 10, cloned: true},
		"towards the start":             {src: 7*blocksize + 10, length: 5 * blocksize, dst: 2*blocksize + 10, cloned: true},
		"less than a block":             {src: 2*blocksize + 10, length: 20, dst: 7*blocksize + 10},
		"two parts of a block":          {src: 2*blocksize + 10, length: blocksize, dst: 7*blocksize + 10},
		"aligned in the seed only":      {src: 2 * blocksize, length: 5 * blocksize, dst: 7*blocksize + 10},
		"aligned in the target only":    {src: 2*blocksize + 10, length: 5 * blocksize, dst: 7 * blocksize},
		"different offset in the block": {src: 2*blocksize + 10, length: 5 * blocksize, dst: 7*blocksize + 20},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			var calls uint64
			stubCloneRange(t, func(dst, src *os.File, srcOffset, srcLength, dstOffset uint64) error {
				calls++
				assert.Zero(t, srcOffset%blocksize, "source offset")
				assert.Zero(t, srcLength%blocksize, "length")
				assert.Zero(t, dstOffset%blocksize, "target offset")
				assert.NotZero(t, srcLength, "would clone to the end of the file")
				return copyAsClone(dst, src, srcOffset, srcLength, dstOffset)
			})

			dir := t.TempDir()
			seed := filepath.Join(dir, "seed")
			require.NoError(t, os.WriteFile(seed, data, 0644))
			target := filepath.Join(dir, "target")
			expected := bytes.Repeat([]byte{0xff}, len(data))
			require.NoError(t, os.WriteFile(target, expected, 0644))
			copy(expected[test.dst:], data[test.src:test.src+test.length])

			dst, err := os.OpenFile(target, os.O_RDWR, 0)
			require.NoError(t, err)
			defer dst.Close()
			segment := newFileSeedSegment(seed, []IndexChunk{{Start: test.src, Size: test.length}}, true)
			copied, cloned, err := segment.WriteInto(dst, test.dst, test.length, blocksize, false)
			require.NoError(t, err)
			assert.Equal(t, test.length, copied+cloned)
			if test.cloned {
				assert.Equal(t, uint64(1), calls)
				// At most one block on either side isn't cloned
				assert.GreaterOrEqual(t, cloned+2*blocksize, test.length)
			} else {
				assert.Zero(t, calls)
				assert.Zero(t, cloned)
			}

			got, err := os.ReadFile(target)
			require.NoError(t, err)
			require.True(t, bytes.Equal(expected, got), "unexpected content")
		})
	}
}

// Simulates filesystems like ZFS where CanClone succeeds but the actual
// cloning of blocks fails, e.g. due to alignment constraints or because the
// source hasn't been committed to disk yet. The seed segment is expected to
// fall back to copying the data.
func TestFileSeedSegmentCloneFallback(t *testing.T) {
	stubCloneRange(t, func(dst, src *os.File, srcOffset, srcLength, dstOffset uint64) error {
		return errors.New("simulated clone failure")
	})

	const blocksize = 4096
	size := uint64(3*blocksize + 100)
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i)
	}
	dir := t.TempDir()
	srcName := filepath.Join(dir, "seed")
	require.NoError(t, os.WriteFile(srcName, data, 0644))

	dstName := filepath.Join(dir, "out")
	dst, err := os.Create(dstName)
	require.NoError(t, err)
	defer dst.Close()
	require.NoError(t, dst.Truncate(int64(size)))

	segment := newFileSeedSegment(srcName, []IndexChunk{{Start: 0, Size: size}}, true)
	copied, cloned, err := segment.WriteInto(dst, 0, size, blocksize, true)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), cloned)
	assert.Equal(t, size, copied)

	got, err := os.ReadFile(dstName)
	require.NoError(t, err)
	assert.Equal(t, data, got)
}

// Validating a seed segment reuses its read buffer rather than allocating
// one per chunk.
func TestFileSeedSegmentValidateAllocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector makes sync.Pool drop buffers at random")
	}
	var (
		chunks []IndexChunk
		data   []byte
	)
	for i := range 100 {
		b := make([]byte, 4096)
		b[0] = byte(i)
		chunks = append(chunks, IndexChunk{ID: Digest.Sum(b), Start: uint64(len(data)), Size: 4096})
		data = append(data, b...)
	}
	name := filepath.Join(t.TempDir(), "seed")
	require.NoError(t, os.WriteFile(name, data, 0644))
	f, err := os.Open(name)
	require.NoError(t, err)
	defer f.Close()

	segment := newFileSeedSegment(name, chunks, false)
	allocs := testing.AllocsPerRun(10, func() {
		require.NoError(t, segment.Validate(f))
	})
	require.Less(t, allocs, float64(len(chunks)/10))
}
