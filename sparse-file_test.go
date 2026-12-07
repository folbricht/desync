package desync

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// flakyStore wraps a Store and injects a fixed number of transient failures
// for a specific chunk before delegating to the underlying store.
type flakyStore struct {
	Store
	mu        sync.Mutex
	failID    ChunkID
	failsLeft int
}

func (s *flakyStore) GetChunk(id ChunkID) (*Chunk, error) {
	s.mu.Lock()
	if id == s.failID && s.failsLeft > 0 {
		s.failsLeft--
		s.mu.Unlock()
		return nil, errors.New("injected transient failure")
	}
	s.mu.Unlock()
	return s.Store.GetChunk(id)
}

func TestLoaderChunkRange(t *testing.T) {
	idx := Index{
		Chunks: []IndexChunk{
			{Start: 0, Size: 10, ID: ChunkID{0}},
			{Start: 10, Size: 10, ID: ChunkID{1}},
			{Start: 20, Size: 10, ID: ChunkID{2}},
		},
	}

	loader := newSparseFileLoader("", idx, nil)

	tests := []struct {
		// Input ranges
		start  int64
		length int64

		// Expected output (chunk positions and length)
		first int
		last  int
	}{
		{start: 0, length: 0, first: 0, last: 0},  // empty read at the start
		{start: 0, length: 1, first: 0, last: 0},  // one byte at the start
		{start: 10, length: 1, first: 1, last: 1}, // first byte in the 2nd chunk
		{start: 19, length: 1, first: 1, last: 1}, // last byte in the 2nd chunk
		{start: 0, length: 20, first: 0, last: 1}, // first two whole chunks
		{start: 5, length: 10, first: 0, last: 1}, // spanning first two chunks
		{start: 0, length: 30, first: 0, last: 2}, // whole file
		{start: 29, length: 0, first: 2, last: 2}, // empty read at the end
		{start: 29, length: 1, first: 2, last: 2}, // one byte at the end
		{start: 30, length: 1, first: 2, last: 2}, // read past the end
	}

	for _, test := range tests {
		first, chunks := loader.indexRange(test.start, test.length)
		require.Equal(t, test.first, first, "first chunk")
		require.Equal(t, test.last, chunks, "number of chunks")
	}
}

func TestSparseFileRead(t *testing.T) {
	// Sparse output file
	sparseFile := filepath.Join(t.TempDir(), "sparse")

	// Open the store
	s, err := NewLocalStore("testdata/blob1.store", StoreOptions{})
	require.NoError(t, err)
	defer s.Close()

	// Read the index
	indexFile, err := os.Open("testdata/blob1.caibx")
	require.NoError(t, err)
	defer indexFile.Close()
	index, err := IndexFromReader(indexFile)
	require.NoError(t, err)

	// // Calculate the expected hash
	b, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)

	// Initialize the sparse file and open a handle
	sparse, err := NewSparseFile(sparseFile, index, s, SparseFileOptions{})
	require.NoError(t, err)
	h, err := sparse.Open()
	require.NoError(t, err)
	defer h.Close()

	// Read a few random ranges and compare to the expected blob content
	for range 1000 {
		length := rand.Intn(int(index.Index.ChunkSizeMax))
		offset := rand.Intn(int(index.Length()) - length - 1)

		fromSparse := make([]byte, length)
		fromBlob := make([]byte, length)

		_, err := h.ReadAt(fromSparse, int64(offset))
		require.NoError(t, err)

		_, err = bytes.NewReader(b).ReadAt(fromBlob, int64(offset))
		require.NoError(t, err)

		require.Equal(t, fromBlob, fromSparse)
	}

	// Read the whole file. After this it should match the whole blob
	whole := make([]byte, index.Length())
	_, err = h.ReadAt(whole, 0)
	require.NoError(t, err)

	blobHash := sha256.Sum256(b)
	sparseHash := sha256.Sum256(whole)
	require.Equal(t, blobHash, sparseHash)
}

// TestSparseFileRetryAfterFailedLoad ensures that a transient fetch failure
// for a chunk does not permanently poison its region of the sparse file. The
// failed load must surface an error, and a subsequent read must retry and
// return the real chunk data rather than the zeroed (never-written) region.
func TestSparseFileRetryAfterFailedLoad(t *testing.T) {
	sparseFile := filepath.Join(t.TempDir(), "sparse")

	s, err := NewLocalStore("testdata/blob1.store", StoreOptions{})
	require.NoError(t, err)
	defer s.Close()

	indexFile, err := os.Open("testdata/blob1.caibx")
	require.NoError(t, err)
	defer indexFile.Close()
	index, err := IndexFromReader(indexFile)
	require.NoError(t, err)

	b, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)

	// Pick the first chunk that actually needs fetching from the store. Null
	// chunks are served from the truncated sparse file and never hit GetChunk.
	nullChunk := NewNullChunk(index.Index.ChunkSizeMax)
	var target IndexChunk
	found := false
	for _, c := range index.Chunks {
		if c.ID != nullChunk.ID {
			target = c
			found = true
			break
		}
	}
	require.True(t, found, "expected at least one non-null chunk")

	// Store that fails the first GetChunk for the target chunk, then works.
	flaky := &flakyStore{Store: s, failID: target.ID, failsLeft: 1}

	sparse, err := NewSparseFile(sparseFile, index, flaky, SparseFileOptions{})
	require.NoError(t, err)
	h, err := sparse.Open()
	require.NoError(t, err)
	defer h.Close()

	buf := make([]byte, target.Size)

	// First read of the target chunk's range must surface the transient error.
	_, err = h.ReadAt(buf, int64(target.Start))
	require.Error(t, err)

	// The retry must actually load the chunk and return real data, not the
	// zeroed sparse-file region.
	_, err = h.ReadAt(buf, int64(target.Start))
	require.NoError(t, err)

	expected := make([]byte, target.Size)
	_, err = bytes.NewReader(b).ReadAt(expected, int64(target.Start))
	require.NoError(t, err)
	require.Equal(t, expected, buf)
}

// Data in a file that exists already, but without a state to say what it is, isn't
// used. That includes data in place of null chunks, which aren't in a new file.
func TestSparseFileIgnoresUnknownData(t *testing.T) {
	index, s, expected := sparseFileWithNullChunk(t)

	tests := map[string]struct {
		size  int    // size of the existing file
		state []byte // content of the state file, nil for none
	}{
		"same size":                {size: len(expected)},
		"smaller":                  {size: len(expected) - 10},
		"larger":                   {size: len(expected) + 10},
		"state of wrong length":    {size: len(expected), state: []byte{0xff, 0xff}},
		"state but different size": {size: len(expected) - 10, state: []byte{0x07}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			sparseFile := filepath.Join(dir, "sparse")
			require.NoError(t, os.WriteFile(sparseFile, bytes.Repeat([]byte{0xff}, test.size), 0644))

			var opt SparseFileOptions
			if test.state != nil {
				opt.StateSaveFile = filepath.Join(dir, "state")
				require.NoError(t, os.WriteFile(opt.StateSaveFile, test.state, 0644))
			}

			sparse, err := NewSparseFile(sparseFile, index, s, opt)
			require.NoError(t, err)
			if test.state != nil {
				state, err := os.ReadFile(opt.StateSaveFile)
				require.NoError(t, err)
				require.Equal(t, []byte{0}, state, "state")
			}
			require.True(t, bytes.Equal(expected, readSparseFile(t, sparse)), "unexpected content")
		})
	}
}

// With a state that matches, the content of an existing file is used, and only
// what's missing from it is loaded from the store.
func TestSparseFileReusesStateAndFile(t *testing.T) {
	index, s, expected := sparseFileWithNullChunk(t)
	dir := t.TempDir()
	sparseFile := filepath.Join(dir, "sparse")
	opt := SparseFileOptions{StateSaveFile: filepath.Join(dir, "state")}

	// Read the first chunk and save the state
	sparse, err := NewSparseFile(sparseFile, index, s, opt)
	require.NoError(t, err)
	h, err := sparse.Open()
	require.NoError(t, err)
	first := make([]byte, index.Chunks[0].Size)
	_, err = h.ReadAt(first, 0)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	require.NoError(t, sparse.WriteState())

	// Record what is loaded when using the same file again
	var loaded []ChunkID
	recorder := &TestStore{
		GetChunkFunc: func(id ChunkID) (*Chunk, error) {
			loaded = append(loaded, id)
			return s.GetChunk(id)
		},
	}
	sparse, err = NewSparseFile(sparseFile, index, recorder, opt)
	require.NoError(t, err)
	require.True(t, bytes.Equal(expected, readSparseFile(t, sparse)), "unexpected content")
	require.Equal(t, []ChunkID{index.Chunks[2].ID}, loaded)
}

// Reads that don't need any chunks work like those of other files.
func TestSparseFileReadWithoutChunks(t *testing.T) {
	// The state has a bit for every chunk, 8 of them leave none unused
	chunk := NewChunk([]byte("12345678"))
	full := Index{Index: FormatIndex{ChunkSizeMax: 8}}
	for i := range 8 {
		full.Chunks = append(full.Chunks, IndexChunk{ID: chunk.ID(), Start: uint64(i) * 8, Size: 8})
	}
	empty := Index{Index: FormatIndex{ChunkSizeMax: 8}}

	tests := map[string]struct {
		index  Index
		length int
		offset int64
		err    error
	}{
		"no data at the start":      {index: full, length: 0, offset: 0},
		"no data at the end":        {index: full, length: 0, offset: 64},
		"no data past the end":      {index: full, length: 0, offset: 100},
		"data at the end":           {index: full, length: 1, offset: 64, err: io.EOF},
		"data of an empty index":    {index: empty, length: 1, offset: 0, err: io.EOF},
		"no data of an empty index": {index: empty, length: 0, offset: 0},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			s := &TestStore{}
			require.NoError(t, s.StoreChunk(chunk))
			sparse, err := NewSparseFile(filepath.Join(t.TempDir(), "sparse"), test.index, s, SparseFileOptions{})
			require.NoError(t, err)
			h, err := sparse.Open()
			require.NoError(t, err)
			defer h.Close()

			n, err := h.ReadAt(make([]byte, test.length), test.offset)
			require.Equal(t, test.err, err)
			require.Zero(t, n)
		})
	}
}

// Data that was loaded isn't lost to anything that still relies on it.
func TestSparseFileKeepsData(t *testing.T) {
	index, s, expected := sparseFileWithNullChunk(t)

	for name, test := range map[string]func(t *testing.T, sparseFile string, opt SparseFileOptions){
		"used without state": func(t *testing.T, sparseFile string, opt SparseFileOptions) {
			_, err := NewSparseFile(sparseFile, index, s, SparseFileOptions{})
			require.NoError(t, err)
		},
		"file removed, state not saved": func(t *testing.T, sparseFile string, opt SparseFileOptions) {
			require.NoError(t, os.Remove(sparseFile))
			_, err := NewSparseFile(sparseFile, index, s, opt)
			require.NoError(t, err)
		},
		"file too large, state not saved": func(t *testing.T, sparseFile string, opt SparseFileOptions) {
			require.NoError(t, os.Truncate(sparseFile, int64(len(expected)+1)))
			_, err := NewSparseFile(sparseFile, index, s, opt)
			require.NoError(t, err)
		},
		"file replaced, state not saved": func(t *testing.T, sparseFile string, opt SparseFileOptions) {
			require.NoError(t, os.WriteFile(sparseFile, []byte("something else"), 0644))
			_, err := NewSparseFile(sparseFile, index, s, opt)
			require.NoError(t, err)
		},
		"failed to initialize": func(t *testing.T, sparseFile string, opt SparseFileOptions) {
			opt.StateSaveFile, opt.StateInitFile = "", filepath.Join(t.TempDir(), "missing")
			_, err := NewSparseFile(sparseFile, index, s, opt)
			require.Error(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			sparseFile := filepath.Join(dir, "sparse")
			opt := SparseFileOptions{StateSaveFile: filepath.Join(dir, "state")}

			// Load all chunks, and save the state
			sparse, err := NewSparseFile(sparseFile, index, s, opt)
			require.NoError(t, err)
			require.Equal(t, expected, readSparseFile(t, sparse))
			require.NoError(t, sparse.WriteState())

			// Do something with the file, then use it with the state again
			test(t, sparseFile, opt)
			sparse, err = NewSparseFile(sparseFile, index, s, opt)
			require.NoError(t, err)
			require.Equal(t, expected, readSparseFile(t, sparse))
		})
	}

	t.Run("used twice at the same time", func(t *testing.T) {
		sparseFile := filepath.Join(t.TempDir(), "sparse")
		first, err := NewSparseFile(sparseFile, index, s, SparseFileOptions{})
		require.NoError(t, err)
		require.Equal(t, expected, readSparseFile(t, first))

		second, err := NewSparseFile(sparseFile, index, s, SparseFileOptions{})
		require.NoError(t, err)
		require.Equal(t, expected, readSparseFile(t, first))
		require.Equal(t, expected, readSparseFile(t, second))
	})
}

// Null chunks don't have to be written to a new file, which keeps it sparse.
func TestSparseFileNullChunkNotWritten(t *testing.T) {
	index, s, _ := sparseFileWithNullChunk(t)
	sparseFile := filepath.Join(t.TempDir(), "sparse")
	sparse, err := NewSparseFile(sparseFile, index, s, SparseFileOptions{})
	require.NoError(t, err)
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(sparseFile, old, old))
	before, err := os.Stat(sparseFile)
	require.NoError(t, err)

	h, err := sparse.Open()
	require.NoError(t, err)
	defer h.Close()
	c := index.Chunks[1]
	b := bytes.Repeat([]byte{0xff}, int(c.Size))
	_, err = h.ReadAt(b, int64(c.Start))
	require.NoError(t, err)
	require.Equal(t, make([]byte, c.Size), b)

	after, err := os.Stat(sparseFile)
	require.NoError(t, err)
	require.Equal(t, before.ModTime(), after.ModTime(), "written to")
}

// The state doesn't have to be saved to a regular file.
func TestSparseFileStateNotRegularFile(t *testing.T) {
	index, s, expected := sparseFileWithNullChunk(t)
	sparse, err := NewSparseFile(filepath.Join(t.TempDir(), "sparse"), index, s, SparseFileOptions{StateSaveFile: os.DevNull})
	require.NoError(t, err)
	require.Equal(t, expected, readSparseFile(t, sparse))
	require.NoError(t, sparse.WriteState())
}

// Chunks in the initial state are loaded into a new file without being read. The
// state can be the one that's saved to as well.
func TestSparseFileInitialState(t *testing.T) {
	index, s, _ := sparseFileWithNullChunk(t)
	for name, save := range map[string]bool{"init only": false, "init and save": true} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opt := SparseFileOptions{StateInitFile: filepath.Join(dir, "state"), StateInitConcurrency: 2}
			if save {
				opt.StateSaveFile = opt.StateInitFile
			}
			// The null chunk and the one after it, but not the first
			require.NoError(t, os.WriteFile(opt.StateInitFile, []byte{0b110}, 0644))

			// The null chunk isn't requested from the store
			loaded := make(chan ChunkID, len(index.Chunks))
			recorder := &TestStore{
				GetChunkFunc: func(id ChunkID) (*Chunk, error) {
					loaded <- id
					return s.GetChunk(id)
				},
			}
			sparse, err := NewSparseFile(filepath.Join(dir, "sparse"), index, recorder, opt)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				sparse.loader.mu.RLock()
				defer sparse.loader.mu.RUnlock()
				return sparse.loader.done.Get(1) && sparse.loader.done.Get(2)
			}, 10*time.Second, time.Millisecond)
			require.False(t, sparse.loader.done.Get(0))
			close(loaded)
			require.Equal(t, index.Chunks[2].ID, <-loaded)
			require.Empty(t, loaded)
		})
	}
}

// sparseFileWithNullChunk returns an index of a null chunk between two others,
// a store with the chunks and the content they make up.
func sparseFileWithNullChunk(t *testing.T) (Index, Store, []byte) {
	t.Helper()
	const size = 64
	s := &TestStore{Chunks: make(map[ChunkID][]byte)}
	index := Index{Index: FormatIndex{ChunkSizeMax: size}}
	var content []byte
	for _, b := range []byte{1, 0, 2} {
		chunk := NewChunk(bytes.Repeat([]byte{b}, size))
		require.NoError(t, s.StoreChunk(chunk))
		index.Chunks = append(index.Chunks, IndexChunk{ID: chunk.ID(), Start: uint64(len(content)), Size: size})
		content = append(content, bytes.Repeat([]byte{b}, size)...)
	}
	require.Equal(t, NewNullChunk(size).ID, index.Chunks[1].ID)
	return index, s, content
}

func readSparseFile(t *testing.T, sparse *SparseFile) []byte {
	t.Helper()
	h, err := sparse.Open()
	require.NoError(t, err)
	defer h.Close()
	b := make([]byte, sparse.Length())
	_, err = h.ReadAt(b, 0)
	require.NoError(t, err)
	return b
}
