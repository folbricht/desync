package desync

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"sort"
	"sync"

	"github.com/boljen/go-bitmap"
)

// SparseFile represents a file that is written as it is read (Copy-on-read). It is
// used as a fast cache. Any chunk read from the store to satisfy a read operation
// is written to the file.
type SparseFile struct {
	name string
	idx  Index
	opt  SparseFileOptions

	loader *sparseFileLoader
}
type SparseFileOptions struct {
	// Optional, save the state of the sparse file on exit or SIGHUP. The state file
	// contains information which chunks from the index have been read and are
	// populated in the sparse file. If the state and sparse file exist and match,
	// the sparse file is used as is (not re-populated). If they don't match, the state
	// is replaced with one that has no chunks.
	StateSaveFile string

	// Optional, load all chunks that are marked as read in this state file. It is used
	// to pre-populate a new sparse file if the sparse file or the save state file aren't
	// present or don't match the index. SaveStateFile and StateInitFile can be the same.
	// In that case, the chunks to load are only kept if the state is saved at the end.
	StateInitFile string

	// Optional, number of goroutines to preload chunks from StateInitFile.
	StateInitConcurrency int
}

// SparseFileHandle is used to access a sparse file. All read operations performed
// on the handle are either done on the file if the required ranges are available
// or loaded from the store and written to the file.
type SparseFileHandle struct {
	sf   *SparseFile
	file *os.File
}

func NewSparseFile(name string, idx Index, s Store, opt SparseFileOptions) (*SparseFile, error) {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE, 0755)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	loader := newSparseFileLoader(name, idx, s)
	sf := &SparseFile{
		name:   name,
		idx:    idx,
		loader: loader,
		opt:    opt,
	}

	// Simple check to see if the file is correct for the given index by
	// just comparing the size. If it's not, then resize the file and don't
	// load a state.
	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	sparseFileMatch := stat.Size() == idx.Length()

	// If the sparse-file looks like it's of the right size, and we have a
	// save state file, try to use those. No need to further initialize if
	// that's successful
	if sparseFileMatch && opt.StateSaveFile != "" {
		stateFile, err := os.Open(opt.StateSaveFile)
		if err == nil {
			defer stateFile.Close()

			// If we can load the state file, we have everything needed,
			// no need to initialize it.
			if err := loader.loadState(stateFile); err == nil {
				return sf, nil
			}
		}
	}

	// Read the state used to initialize the file, if one is provided. It can be
	// the same file as the one the state is saved to.
	var initState bitmap.Bitmap
	if opt.StateInitFile != "" {
		initFile, err := os.Open(opt.StateInitFile)
		if err != nil {
			return nil, err
		}
		defer initFile.Close()
		initState, err = loader.stateFromReader(initFile)
		if err != nil {
			return nil, err
		}
	}

	// A saved state that wasn't used doesn't match what's in the file. Replace it
	// now as it could be taken for a match later, once the file has the right
	// size, if this process doesn't get to save its own.
	if opt.StateSaveFile != "" {
		if _, err := os.Stat(opt.StateSaveFile); !errors.Is(err, fs.ErrNotExist) {
			if err := sf.WriteState(); err != nil {
				return nil, err
			}
		}
	}

	// Set the size of the file. Any data in it is kept, it can be in use by
	// another process or be needed for a state that was saved before. It's
	// overwritten as chunks are loaded.
	if err = f.Truncate(idx.Length()); err != nil {
		return nil, err
	}

	// Concurrently load all chunks marked "done" in the initial state and write
	// them to the sparse file.
	if initState != nil {
		loader.preloadChunks(initState, opt.StateInitConcurrency)
	}

	return sf, nil
}

// Open returns a handle for a sparse file.
func (sf *SparseFile) Open() (*SparseFileHandle, error) {
	file, err := os.Open(sf.name)
	return &SparseFileHandle{
		sf:   sf,
		file: file,
	}, err
}

// Length returns the size of the index used for the sparse file.
func (sf *SparseFile) Length() int64 {
	return sf.idx.Length()
}

// WriteState saves the state of file, basically which chunks were loaded
// and which ones weren't.
func (sf *SparseFile) WriteState() error {
	if sf.opt.StateSaveFile == "" {
		return nil
	}

	// Write over an existing state rather than truncating it first. It's not
	// possible to start from an empty one, if this were to fail.
	f, err := os.OpenFile(sf.opt.StateSaveFile, os.O_WRONLY|os.O_CREATE, 0666)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := sf.loader.writeState(f); err != nil {
		return err
	}
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return err
	}
	size, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	return f.Truncate(size)
}

// ReadAt reads from the sparse file. All accessed ranges are first written
// to the file and then returned.
func (h *SparseFileHandle) ReadAt(b []byte, offset int64) (int, error) {
	if err := h.sf.loader.loadRange(offset, int64(len(b))); err != nil {
		return 0, err
	}
	return h.file.ReadAt(b, offset)
}

func (h *SparseFileHandle) Close() error {
	return h.file.Close()
}

type sparseIndexChunk struct {
	IndexChunk
	mu sync.Mutex
}

// Loader for sparse files
type sparseFileLoader struct {
	name string
	done bitmap.Bitmap
	mu   sync.RWMutex
	s    Store

	nullChunk *NullChunk
	chunks    []*sparseIndexChunk
}

func newSparseFileLoader(name string, idx Index, s Store) *sparseFileLoader {
	chunks := make([]*sparseIndexChunk, 0, len(idx.Chunks))
	for _, c := range idx.Chunks {
		chunks = append(chunks, &sparseIndexChunk{IndexChunk: c})
	}

	return &sparseFileLoader{
		name:      name,
		done:      bitmap.New(len(idx.Chunks)),
		chunks:    chunks,
		s:         s,
		nullChunk: NewNullChunk(idx.Index.ChunkSizeMax),
	}
}

// For a given byte range, returns the index of the first and last chunk needed to populate it
func (l *sparseFileLoader) indexRange(start, length int64) (int, int) {
	end := uint64(start + length - 1)
	firstChunk := sort.Search(len(l.chunks), func(i int) bool { return start < int64(l.chunks[i].Start+l.chunks[i].Size) })
	if length < 1 {
		return firstChunk, firstChunk
	}
	if firstChunk >= len(l.chunks) { // reading past the end, load the last chunk
		return len(l.chunks) - 1, len(l.chunks) - 1
	}

	// Could do another binary search to find the last, but in reality, most reads are short enough to fall
	// into one or two chunks only, so may as well use a for loop here.
	lastChunk := firstChunk
	for i := firstChunk + 1; i < len(l.chunks); i++ {
		if end < l.chunks[i].Start {
			break
		}
		lastChunk++
	}
	return firstChunk, lastChunk
}

// Loads all the chunks needed to populate the given byte range (if not already loaded)
func (l *sparseFileLoader) loadRange(start, length int64) error {
	if length < 1 || len(l.chunks) == 0 { // nothing to load
		return nil
	}
	first, last := l.indexRange(start, length)
	var chunksNeeded []int
	l.mu.RLock()
	for i := first; i <= last; i++ {
		b := l.done.Get(i)
		if b {
			continue
		}
		chunksNeeded = append(chunksNeeded, i)
	}
	l.mu.RUnlock()

	// TODO: Load the chunks concurrently
	for _, chunk := range chunksNeeded {
		if err := l.loadChunk(chunk); err != nil {
			return err
		}
	}
	return nil
}

func (l *sparseFileLoader) loadChunk(i int) error {
	c := l.chunks[i]

	// Serialize loads of the same chunk so concurrent reads don't fetch it
	// twice or race on the write to the sparse file. Different chunks still
	// load in parallel.
	c.mu.Lock()
	defer c.mu.Unlock()

	// Already loaded by an earlier successful call? The done bitmap is the
	// authoritative record of what has actually been written to the sparse
	// file. A failed load never sets it, so this stays false and the load
	// is retried until it succeeds.
	l.mu.RLock()
	loaded := l.done.Get(i)
	l.mu.RUnlock()
	if loaded {
		return nil
	}

	b, err := l.chunkData(c.ID)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(l.name, os.O_RDWR, 0666)
	if err != nil {
		return err
	}
	defer f.Close()

	// Null chunks are only written if there's something else in their place, so
	// that a new file remains sparse.
	if c.ID != l.nullChunk.ID || !hasDataAt(f, b, int64(c.Start)) {
		if _, err := f.WriteAt(b, int64(c.Start)); err != nil {
			return err
		}
	}

	l.mu.Lock()
	l.done.Set(i, true)
	l.mu.Unlock()
	return nil
}

// chunkData returns the data of a chunk, from the store unless it's a null chunk.
func (l *sparseFileLoader) chunkData(id ChunkID) ([]byte, error) {
	if id == l.nullChunk.ID {
		return l.nullChunk.Data, nil
	}
	chunk, err := l.s.GetChunk(id)
	if err != nil {
		return nil, err
	}
	return chunk.Data()
}

// hasDataAt returns true if the file contains the data at the offset.
func hasDataAt(f *os.File, data []byte, offset int64) bool {
	b := make([]byte, len(data))
	_, err := f.ReadAt(b, offset)
	return err == nil && bytes.Equal(b, data)
}

// writeState saves the current internal state about which chunks have
// been loaded. It's a bitmap of the
// same length as the index, with 0 = chunk has not been loaded and
// 1 = chunk has been loaded.
func (l *sparseFileLoader) writeState(w io.Writer) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	_, err := w.Write(l.done.Data(false))
	return err
}

// loadState reads the "done" state from a reader. It's expected to be
// a list of '0' and '1' bytes where 0 means the chunk hasn't been
// written to the sparse file yet.
func (l *sparseFileLoader) loadState(r io.Reader) error {
	done, err := l.stateFromReader(r)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	l.done = done
	return nil
}

// Starts n goroutines to pre-load chunks that are marked as "done" in a state.
func (l *sparseFileLoader) preloadChunks(state bitmap.Bitmap, n int) {
	// Start the workers for parallel pre-loading
	ch := make(chan int)
	for range n {
		go func() {
			for chunkIdx := range ch {
				_ = l.loadChunk(chunkIdx)
			}
		}()
	}

	// Start the feeder. Iterate over the chunks and see if any of them
	// are marked done in the state. If so, load those chunks.
	go func() {
		for chunkIdx := range l.chunks {
			if state.Get(chunkIdx) {
				ch <- chunkIdx
			}
		}
		close(ch)
	}()
}

func (l *sparseFileLoader) stateFromReader(r io.Reader) (bitmap.Bitmap, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}

	// Very basic check that the state file really is for the sparse
	// file and not something else.
	chunks := len(l.chunks)
	if (chunks%8 == 0 && len(b) != chunks/8) || (chunks%8 != 0 && len(b) != 1+chunks/8) {
		return nil, errors.New("sparse state file does not match the index")
	}
	return b, nil
}
