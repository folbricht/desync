package desync

import (
	"bufio"
	"context"
	"crypto"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/folbricht/desync/pkg/chunkers"

	"io"
)

// Index represents the content of an index file
type Index struct {
	Index  FormatIndex
	Chunks []IndexChunk
}

// IndexChunk is a table entry in an index file containing the chunk ID (SHA256)
// Similar to an FormatTableItem but with Start and Size instead of just offset to
// make it easier to use throughout the application.
type IndexChunk struct {
	ID    ChunkID
	Start uint64
	Size  uint64
}

// chunkRangeLength returns the number of bytes covered by a consecutive run
// of index chunks.
func chunkRangeLength(chunks []IndexChunk) uint64 {
	if len(chunks) == 0 {
		return 0
	}
	last := chunks[len(chunks)-1]
	return last.Start + last.Size - chunks[0].Start
}

// IndexFromReader parses a caibx structure (from a reader) and returns a populated Caibx
// object. It returns IndexInvalid if the data was read but isn't a valid index.
func IndexFromReader(r io.Reader) (c Index, err error) {
	er := &errorRecorder{r: r}
	d := NewFormatDecoder(bufio.NewReader(er))

	// Tell bad content from a failure to read it
	invalid := func(err error) error {
		if er.err != nil {
			return err
		}
		return IndexInvalid{Err: err}
	}

	var ok bool
	// Read the index
	e, err := d.Next()
	if err != nil {
		return c, invalid(fmt.Errorf("reading index: %w", err))
	}

	c.Index, ok = e.(FormatIndex)
	if !ok {
		return c, invalid(errors.New("input is not an index file"))
	}

	// Ensure the algorithm the library uses matches that of the index file
	switch Digest.Algorithm() {
	case crypto.SHA512_256:
		if c.Index.FeatureFlags&CaFormatSHA512256 == 0 {
			return c, errors.New("index file uses SHA256")
		}
	case crypto.SHA256:
		if c.Index.FeatureFlags&CaFormatSHA512256 != 0 {
			return c, errors.New("index file uses SHA512-256")
		}
	}

	// Read the table
	e, err = d.Next()
	if err != nil {
		return c, invalid(fmt.Errorf("reading chunk table: %w", err))
	}
	table, ok := e.(FormatTable)
	if !ok {
		return c, invalid(errors.New("index table not found in input"))
	}

	// Convert the chunk table into a different format for easier use
	c.Chunks = make([]IndexChunk, len(table.Items))
	var lastOffset uint64
	for i, r := range table.Items {
		c.Chunks[i].ID = r.Chunk
		c.Chunks[i].Start = lastOffset
		c.Chunks[i].Size = r.Offset - lastOffset
		lastOffset = r.Offset
		// Check the max size of the chunk only. The min apparently doesn't apply
		// to the last chunk.
		if c.Chunks[i].Size > c.Index.ChunkSizeMax {
			return c, invalid(fmt.Errorf("chunk size %d is larger than maximum %d", c.Chunks[i].Size, c.Index.ChunkSizeMax))
		}
	}
	return
}

// errorRecorder keeps the error, other than io.EOF, that reading from r failed
// with.
type errorRecorder struct {
	r   io.Reader
	err error
}

func (e *errorRecorder) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && err != io.EOF {
		e.err = err
	}
	return n, err
}

// WriteTo writes the index and chunk table into a stream
func (i *Index) WriteTo(w io.Writer) (int64, error) {
	index := FormatIndex{
		FormatHeader: FormatHeader{Size: 48, Type: CaFormatIndex},
		FeatureFlags: i.Index.FeatureFlags,
		ChunkSizeMin: i.Index.ChunkSizeMin,
		ChunkSizeAvg: i.Index.ChunkSizeAvg,
		ChunkSizeMax: i.Index.ChunkSizeMax,
	}

	bw := bufio.NewWriter(w)
	d := NewFormatEncoder(bw)
	n, err := d.Encode(index)
	if err != nil {
		return n, err
	}

	// Convert the chunk list back into the format used in index files (with offset
	// instead of start+size)
	var offset uint64
	fChunks := make([]FormatTableItem, len(i.Chunks))
	for p, c := range i.Chunks {
		offset += c.Size
		fChunks[p] = FormatTableItem{Chunk: c.ID, Offset: offset}
	}
	table := FormatTable{
		FormatHeader: FormatHeader{Size: math.MaxUint64, Type: CaFormatTable},
		Items:        fChunks,
	}
	n1, err := d.Encode(table)

	if err := bw.Flush(); err != nil {
		return n + n1, err
	}
	return n + n1, err
}

// Length returns the total (uncompressed) size of the indexed stream
func (i *Index) Length() int64 {
	if len(i.Chunks) < 1 {
		return 0
	}
	lastChunk := i.Chunks[len(i.Chunks)-1]
	return int64(lastChunk.Start + lastChunk.Size)
}

// ChunkStream splits up a blob into chunks using the provided chunker (single stream),
// populates a store with the chunks and returns an index. Hashing and compression
// is performed in n goroutines while the hashing algorithm is performed serially.
// Nothing is written to the store anymore once this returns, with or without an
// error. Returns Interrupted if the context is cancelled before all chunks have
// been read.
func ChunkStream(ctx context.Context, c chunkers.Chunker, ws WriteStore, n int) (Index, error) {
	type chunkJob struct {
		num   int
		start uint64
		b     []byte
	}
	var (
		mu      sync.Mutex
		in      = make(chan chunkJob)
		results = make(map[int]IndexChunk)
	)

	g, gctx := errgroup.WithContext(ctx)
	s := NewChunkStorage(ws)

	// All the chunks are processed in parallel, but we need to preserve the
	// order for later. So add the chunking results to a map, indexed by
	// the chunk number so we can rebuild it in the right order when done
	recordResult := func(num int, r IndexChunk) {
		mu.Lock()
		defer mu.Unlock()
		results[num] = r
	}

	// Start the workers responsible for checksum calculation, compression and
	// storage (if required). Each job comes with a chunk number for sorting later
	for range n {
		g.Go(func() error {
			for c := range in {
				// Create a chunk object, needed to calculate the checksum
				chunk := NewChunk(c.b)

				// Record the index row
				idxChunk := IndexChunk{Start: c.start, Size: uint64(len(c.b)), ID: chunk.ID()}
				recordResult(c.num, idxChunk)

				if err := s.StoreChunk(chunk); err != nil {
					return err
				}
			}
			return nil
		})
	}

	// Feed the workers, stop if there are any errors. To keep the index list in
	// order, we calculate the checksum here before handing	them over to the
	// workers for compression and storage. That could probably be optimized further
	var (
		num     int   // chunk #, so we can re-assemble the index in the right order later
		feedErr error // why there are chunks missing, unless it's because a worker failed
	)
loop:
	for {
		start, b, err := c.Next()
		if err != nil {
			feedErr = err
			break
		}
		if len(b) == 0 {
			break
		}

		// Copy the buffer before sending it to workers. The chunker
		// reuses its internal backing buffer across fillBuffer() calls,
		// so the slice returned by Next() may be overwritten by the
		// next call.
		b = slices.Clone(b)

		// Send it off for compression and storage
		select {
		case <-gctx.Done():
			if ctx.Err() != nil {
				feedErr = Interrupted{}
			}
			break loop
		case in <- chunkJob{num: num, start: start, b: b}:
		}
		num++
	}
	close(in)

	// Wait for the workers even if there are chunks missing. Whoever called this
	// could close the store next.
	err := g.Wait()
	if feedErr != nil {
		return Index{}, feedErr
	}
	if err != nil {
		return Index{}, err
	}

	// All the chunks have been processed and are stored in a map. Now build a
	// list in the correct order to be used in the index below
	chunks := make([]IndexChunk, len(results))
	for i := 0; i < len(results); i++ {
		chunks[i] = results[i]
	}

	// Build and return the index
	index := Index{
		Index: FormatIndex{
			FeatureFlags: CaFormatExcludeNoDump | digestFeatureFlag(),
			ChunkSizeMin: c.Min(),
			ChunkSizeAvg: c.Avg(),
			ChunkSizeMax: c.Max(),
		},
		Chunks: chunks,
	}
	return index, nil
}
