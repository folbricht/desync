package desync

import (
	"encoding/binary"
	"io"
	"math"
)

type reader struct {
	io.Reader
}

// ReadUint64 reads the next 8 bytes from the reader and returns it as little
// endian Uint64
func (r reader) ReadUint64() (uint64, error) {
	b := make([]byte, 8)
	if _, err := io.ReadFull(r, b); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

// readNPrealloc is the most memory ReadN allocates before reading any data.
const readNPrealloc = 1 << 20

// ReadN returns the next n bytes from the reader or an error if there are not
// enough left. n can be a value from the input, so the memory for a large n is
// only allocated as the data to go in it is read.
func (r reader) ReadN(n uint64) ([]byte, error) {
	if n <= readNPrealloc {
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		return b, nil
	}
	b, err := io.ReadAll(io.LimitReader(r, int64(min(n, math.MaxInt64))))
	if err != nil {
		return nil, err
	}
	if uint64(len(b)) < n {
		return nil, io.ErrUnexpectedEOF
	}
	return b, nil
}

// ReadID reads and returns a ChunkID
func (r reader) ReadID() (ChunkID, error) {
	b := make([]byte, 32)
	if _, err := io.ReadFull(r, b); err != nil {
		return ChunkID{}, err
	}
	return ChunkIDFromSlice(b)
}

// ReadHeader returns the size and type of the element or an error if there
// aren't enough bytes left in the stream. The error is io.EOF only if there is
// nothing left at all.
func (r reader) ReadHeader() (h FormatHeader, err error) {
	h.Size, err = r.ReadUint64()
	if err != nil {
		return
	}
	h.Type, err = r.ReadUint64()
	if err == io.EOF { // There is the first half of a header
		err = io.ErrUnexpectedEOF
	}
	return
}

// noEOFReader is for reading data that isn't at the end of the input. It
// returns io.ErrUnexpectedEOF if it is.
type noEOFReader struct {
	io.Reader
}

func (r noEOFReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		if n > 0 {
			return n, nil // There could be no need to read any more than this
		}
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}
