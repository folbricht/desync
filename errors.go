package desync

import (
	"fmt"
	"io/fs"
)

// ChunkMissing is returned by a store that can't find a requested chunk
type ChunkMissing struct {
	ID ChunkID
}

// NoSuchObject is returned by a store that can't find a requested object
type NoSuchObject struct {
	Location string
}

func (e ChunkMissing) Error() string {
	return fmt.Sprintf("chunk %s missing from store", e.ID)
}

func (e NoSuchObject) Error() string {
	return fmt.Sprintf("object %s missing from store", e.Location)
}

// Is makes a missing object match fs.ErrNotExist, the error of a local store
// that can't find a file. That allows testing for something missing with
// errors.Is(err, fs.ErrNotExist) without knowing the kind of store it's from.
func (e NoSuchObject) Is(target error) bool {
	return target == fs.ErrNotExist
}

// ChunkInvalid means the chunk failed validation, either because the hash
// of its content doesn't match its ID, or because the storage data couldn't
// be converted to plain data in the first place, for example when
// decryption or decompression fails. In the latter case Err holds the
// conversion error.
type ChunkInvalid struct {
	ID  ChunkID
	Sum ChunkID
	Err error
}

func (e ChunkInvalid) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("invalid chunk %s: %s", e.ID, e.Err)
	}
	return fmt.Sprintf("chunk id %s does not match its hash %s", e.ID, e.Sum)
}

func (e ChunkInvalid) Unwrap() error {
	return e.Err
}

// InvalidFormat is returned when an error occurred when parsing an archive file
type InvalidFormat struct {
	Msg string
}

func (e InvalidFormat) Error() string {
	return fmt.Sprintf("invalid archive format : %s", e.Msg)
}

// IndexInvalid is returned when the content of an index can't be parsed, for
// example because it is empty, truncated or otherwise corrupted. Failing to read
// the index in the first place isn't reported as IndexInvalid.
type IndexInvalid struct {
	Err error
}

func (e IndexInvalid) Error() string {
	return e.Err.Error()
}

func (e IndexInvalid) Unwrap() error {
	return e.Err
}

// Interrupted is returned when a user interrupted a long-running operation, for
// example by pressing Ctrl+C
type Interrupted struct{}

func (e Interrupted) Error() string { return "interrupted" }

// SeedInvalid is returned when a seed's data doesn't match its index.
type SeedInvalid struct {
	Seeds []Seed
	Err   error
}

func (e SeedInvalid) Error() string {
	return fmt.Sprintf("invalid seed: %s", e.Err)
}

func (e SeedInvalid) Unwrap() error {
	return e.Err
}
