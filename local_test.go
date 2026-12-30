package desync

import (
	"context"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// Chunks can be read back, and are compressed and encrypted (in that order) in the
// files of the store.
func TestLocalStoreRoundTrip(t *testing.T) {
	dataIn := []byte("some data")
	dec, err := NewXChaCha20Poly1305(testKey(t, testEncryptionKey))
	require.NoError(t, err)

	tests := map[string]struct {
		opt    StoreOptions
		decode func([]byte) ([]byte, error) // data in the file
	}{
		"compressed": {
			StoreOptions{},
			func(b []byte) ([]byte, error) { return Decompress(nil, b) },
		},
		"uncompressed": {
			StoreOptions{Uncompressed: true},
			func(b []byte) ([]byte, error) { return b, nil },
		},
		"compressed and encrypted": {
			StoreOptions{Encryption: true, EncryptionKey: testEncryptionKey},
			func(b []byte) ([]byte, error) {
				b, err := dec.fromStorage(b)
				if err != nil {
					return nil, err
				}
				return Decompress(nil, b)
			},
		},
		"encrypted": {
			StoreOptions{Uncompressed: true, Encryption: true, EncryptionKey: testEncryptionKey},
			dec.fromStorage,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			s, err := NewLocalStore(t.TempDir(), test.opt)
			require.NoError(t, err)
			chunkIn := NewChunk(dataIn)
			id := chunkIn.ID()
			require.NoError(t, s.StoreChunk(chunkIn))

			hasChunk, err := s.HasChunk(id)
			require.NoError(t, err)
			require.True(t, hasChunk, "chunk not found in store")

			chunkOut, err := s.GetChunk(id)
			require.NoError(t, err)
			dataOut, err := chunkOut.Data()
			require.NoError(t, err)
			require.Equal(t, dataIn, dataOut)

			// Look at the file in the store directly
			_, name := s.nameFromID(id)
			b, err := os.ReadFile(name)
			require.NoError(t, err)
			decoded, err := test.decode(b)
			require.NoError(t, err)
			require.Equal(t, dataIn, decoded)
		})
	}
}

func TestLocalStoreErrorHandling(t *testing.T) {
	store := t.TempDir()

	s, err := NewLocalStore(store, StoreOptions{})
	require.NoError(t, err)

	// Make up some data and store it
	dataIn := []byte("some data")

	chunkIn := NewChunk(dataIn)
	id := chunkIn.ID()
	err = s.StoreChunk(chunkIn)
	require.NoError(t, err)

	// Now put an invalid chunk into the store
	idInvalid, err := ChunkIDFromString("1000000000000000000000000000000000000000000000000000000000000000")
	require.NoError(t, err)

	dirInvalid, nameInvalid := s.nameFromID(idInvalid)
	_ = os.Mkdir(dirInvalid, 0755)
	err = os.WriteFile(nameInvalid, []byte("invalid data"), 0644)
	require.NoError(t, err)

	// Also add a blank chunk
	idBlank, err := ChunkIDFromString("2000000000000000000000000000000000000000000000000000000000000000")
	require.NoError(t, err)

	dirBlank, nameBlank := s.nameFromID(idBlank)
	_ = os.Mkdir(dirBlank, 0755)
	err = os.WriteFile(nameBlank, nil, 0644)
	require.NoError(t, err)

	// Let's see if we can retrieve the good chunk and get errors from the bad ones
	_, err = s.GetChunk(id)
	require.NoError(t, err)

	_, err = s.GetChunk(idInvalid)
	require.IsType(t, ChunkInvalid{}, err)
	_, err = s.GetChunk(idBlank)
	require.IsType(t, ChunkInvalid{}, err)

	// Run the verify with repair enabled which should get rid of the invalid and blank chunks
	err = s.Verify(context.Background(), 1, true, io.Discard)
	require.NoError(t, err)

	// Let's see if we can still retrieve the good chunk and get Not Found for the others
	_, err = s.GetChunk(id)
	require.NoError(t, err)

	_, err = s.GetChunk(idInvalid)
	require.IsType(t, ChunkMissing{}, err)
	_, err = s.GetChunk(idBlank)
	require.IsType(t, ChunkMissing{}, err)
}

// A read failure that isn't "file does not exist" must be reported to the
// caller, not turned into a misleading ChunkInvalid or, with SkipVerify, a
// chunk holding partial data.
func TestLocalStoreGetChunkReadError(t *testing.T) {
	store := t.TempDir()

	s, err := NewLocalStore(store, StoreOptions{SkipVerify: true})
	require.NoError(t, err)

	// Put a directory where the chunk file is expected, making os.ReadFile
	// fail with an error other than IsNotExist on all platforms
	id := NewChunk([]byte("some data")).ID()
	_, p := s.nameFromID(id)
	require.NoError(t, os.MkdirAll(p, 0755))

	_, err = s.GetChunk(id)
	require.Error(t, err)
	require.NotErrorAs(t, err, &ChunkMissing{})
	require.NotErrorAs(t, err, &ChunkInvalid{})
}

func TestLocalStoreKeyMismatch(t *testing.T) {
	store := t.TempDir()

	// Build 2 stores accessing the same files but with different keys
	s1, err := NewLocalStore(store,
		StoreOptions{
			Encryption:    true,
			EncryptionKey: testEncryptionKey,
		},
	)
	require.NoError(t, err)
	s2, err := NewLocalStore(store,
		StoreOptions{
			Encryption:    true,
			EncryptionKey: otherEncryptionKey,
		},
	)
	require.NoError(t, err)

	// Make up some data and store it using the first key
	dataIn := []byte("some data")

	chunkIn := NewChunk(dataIn)
	id := chunkIn.ID()

	err = s1.StoreChunk(chunkIn)
	require.NoError(t, err)

	// Pull the data with the right key and compare it
	chunkOut, err := s1.GetChunk(id)
	require.NoError(t, err)
	dataOut, err := chunkOut.Data()
	require.NoError(t, err)
	require.Equal(t, dataIn, dataOut)

	// Try to get the chunk with a different key, expect a not-found
	// since the chunk extensions are different for different keys.
	_, err = s2.GetChunk(id)
	require.Error(t, err)
	require.ErrorAs(t, err, &ChunkMissing{})
}

// walkContext runs a function each time Verify is about to feed a file to its workers
type walkContext struct {
	context.Context
	onFile func()
}

func (c walkContext) Done() <-chan struct{} {
	c.onFile()
	return c.Context.Done()
}

// A chunk that something else deletes while Verify runs is not a bad chunk.
func TestLocalStoreVerifyChunkDeleted(t *testing.T) {
	s, err := NewLocalStore(t.TempDir(), StoreOptions{})
	require.NoError(t, err)
	chunk := NewChunk([]byte("some data"))
	require.NoError(t, s.StoreChunk(chunk))
	_, name := s.nameFromID(chunk.ID())

	files := 0
	ctx := walkContext{context.Background(), func() {
		files++
		if files == 3 { // after the base and the chunk's directory
			require.NoError(t, os.Remove(name))
		}
	}}
	require.NoError(t, s.Verify(ctx, 1, false, io.Discard))
	require.NoFileExists(t, name)
}
