package desync

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

// cancelProgressBar calls a function once progress is made for the nth time. Any
// further progress has to wait for that, or the rest of the work could be done by
// then.
type cancelProgressBar struct {
	NullProgressBar
	n      int
	mu     sync.Mutex
	calls  int
	cancel func()
}

func (p *cancelProgressBar) Add(int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.calls == p.n {
		p.cancel()
	}
	return 0
}

func (p *cancelProgressBar) Increment() int { return p.Add(1) }

// TestInterrupted has operations that work on a list of chunks stopped part way
// through, which isn't a success. The test fails if any goroutine is left behind.
func TestInterrupted(t *testing.T) {
	const (
		numChunks = 1000
		chunkSize = 16
	)
	name := filepath.Join(t.TempDir(), "blob")
	blob := make([]byte, numChunks*chunkSize)
	var (
		index Index
		ids   []ChunkID
	)
	src := &TestStore{}
	for i := range numChunks {
		b := blob[i*chunkSize : (i+1)*chunkSize]
		b[0], b[1] = byte(i>>8), byte(i)
		chunk := NewChunk(b)
		require.NoError(t, src.StoreChunk(chunk))
		ids = append(ids, chunk.ID())
		index.Chunks = append(index.Chunks, IndexChunk{ID: chunk.ID(), Start: uint64(i * chunkSize), Size: chunkSize})
	}
	require.NoError(t, os.WriteFile(name, blob, 0644))

	storeErr := errors.New("store failed")
	dst := func(err error) WriteStore {
		return &TestStore{StoreChunkFunc: func(*Chunk) error { return err }}
	}

	tests := map[string]func(ctx context.Context, storeErr error, pb ProgressBar) error{
		"chop": func(ctx context.Context, err error, pb ProgressBar) error {
			return ChopFile(ctx, name, index.Chunks, dst(err), 10, pb)
		},
		"copy": func(ctx context.Context, err error, pb ProgressBar) error {
			return Copy(ctx, ids, src, dst(err), 10, pb)
		},
		"verify index": func(ctx context.Context, err error, pb ProgressBar) error {
			if err != nil { // There is no store, but the file can be wrong
				bad := Index{Chunks: append([]IndexChunk{}, index.Chunks...)}
				bad.Chunks[0].ID = ChunkID{}
				if VerifyIndex(ctx, name, bad, 10, pb) == nil {
					return nil
				}
				return err
			}
			return VerifyIndex(ctx, name, index, 10, pb)
		},
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				// Not interrupted
				require.NoError(t, run(ctx, nil, NullProgressBar{}))
				require.ErrorIs(t, run(ctx, storeErr, NullProgressBar{}), storeErr)

				// Interrupted part way through
				require.ErrorIs(t, run(ctx, nil, &cancelProgressBar{n: 10, cancel: cancel}), Interrupted{})

				// Interrupted before it started
				require.ErrorIs(t, run(ctx, nil, NullProgressBar{}), Interrupted{})
			})
		})
	}
}

// TestUnreadableFile confirms that a file that can't be opened is an error, even
// without any chunks to read from it.
func TestUnreadableFile(t *testing.T) {
	name := filepath.Join(t.TempDir(), "missing")
	synctest.Test(t, func(t *testing.T) {
		for _, chunks := range [][]IndexChunk{nil, make([]IndexChunk, 100)} {
			err := ChopFile(context.Background(), name, chunks, &TestStore{}, 4, NullProgressBar{})
			require.ErrorContains(t, err, "unable to open file")
		}
	})
}
