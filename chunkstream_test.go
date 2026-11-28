package desync

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// testChunker produces a number of small chunks, all different, followed by
// either an error or the end of the stream.
type testChunker struct {
	chunks, pos int
	err         error
}

func (c *testChunker) Next() (uint64, []byte, error) {
	if c.pos >= c.chunks {
		return uint64(c.pos) * 2, nil, c.err
	}
	b := []byte{byte(c.pos >> 8), byte(c.pos)}
	c.pos++
	return uint64(c.pos-1) * 2, b, nil
}

func (c *testChunker) Advance(int) error { return errors.New("not supported") }
func (c *testChunker) Reset(io.Reader) error {
	return errors.New("not supported")
}
func (c *testChunker) Min() uint64 { return 2 }
func (c *testChunker) Avg() uint64 { return 2 }
func (c *testChunker) Max() uint64 { return 2 }

// TestChunkStreamStopped has ChunkStream stop before all chunks are stored, for
// different reasons. The reason is what should be returned, and only after all
// workers are done. The test fails if any goroutine is left behind.
func TestChunkStreamStopped(t *testing.T) {
	chunkerErr := errors.New("chunker failed")
	storeErr := errors.New("store failed")

	tests := map[string]struct {
		chunks     int
		chunkerErr error
		failAt     int32 // call to StoreChunk that fails
		cancelAt   int32 // call to StoreChunk that cancels the context
		expected   error
	}{
		"complete":                 {chunks: 100},
		"empty":                    {chunks: 0},
		"chunker error":            {chunks: 100, chunkerErr: chunkerErr, expected: chunkerErr},
		"chunker error right away": {chunks: 0, chunkerErr: chunkerErr, expected: chunkerErr},
		"store error":              {chunks: 100, failAt: 50, expected: storeErr},
		"store error at the end":   {chunks: 100, failAt: 100, expected: storeErr},
		"interrupted":              {chunks: 100, cancelAt: 50, expected: Interrupted{}},
		"interrupted right away":   {chunks: 100, cancelAt: 1, expected: Interrupted{}},
		"interrupted at the end":   {chunks: 100, cancelAt: 100},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var started, active atomic.Int32
				s := &TestStore{
					StoreChunkFunc: func(chunk *Chunk) error {
						active.Add(1)
						defer active.Add(-1)
						n := started.Add(1)
						time.Sleep(time.Second)
						if n == test.cancelAt {
							cancel()
						}
						if n == test.failAt {
							return storeErr
						}
						return nil
					},
				}
				c := &testChunker{chunks: test.chunks, err: test.chunkerErr}
				index, err := ChunkStream(ctx, c, s, 4)
				require.Zero(t, active.Load(), "workers are still writing to the store")
				if test.expected != nil {
					require.ErrorIs(t, err, test.expected)
					require.Empty(t, index.Chunks)
					return
				}
				require.NoError(t, err)
				require.Len(t, index.Chunks, test.chunks)
				for i, chunk := range index.Chunks {
					require.Equal(t, uint64(i*2), chunk.Start)
				}
			})
		})
	}
}
