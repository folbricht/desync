// Package storetest has tests that are shared by different stores.
package storetest

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/folbricht/desync"
	"github.com/stretchr/testify/require"
)

// Bucket is the content of a fake object store. Tests need to provide a server
// for it that implements the protocol of the store.
type Bucket struct {
	mu       sync.Mutex
	objects  map[string]struct{}
	failList bool // fail to list anything after the first page
	failFrom int  // fail to delete the nth object, and any after that, if not 0
	deleted  int
}

// List returns the objects that start with prefix, two at a time, along with a
// token used to get the next ones. The token is blank at the end of the list.
func (b *Bucket) List(prefix, token string) (names []string, next string, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failList && token != "" {
		return nil, "", errors.New("failed to list objects")
	}
	for _, name := range slices.Sorted(maps.Keys(b.objects)) {
		if !strings.HasPrefix(name, prefix) || name <= token {
			continue
		}
		if len(names) == 2 {
			return names, names[1], nil
		}
		names = append(names, name)
	}
	return names, "", nil
}

// Delete removes an object.
func (b *Bucket) Delete(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deleted++
	if b.failFrom != 0 && b.deleted >= b.failFrom {
		return errors.New("failed to delete object")
	}
	delete(b.objects, name)
	return nil
}

func (b *Bucket) content() map[string]struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return maps.Clone(b.objects)
}

// TestPrune confirms that a store in a bucket deletes the chunks that aren't used
// when pruned, and nothing else. newStore is called with the prefix of the store
// in the bucket, which is either blank or ends in a slash.
func TestPrune(t *testing.T, newStore func(t *testing.T, b *Bucket, prefix string, opt desync.StoreOptions) desync.PruneStore) {
	keep := desync.ChunkID{1}
	unused := []desync.ChunkID{{2}, {3}, {4}, {5}}
	object := func(prefix string, id desync.ChunkID, extension string) string {
		return prefix + id.String()[:4] + "/" + id.String() + extension
	}

	for name, test := range map[string]struct {
		prefix    string
		opt       desync.StoreOptions
		extension string // of chunks in the store
		other     string // of chunks in another format
	}{
		"with prefix":    {prefix: "a/b/", extension: ".cacnk"},
		"without prefix": {extension: ".cacnk"},
		"uncompressed":   {prefix: "a/b/", opt: desync.StoreOptions{Uncompressed: true}, other: ".cacnk"},
	} {
		t.Run(name, func(t *testing.T) {
			expected := map[string]struct{}{
				object(test.prefix, keep, test.extension):                   {},
				object(test.prefix, unused[0], test.other):                  {},
				object(test.prefix+"c/", unused[0], test.extension):         {}, // store in this one
				object("z/", unused[0], test.extension):                     {}, // store elsewhere
				object("a/bb/", unused[0], test.extension):                  {}, // with a similar name
				test.prefix + "0000/" + unused[0].String() + test.extension: {}, // wrong directory
				test.prefix + "index.caibx":                                 {},
			}
			b := &Bucket{objects: maps.Clone(expected)}
			for _, id := range unused {
				b.objects[object(test.prefix, id, test.extension)] = struct{}{}
			}
			s := newStore(t, b, test.prefix, test.opt)
			require.NoError(t, s.Prune(context.Background(), map[desync.ChunkID]struct{}{keep: {}}))
			require.Equal(t, expected, b.content())
		})
	}

	// It fails if it can't look at all chunks, or delete them
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, test := range map[string]struct {
		ctx      context.Context
		failList bool
		failFrom int
		left     int // objects after it failed
	}{
		"fails to list":   {ctx: context.Background(), failList: true, left: 2},
		"fails to delete": {ctx: context.Background(), failFrom: 2, left: 3},
		"cancelled":       {ctx: cancelled, left: 4},
	} {
		t.Run(name, func(t *testing.T) {
			b := &Bucket{objects: make(map[string]struct{}), failList: test.failList, failFrom: test.failFrom}
			for _, id := range unused {
				b.objects[object("", id, ".cacnk")] = struct{}{}
			}
			s := newStore(t, b, "", desync.StoreOptions{})
			require.Error(t, s.Prune(test.ctx, nil))
			require.Len(t, b.content(), test.left)
		})
	}
}
