package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCacheCommand(t *testing.T) {
	const blob1, blob2 = "testdata/blob1.caibx", "testdata/blob2.caibx"
	ids, idFile := chunksToIgnore(t)
	for _, test := range []struct {
		name          string
		args          []string
		indexes       []string
		ignoreIndexes []string
		ignoreChunks  []string
	}{
		{name: "single store, single index",
			args: []string{"-s", "testdata/blob1.store"}, indexes: []string{blob1}},
		{name: "multiple stores, single index",
			args: []string{"-s", "testdata/blob2.store", "-s", "testdata/blob1.store"}, indexes: []string{blob1}},
		{name: "multiple stores, multiple indexes",
			args: []string{"-s", "testdata/blob1.store", "-s", "testdata/blob2.store"}, indexes: []string{blob1, blob2}},
		{name: "ignore index",
			args: []string{"-s", "testdata/blob1.store", "--ignore", blob2}, indexes: []string{blob1},
			ignoreIndexes: []string{blob2}},
		{name: "ignore chunks",
			args: []string{"-s", "testdata/blob1.store", "--ignore-chunks", idFile}, indexes: []string{blob1},
			ignoreChunks: ids},
	} {
		t.Run(test.name, func(t *testing.T) {
			expected := indexedChunks(t, test.indexes...)
			for id := range indexedChunks(t, test.ignoreIndexes...) {
				delete(expected, id)
			}
			for _, id := range test.ignoreChunks {
				delete(expected, id)
			}
			require.NotEmpty(t, expected)

			cache := t.TempDir()
			args := append(test.args, "-c", cache)
			require.NoError(t, runCommand(newCacheCommand, append(args, test.indexes...)...))
			require.Equal(t, expected, storedChunks(t, cache))
		})
	}
}
