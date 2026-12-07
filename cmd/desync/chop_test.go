package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChopCommand(t *testing.T) {
	ids, idFile := chunksToIgnore(t)
	for _, test := range []struct {
		name          string
		args          []string
		ignoreIndexes []string
		ignoreChunks  []string
	}{
		{name: "all chunks"},
		{name: "ignore index", args: []string{"--ignore", "testdata/blob2.caibx"},
			ignoreIndexes: []string{"testdata/blob2.caibx"}},
		{name: "ignore chunks", args: []string{"--ignore-chunks", idFile},
			ignoreChunks: ids},
		{name: "ignore index and chunks", args: []string{"--ignore", "testdata/blob2.caibx", "--ignore-chunks", idFile},
			ignoreIndexes: []string{"testdata/blob2.caibx"}, ignoreChunks: ids},
	} {
		t.Run(test.name, func(t *testing.T) {
			expected := indexedChunks(t, "testdata/blob1.caibx")
			for id := range indexedChunks(t, test.ignoreIndexes...) {
				delete(expected, id)
			}
			for _, id := range test.ignoreChunks {
				delete(expected, id)
			}
			require.NotEmpty(t, expected)

			store := t.TempDir()
			require.NoError(t, runCommand(newChopCommand, append(test.args, "-s", store, "testdata/blob1.caibx", "testdata/blob1")...))
			require.Equal(t, expected, storedChunks(t, store))
		})
	}
}

// chunksToIgnore returns the IDs of two chunks, one that blob1 and blob2 share and
// one that only blob1 has, and the name of a file that lists them.
func chunksToIgnore(t *testing.T) ([]string, string) {
	t.Helper()
	blob2 := indexedChunks(t, "testdata/blob2.caibx")
	var shared, unique string
	for _, id := range slices.Sorted(maps.Keys(indexedChunks(t, "testdata/blob1.caibx"))) {
		if _, ok := blob2[id]; ok {
			shared = id
		} else {
			unique = id
		}
	}
	require.NotEmpty(t, shared)
	require.NotEmpty(t, unique)
	file := filepath.Join(t.TempDir(), "ids")
	require.NoError(t, os.WriteFile(file, []byte(shared+"\n\n  "+unique+"  \n"), 0644))
	return []string{shared, unique}, file
}

func TestChopErrors(t *testing.T) {
	invalidIDs := filepath.Join(t.TempDir(), "ids")
	require.NoError(t, os.WriteFile(invalidIDs, []byte("not an ID\n"), 0644))

	for _, test := range []struct {
		name string
		args []string
	}{
		{"without store", nil},
		{"invalid store", []string{"-s", filepath.Join(t.TempDir(), "desync")}},
		{"missing index to ignore", []string{"-s", t.TempDir(), "--ignore", "testdata/missing.caibx"}},
		{"missing file with chunks to ignore", []string{"-s", t.TempDir(), "--ignore-chunks", "testdata/missing"}},
		{"invalid chunks to ignore", []string{"-s", t.TempDir(), "--ignore-chunks", invalidIDs}},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Error(t, runCommand(newChopCommand, append(test.args, "testdata/blob1.caibx", "testdata/blob1")...))
		})
	}
}
