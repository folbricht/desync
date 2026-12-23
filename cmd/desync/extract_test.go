package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/folbricht/desync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExtractCommand(t *testing.T) {
	// Read the whole expected blob from disk
	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)

	// Now prepare several files used to extract into
	outDir := t.TempDir()
	out1 := filepath.Join(outDir, "out1") // Doesn't exit
	out2 := filepath.Join(outDir, "out2") // Exists, but different content
	require.NoError(t, os.WriteFile(out2, []byte{0, 1, 2, 3}, 0644))
	out3 := filepath.Join(outDir, "out3") // Exist and complete match
	require.NoError(t, os.WriteFile(out3, expected, 0644))

	for _, test := range []struct {
		name   string
		args   []string
		output string
	}{
		{"extract to new file",
			[]string{"--store", "testdata/blob1.store", "testdata/blob1.caibx"}, out1},
		{"extract to exiting file with overwrite",
			[]string{"--store", "testdata/blob1.store", "testdata/blob1.caibx"}, out2},
		{"extract to exiting file without overwrite", // no need for a store here, data is in the file
			[]string{"--in-place", "--store", outDir, "testdata/blob1.caibx"}, out3},
		{"extract with seed",
			[]string{"--store", "testdata/empty.store", "--seed", "testdata/blob1.caibx", "testdata/blob1.caibx"}, out1},
		{"extract with multiple seeds",
			[]string{"-s", "testdata/blob1.store", "--seed", "testdata/blob2.caibx", "--seed", "testdata/blob1.caibx", "testdata/blob1.caibx"}, out1},
		{"extract with seed directory",
			[]string{"-s", "testdata/blob1.store", "--seed-dir", "testdata", "--skip-invalid-seeds", "testdata/blob1.caibx"}, out1},
		{"extract with seed and explicit data file",
			[]string{"--store", "testdata/empty.store", "--seed", "testdata/blob1_without_data.caibx:testdata/blob1", "testdata/blob1.caibx"}, out1},
		{"extract with seed, explicit data file and unexpected seed options",
			[]string{"--store", "testdata/empty.store", "--seed", "testdata/blob1_without_data.caibx:testdata/blob1:reserved_options", "testdata/blob1.caibx"}, out1},
		{"extract with multiple stores",
			[]string{"-s", "testdata/blob2.store", "-s", "testdata/blob1.store", "testdata/blob1.caibx"}, out1},
		{"extract with adaptive concurrency",
			[]string{"-n", "-1", "-s", "testdata/blob1.store", "--seed", "testdata/blob2.caibx", "testdata/blob1.caibx"}, out1},
		{"extract with corrupted seed",
			[]string{"--store", "testdata/blob1.store", "--seed", "testdata/blob2_corrupted.caibx", "--skip-invalid-seeds", "testdata/blob1.caibx"}, out1},
		{"extract with corrupted seed and one that has all chunks",
			[]string{"--store", "testdata/empty.store", "--seed", "testdata/blob2_corrupted.caibx", "--seed", "testdata/blob1.caibx", "--skip-invalid-seeds", "testdata/blob1.caibx"}, out1},
		// Here we don't need the `--skip-invalid-seeds` because we expect the blob1 seed to always be the chosen one, being
		// a 1:1 match with the index that we want to write. So we never reach the point where we validate the corrupted seed.
		// Explicitly set blob1 seed because seed-dir skips a seed if it's the same index file we gave in input.
		{"extract with seed directory without skipping invalid seeds",
			[]string{"-s", "testdata/blob1.store", "--seed-dir", "testdata", "--seed", "testdata/blob1.caibx", "testdata/blob1.caibx"}, out1},
		// blob1_corrupted_index.caibx is a corrupted seed index that points to a valid blob1 file. By regenerating the
		// invalid seed we expect to have an index that is equal to blob1.caibx. That should be enough to do the
		// extraction without taking chunks from the store
		{"extract with corrupted seed and empty store",
			[]string{"--store", "testdata/empty.store", "--seed", "testdata/blob1_corrupted_index.caibx", "--regenerate-invalid-seeds", "testdata/blob1.caibx"}, out1},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, runCommand(newExtractCommand, append(test.args, test.output)...))

			// Compare to what we should have gotten
			got, err := os.ReadFile(test.output)
			require.NoError(t, err)
			require.Equal(t, expected, got)
		})
	}
}

// Chunks are added to the cache, and then don't have to be in the store.
func TestExtractWithCache(t *testing.T) {
	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)

	cache := t.TempDir()
	for _, store := range []string{"testdata/blob1.store", "testdata/empty.store"} {
		out := filepath.Join(t.TempDir(), "out")
		require.NoError(t, runCommand(newExtractCommand, "-s", store, "-c", cache, "testdata/blob1.caibx", out))
		got, err := os.ReadFile(out)
		require.NoError(t, err)
		require.Equal(t, expected, got)
	}
}

// A store configured with an adaptive concurrency raises the number of
// workers, but a store next to it with a fixed one still only gets as many
// concurrent requests as that allows.
func TestExtractAdaptiveNextToFixedStore(t *testing.T) {
	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)

	// The adaptive store has none of the chunks, the fixed one has them all
	empty := httptest.NewServer(http.NotFoundHandler())
	defer empty.Close()
	var inFlight, peak atomic.Int64
	files := http.FileServer(http.Dir("testdata/blob1.store"))
	full := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
		files.ServeHTTP(w, r)
	}))
	defer full.Close()

	loadConfig(t, fmt.Sprintf(`{"store-options": {"%s/": {"n": -1}, "%s/": {"n": 2}}}`, empty.URL, full.URL))

	out := filepath.Join(t.TempDir(), "out")
	require.NoError(t, runCommand(newExtractCommand, "-s", empty.URL+"/", "-s", full.URL+"/", "testdata/blob1.caibx", out))

	got, err := os.ReadFile(out)
	require.NoError(t, err)
	require.Equal(t, expected, got)
	assert.LessOrEqual(t, peak.Load(), int64(2))
}

// The output file can be a seed for its own extraction. With --in-place, its
// data is rearranged within the file. Otherwise it's an ordinary seed for the
// temporary file that replaces it at the end. The store is empty, so all data
// has to come from the seed either way.
func TestExtractWithOutputAsSeed(t *testing.T) {
	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)
	index, err := os.ReadFile("testdata/blob1.caibx")
	require.NoError(t, err)

	for _, test := range []struct {
		name string
		args func(out string) []string
	}{
		{"seed without in-place",
			func(out string) []string { return []string{"--seed", out + ".caibx"} }},
		{"seed with in-place",
			func(out string) []string { return []string{"--in-place", "--seed", out + ".caibx"} }},
		{"seed directory without in-place",
			func(out string) []string { return []string{"--seed-dir", filepath.Dir(out)} }},
		{"seed directory with in-place",
			func(out string) []string { return []string{"--in-place", "--seed-dir", filepath.Dir(out)} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The output and its index next to it. Seeds are given by index
			// only, "index:data" can't express Windows paths with a drive.
			dir := t.TempDir()
			out := filepath.Join(dir, "out")
			require.NoError(t, os.WriteFile(out, expected, 0644))
			require.NoError(t, os.WriteFile(out+".caibx", index, 0644))

			args := append([]string{"--store", "testdata/empty.store"}, test.args(out)...)
			require.NoError(t, runCommand(newExtractCommand, append(args, "testdata/blob1.caibx", out)...))

			got, err := os.ReadFile(out)
			require.NoError(t, err)
			require.Equal(t, expected, got)
		})
	}
}

func TestExtractWithFailover(t *testing.T) {
	outDir := t.TempDir()
	out := filepath.Join(outDir, "out")

	// Start a server that'll always fail
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "failed", http.StatusInternalServerError)
	}))
	defer ts.Close()

	// Use the HTTP server to simulate a failing store. It should fail over to the local store and succeed
	require.NoError(t, runCommand(newExtractCommand, "--error-retry", "0", "--store", ts.URL+"|testdata/blob1.store", "testdata/blob1.caibx", out))
}

func TestExtractWithInvalidSeeds(t *testing.T) {
	outDir := t.TempDir()
	out := filepath.Join(outDir, "out")

	for _, test := range []struct {
		name   string
		args   []string
		output string
	}{
		{"extract with corrupted seed",
			[]string{"--store", "testdata/blob1.store", "--seed", "testdata/blob2_corrupted.caibx", "testdata/blob1.caibx"}, out},
		{"extract with missing seed",
			[]string{"--store", "testdata/blob1.store", "--seed", "testdata/blob_missing", "testdata/blob1.caibx"}, out},
		{"extract with missing seed data",
			[]string{"--store", "testdata/blob1.store", "--seed", "testdata/blob2_without_data.caibx", "testdata/blob1.caibx"}, out},
		{"extract with multiple corrupted seeds",
			[]string{"--store", "testdata/empty.store", "--seed", "testdata/blob2_corrupted.caibx", "--seed", "testdata/blob1.caibx", "testdata/blob2.caibx"}, out},
		{"extract with corrupted blob1 seed and a valid seed",
			[]string{"--store", "testdata/blob2.store", "--seed", "testdata/blob1.caibx", "--seed", "testdata/blob2.caibx:testdata/blob1", "testdata/blob2.caibx"}, out},
		{"extract with corrupted blob1 seed",
			[]string{"--store", "testdata/blob2.store", "--seed", "testdata/blob1_corrupted_index.caibx", "testdata/blob2.caibx"}, out},
		{"extract with both --regenerate-invalid-seed and --skip-invalid-seeds",
			[]string{"--store", "testdata/blob1.store", "--seed", "testdata/blob1_corrupted_index.caibx", "--regenerate-invalid-seeds", "--skip-invalid-seeds", "testdata/blob1.caibx"}, out},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Error(t, runCommand(newExtractCommand, append(test.args, test.output)...))
		})
	}
}

func TestExtractInvalidRegenerationChunker(t *testing.T) {
	// Fails up front, also when no seed needs to be regenerated
	err := runCommand(newExtractCommand, "--store", "testdata/blob1.store", "--seed", "testdata/blob1.caibx", "--regenerate-invalid-seeds",
		"--index-regeneration-chunker", "fastcd", "testdata/blob1.caibx", filepath.Join(t.TempDir(), "out"))
	require.ErrorContains(t, err, "unknown chunker 'fastcd'")
}

func TestExtractCorruptedSeedIndex(t *testing.T) {
	blob, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)
	index, err := os.ReadFile("testdata/blob1.caibx")
	require.NoError(t, err)

	for name, content := range map[string][]byte{
		"empty":            {},
		"zeros":            make([]byte, len(index)),
		"truncated header": index[:20],
		"truncated table":  index[:len(index)/2],
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			seedIndex := filepath.Join(dir, "seed.caibx")
			require.NoError(t, os.WriteFile(filepath.Join(dir, "seed"), blob, 0644))
			require.NoError(t, os.WriteFile(seedIndex, content, 0644))
			out := filepath.Join(t.TempDir(), "out")

			for _, seedArgs := range [][]string{{"--seed", seedIndex}, {"--seed-dir", dir}} {
				extract := func(store string, args ...string) error {
					args = append(args, "--store", store, "testdata/blob1.caibx", out)
					return runCommand(newExtractCommand, append(args, seedArgs...)...)
				}

				// Fails by default
				var invalid desync.IndexInvalid
				require.ErrorAs(t, extract("testdata/blob1.store"), &invalid)

				// All chunks have to come from the regenerated seed
				require.NoError(t, extract("testdata/empty.store", "--regenerate-invalid-seeds"))
				got, err := os.ReadFile(out)
				require.NoError(t, err)
				require.Equal(t, blob, got)
				require.NoError(t, os.Remove(out))

				// Without the seed, all chunks have to come from the store
				require.Error(t, extract("testdata/empty.store", "--skip-invalid-seeds"))
				require.NoError(t, extract("testdata/blob1.store", "--skip-invalid-seeds"))
				got, err = os.ReadFile(out)
				require.NoError(t, err)
				require.Equal(t, blob, got)
				require.NoError(t, os.Remove(out))
			}

			// The index on disk is left alone
			got, err := os.ReadFile(seedIndex)
			require.NoError(t, err)
			require.Equal(t, content, got)
		})
	}
}

func TestExtractMissingSeedIndex(t *testing.T) {
	// Likely a mistake in the arguments, not something to skip or regenerate
	for _, flag := range []string{"--regenerate-invalid-seeds", "--skip-invalid-seeds"} {
		err := runCommand(newExtractCommand, "--store", "testdata/blob1.store", flag,
			"--seed", filepath.Join(t.TempDir(), "missing.caibx")+":testdata/blob1", "testdata/blob1.caibx", filepath.Join(t.TempDir(), "out"))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}
