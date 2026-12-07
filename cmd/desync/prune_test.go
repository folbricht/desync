package main

import (
	"io"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Chunks that aren't in an index are deleted, but only with an explicit yes. The
// prompt offers "N" as the default, so an empty line has to decline rather than
// fail.
func TestPruneCommand(t *testing.T) {
	for _, test := range []struct {
		name   string
		args   []string
		answer string
		pruned bool
	}{
		{name: "enter takes the default", answer: "\n"},
		{name: "no", answer: "n\n"},
		{name: "upper case no", answer: "N\n"},
		{name: "closed input", answer: ""},
		{name: "unanswerable, then closed input", answer: "maybe"},
		{name: "yes", answer: "y\n", pruned: true},
		{name: "yes after an unusable answer", answer: "maybe\ny\n", pruned: true},
		{name: "yes with surrounding space", answer: "  Y  \n", pruned: true},
		{name: "without asking", args: []string{"--yes"}, pruned: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Fill a store with the chunks of one blob, and prune those that
			// another doesn't have
			store := t.TempDir()
			require.NoError(t, runCommand(newChopCommand, "-s", store, "testdata/blob1.caibx", "testdata/blob1"))
			expected := indexedChunks(t, "testdata/blob1.caibx")
			if test.pruned {
				other := indexedChunks(t, "testdata/blob2.caibx")
				maps.DeleteFunc(expected, func(id string, _ struct{}) bool {
					_, ok := other[id]
					return !ok
				})
			}

			oldStdin, oldStdout := stdin, stdout
			t.Cleanup(func() { stdin, stdout = oldStdin, oldStdout })
			stdin = strings.NewReader(test.answer)
			stdout = io.Discard

			require.NoError(t, runCommand(newPruneCommand, append(test.args, "-s", store, "testdata/blob2.caibx")...))
			require.Equal(t, expected, storedChunks(t, store))
		})
	}
}

// An index read from STDIN leaves nothing for the prompt to read, so the
// command has to say so instead of asking.
func TestPruneCommandIndexFromStdin(t *testing.T) {
	require.ErrorContains(t, runCommand(newPruneCommand, "-s", t.TempDir(), "-"), "--yes")
}
