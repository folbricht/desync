package main

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/folbricht/desync"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// Commands that are interrupted before they're done don't succeed, what they
// have printed up to that point isn't everything.
func TestInterruptedCommands(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for name, test := range map[string]struct {
		cmd  func(context.Context) *cobra.Command
		args []string
	}{
		"cache":                {newCacheCommand, []string{"-s", "testdata/blob1.store", "-c", t.TempDir(), "testdata/blob1.caibx"}},
		"chop":                 {newChopCommand, []string{"-s", t.TempDir(), "testdata/blob1.caibx", "testdata/blob1"}},
		"chunk":                {newChunkCommand, []string{"testdata/blob1"}},
		"info":                 {newInfoCommand, []string{"-s", "testdata/blob1.store", "testdata/blob1.caibx"}},
		"info with a seed":     {newInfoCommand, []string{"--seed", "testdata/blob1.caibx", "testdata/blob1.caibx"}},
		"inspect-chunks":       {newInspectChunksCommand, []string{"-s", "testdata/blob1.store", "testdata/blob1.caibx"}},
		"list-chunks":          {newListCommand, []string{"testdata/blob1.caibx"}},
		"verify-index":         {newVerifyIndexCommand, []string{"testdata/blob1.caibx", "testdata/blob1"}},
		"make without a store": {newMakeCommand, []string{t.TempDir() + "/blob1.caibx", "testdata/blob1"}},
	} {
		t.Run(name, func(t *testing.T) {
			oldStdout := stdout
			t.Cleanup(func() { stdout = oldStdout })
			stdout = new(bytes.Buffer)

			cmd := test.cmd(ctx)
			cmd.SetArgs(test.args)
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			_, err := cmd.ExecuteC()
			require.ErrorIs(t, err, desync.Interrupted{})
		})
	}
}
