package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/folbricht/desync"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func init() {
	stderr = io.Discard // no progress bar, or errors from servers
}

// runCommand runs a command without showing its output.
func runCommand(newCommand func(context.Context) *cobra.Command, args ...string) error {
	cmd := newCommand(context.Background())
	cmd.SetArgs(args)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	_, err := cmd.ExecuteC()
	return err
}

// loadConfig uses a config file with the given content for the rest of the test.
func loadConfig(t *testing.T, content string) {
	t.Helper()
	oldCfgFile, oldCfg := cfgFile, cfg
	t.Cleanup(func() { cfgFile, cfg = oldCfgFile, oldCfg })
	cfgFile, cfg = filepath.Join(t.TempDir(), "config.json"), Config{}
	require.NoError(t, os.WriteFile(cfgFile, []byte(content), 0644))
	initConfig()
}

// startServer runs a server command until the end of the test, and returns its
// address.
func startServer(t *testing.T, newCommand func(context.Context) *cobra.Command, args ...string) string {
	t.Helper()
	addr := freeLocalAddr(t)
	startServerOnAddr(t, addr, newCommand, args...)
	return addr
}

// freeLocalAddr finds a free local address with a port that can be used to
// run a server on.
func freeLocalAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// startServerOnAddr is like startServer, for a given address. The server
// goroutine reads package globals like the config during startup, so tests that
// modify those need to do that before calling this.
func startServerOnAddr(t *testing.T, addr string, newCommand func(context.Context) *cobra.Command, args ...string) {
	t.Helper()

	// Flush any handlers that were registered in the default mux before
	http.DefaultServeMux = &http.ServeMux{}

	ctx, cancel := context.WithCancel(context.Background())
	cmd := newCommand(ctx)
	cmd.SetArgs(append(args, "-l", addr))
	var serverErr error
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		_, serverErr = cmd.ExecuteC()
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})

	// Wait for it to accept connections
	for start := time.Now(); ; time.Sleep(5 * time.Millisecond) {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			_ = conn.Close()
			return
		}
		select {
		case <-stopped:
			require.FailNow(t, "server failed to start", "%v", serverErr)
		default:
		}
		require.Less(t, time.Since(start), 10*time.Second, "server didn't start: %v", err)
	}
}

// storedChunks returns the IDs of the (compressed) chunks in a local store.
func storedChunks(t *testing.T, store string) map[string]struct{} {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(store, "*", "*.cacnk"))
	require.NoError(t, err)
	ids := make(map[string]struct{})
	for _, f := range files {
		ids[strings.TrimSuffix(filepath.Base(f), ".cacnk")] = struct{}{}
	}
	return ids
}

// indexedChunks returns the IDs of the chunks in one or more indexes.
func indexedChunks(t *testing.T, indexes ...string) map[string]struct{} {
	t.Helper()
	ids := make(map[string]struct{})
	for _, name := range indexes {
		b, err := os.ReadFile(name)
		require.NoError(t, err)
		index, err := desync.IndexFromReader(bytes.NewReader(b))
		require.NoError(t, err)
		for _, c := range index.Chunks {
			ids[c.ID.String()] = struct{}{}
		}
	}
	return ids
}
