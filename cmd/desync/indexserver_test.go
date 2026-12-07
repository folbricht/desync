package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestIndexServerReadCommand(t *testing.T) {
	// Start a read-only server
	addr := startServer(t, newIndexServerCommand, "-s", "testdata")

	// Run a "list-chunks" command on a valid index to confirm it can be read
	listCmd := newListCommand(context.Background())
	listCmd.SetArgs([]string{fmt.Sprintf("http://%s/blob1.caibx", addr)})
	stdout = io.Discard
	listCmd.SetOut(io.Discard)
	listCmd.SetErr(io.Discard)
	_, err := listCmd.ExecuteC()
	require.NoError(t, err)

	// The index server should not be serving up arbitrary files from disk even if
	// they're in the store. Try to HTTP GET a non-index file expecting a 400 from
	// the server.
	resp, err := http.Get(fmt.Sprintf("http://%s/blob1", addr))
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// This server shouldn't allow writing. Confirm by trying to chunk a file with
	// the "make" command and storing a new index on the index server.
	makeCmd := newMakeCommand(context.Background())
	makeCmd.SetArgs([]string{fmt.Sprintf("http://%s/new.caibx", addr), "testdata/blob1"})
	makeCmd.SetOut(io.Discard)
	makeCmd.SetErr(io.Discard)
	_, err = makeCmd.ExecuteC()
	require.Error(t, err)
	require.Contains(t, err.Error(), "writing to upstream")
}

func TestIndexServerWriteCommand(t *testing.T) {
	// Create an empty store to be used for writing
	store := t.TempDir()

	// Start a read-write server
	addr := startServer(t, newIndexServerCommand, "-s", store, "-w")

	// This server should allow writing. Confirm by trying to chunk a file with
	// the "make" command and storing a new index on the index server.
	makeCmd := newMakeCommand(context.Background())
	makeCmd.SetArgs([]string{fmt.Sprintf("http://%s/new.caibx", addr), "testdata/blob1"})
	makeCmd.SetOut(io.Discard)
	makeCmd.SetErr(io.Discard)
	_, err := makeCmd.ExecuteC()
	require.NoError(t, err)

	// The index server should not accept arbitrary (non-index) files.
	req, _ := http.NewRequest("PUT", fmt.Sprintf("http://%s/invalid.caibx", addr), strings.NewReader("invalid"))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusUnsupportedMediaType, resp.StatusCode)
}

// TestIndexServerPathTraversal ensures the index server rejects index names
// derived from request paths that contain path separators. A backslash is a
// path separator on Windows but not on POSIX; path.Base (forward-slash only)
// leaves it intact, so without validation a payload like
// "/..%5Cevil.caibx" would escape the store directory on a Windows host.
// The handler-level check rejects "/" and "\" regardless of host OS, so this
// test asserts a flat 400 (and that nothing is written outside the store) on
// all platforms.
func TestIndexServerPathTraversal(t *testing.T) {
	base := t.TempDir()
	store := filepath.Join(base, "store")
	require.NoError(t, os.Mkdir(store, 0755))
	index, err := os.Open("testdata/blob1.caibx")
	require.NoError(t, err)
	defer index.Close()

	addr := startServer(t, newIndexServerCommand, "-s", store, "-w")
	traversalURL := fmt.Sprintf("http://%s/..%%5Cevil.caibx", addr)

	// PUT must be rejected with 400 and must not write anything. The file would
	// be next to the store on Windows, and in it on others.
	req, _ := http.NewRequest("PUT", traversalURL, index)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	files, err := filepath.Glob(filepath.Join(base, "*", "*"))
	require.NoError(t, err)
	require.Empty(t, files)
	require.NoFileExists(t, filepath.Join(base, "evil.caibx"))

	// GET and HEAD must also return a flat 400, leaking no file-existence
	// information (no 404-vs-400 oracle).
	resp, err = http.Get(traversalURL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	req, _ = http.NewRequest("HEAD", traversalURL, nil)
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// TestIndexServerHead confirms HEAD accurately reflects index existence: an
// existing index returns 200 OK, a missing one returns 404 Not Found. This
// guards against the response inversion that previously made HEAD-before-PUT
// clients clobber existing indexes.
func TestIndexServerHead(t *testing.T) {
	addr := startServer(t, newIndexServerCommand, "-s", "testdata")

	// Existing index -> 200 OK
	req, _ := http.NewRequest("HEAD", fmt.Sprintf("http://%s/blob1.caibx", addr), nil)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// Missing index -> 404 Not Found
	req, _ = http.NewRequest("HEAD", fmt.Sprintf("http://%s/does-not-exist.caibx", addr), nil)
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// The options to secure a server have to be passed on to it.
func TestServerAuthorization(t *testing.T) {
	const auth = "Bearer secret"
	status := func(t *testing.T, method, url, auth string) int {
		t.Helper()
		req, err := http.NewRequest(method, url, strings.NewReader("some data"))
		require.NoError(t, err)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode
	}

	t.Run("chunk-server", func(t *testing.T) {
		store := t.TempDir()
		addr := startServer(t, newChunkServerCommand, "-s", store, "-w", "-u", "--skip-verify-write=false", "--authorization", auth)
		chunk := "http://" + addr + "/0000/" + strings.Repeat("0", 64)
		require.Equal(t, http.StatusUnauthorized, status(t, http.MethodGet, chunk, ""))
		require.Equal(t, http.StatusNotFound, status(t, http.MethodGet, chunk, auth))

		// Doesn't match the chunk ID
		require.Equal(t, http.StatusUnauthorized, status(t, http.MethodPut, chunk, ""))
		require.Equal(t, http.StatusBadRequest, status(t, http.MethodPut, chunk, auth))
	})

	t.Run("index-server", func(t *testing.T) {
		t.Setenv("DESYNC_HTTP_AUTH", auth)
		addr := startServer(t, newIndexServerCommand, "-s", "testdata")
		index := "http://" + addr + "/blob1.caibx"
		require.Equal(t, http.StatusUnauthorized, status(t, http.MethodGet, index, ""))
		require.Equal(t, http.StatusOK, status(t, http.MethodGet, index, auth))
	})
}

// A server that fails to start has to report that. Without it, a service that
// never came up looks like a clean shutdown to whatever supervises it.
func TestServerStartFailure(t *testing.T) {
	// Hold on to an address so the servers can't bind to it
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	for _, test := range []struct {
		name    string
		command func(context.Context) *cobra.Command
	}{
		{"chunk-server", newChunkServerCommand},
		{"index-server", newIndexServerCommand},
	} {
		t.Run(test.name, func(t *testing.T) {
			http.DefaultServeMux = &http.ServeMux{}
			cmd := test.command(context.Background())
			cmd.SetArgs([]string{"-s", t.TempDir(), "-l", l.Addr().String()})
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			_, err := cmd.ExecuteC()
			require.ErrorContains(t, err, l.Addr().String())
		})
	}
}
