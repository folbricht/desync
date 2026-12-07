package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChunkServerReadCommand(t *testing.T) {
	outdir := t.TempDir()

	// Start a read-only server
	addr := startServer(t, newChunkServerCommand, "-s", "testdata/blob1.store")
	store := fmt.Sprintf("http://%s/", addr)

	// Run an "extract" command to confirm the chunk server provides chunks
	extractCmd := newExtractCommand(context.Background())
	extractCmd.SetArgs([]string{"-s", store, "testdata/blob1.caibx", filepath.Join(outdir, "blob")})
	stdout = io.Discard
	extractCmd.SetOut(io.Discard)
	extractCmd.SetErr(io.Discard)
	_, err := extractCmd.ExecuteC()
	require.NoError(t, err)

	// The server should not be serving up arbitrary files from disk. Expect a 400 error
	resp, err := http.Get(store + "somefile")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// Asking for a chunk that doesn't exist should return 404
	resp, err = http.Get(store + "0000/0000000000000000000000000000000000000000000000000000000000000000.cacnk")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// This server shouldn't allow writing. Confirm by trying to chunk a file with
	// the "chop" command and storing the chunks there.
	chopCmd := newChopCommand(context.Background())
	chopCmd.SetArgs([]string{"-s", store, "testdata/blob2.caibx", "testdata/blob2"})
	chopCmd.SetOut(io.Discard)
	chopCmd.SetErr(io.Discard)
	_, err = chopCmd.ExecuteC()
	require.Error(t, err)
	require.Contains(t, err.Error(), "writing to upstream")
}

func TestChunkServerWriteCommand(t *testing.T) {
	outdir := t.TempDir()

	// Start a (writable) server
	addr := startServer(t, newChunkServerCommand, "-s", outdir, "-w")
	store := fmt.Sprintf("http://%s/", addr)

	// Run a "chop" command to confirm the chunk server can be used to write chunks
	chopCmd := newChopCommand(context.Background())
	chopCmd.SetArgs([]string{"-s", store, "testdata/blob1.caibx", "testdata/blob1"})
	chopCmd.SetOut(io.Discard)
	chopCmd.SetErr(io.Discard)
	_, err := chopCmd.ExecuteC()
	require.NoError(t, err)

	// The server should not accept arbitrary (non-chunk) files.
	req, _ := http.NewRequest("PUT", store+"somefile", strings.NewReader("invalid"))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestChunkServerTLS(t *testing.T) {
	serverCert := []string{"--key", "testdata/server.key", "--cert", "testdata/server.crt"}
	mutual := append([]string{"--mutual-tls", "--client-ca", "testdata/ca.crt"}, serverCert...)
	clientCert := []string{"--client-key", "testdata/client.key", "--client-cert", "testdata/client.crt"}
	ca := []string{"--ca-cert", "testdata/ca.crt"}

	for _, test := range []struct {
		name    string
		server  []string
		client  []string
		allowed bool
	}{
		{"trusted CA", serverCert, ca, true},
		{"any certificate", serverCert, []string{"--trust-insecure"}, true},
		{"unknown CA", serverCert, nil, false},
		{"mutual", mutual, append(clientCert, ca...), true},
		{"mutual without client certificate", mutual, ca, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			addr := startServer(t, newChunkServerCommand, append(test.server, "-s", "testdata/blob1.store")...)
			_, port, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			args := append([]string{"--error-retry", "0", "-s", "https://localhost:" + port + "/"}, test.client...)
			err = runCommand(newExtractCommand, append(args, "testdata/blob1.caibx", filepath.Join(t.TempDir(), "blob1"))...)
			if test.allowed {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// randomEncryptionKey returns a new hex-encoded 256-bit chunk encryption key.
func randomEncryptionKey(t *testing.T) string {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	return hex.EncodeToString(key)
}

func TestChunkServerEncryption(t *testing.T) {
	outdir := t.TempDir()
	testEncryptionKey := randomEncryptionKey(t)
	addr := freeLocalAddr(t)
	store := fmt.Sprintf("http://%s/", addr)

	// Build a client config. The client needs to be setup to talk to the HTTP chunk server
	// compressed+encrypted. Create a temp JSON config for that HTTP store and load it.
	// This has to happen before the server starts since its goroutine reads the same
	// config globals.
	loadConfig(t, fmt.Sprintf(`{"store-options": {"%s":{"encryption": true, "encryption-key": "%s"}}}`, store, testEncryptionKey))

	// Start a (writable) server, it'll expect compressed+encrypted chunks over
	// the wire while storing them only compressed in the local store
	startServerOnAddr(t, addr, newChunkServerCommand, "-s", outdir, "-w", "--skip-verify-read=false", "--skip-verify-write=false", "--encryption-key", testEncryptionKey)

	// Run a "chop" command to send some chunks (encrypted) over HTTP, then have the server
	// store them un-encrypted in its local store.
	chopCmd := newChopCommand(context.Background())
	chopCmd.SetArgs([]string{"-s", store, "testdata/blob1.caibx", "testdata/blob1"})
	chopCmd.SetOut(io.Discard)
	chopCmd.SetErr(io.Discard)
	_, err := chopCmd.ExecuteC()
	require.NoError(t, err)

	// Now read it all back over HTTP (again encrypted) and re-assemble the test file
	extractFile := filepath.Join(outdir, "blob1")
	extractCmd := newExtractCommand(context.Background())
	extractCmd.SetArgs([]string{"-s", store, "testdata/blob1.caibx", extractFile})
	extractCmd.SetOut(io.Discard)
	extractCmd.SetErr(io.Discard)
	_, err = extractCmd.ExecuteC()
	require.NoError(t, err)

	// Not actually necessary, but for good measure let's compare the blobs
	blobIn, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)
	blobOut, err := os.ReadFile(extractFile)
	require.NoError(t, err)
	require.Equal(t, blobIn, blobOut)
}

func TestChunkServerEnvKeyDoesNotEnableEncryption(t *testing.T) {
	// Having the key in the environment alone must not switch the server to
	// encrypted serving, it may be set for the sake of an encrypted store
	// elsewhere in the config
	t.Setenv("DESYNC_ENCRYPTION_KEY", randomEncryptionKey(t))

	outdir := t.TempDir()
	addr := startServer(t, newChunkServerCommand, "-s", outdir, "-w")
	store := fmt.Sprintf("http://%s/", addr)

	// A plain (compressed, unencrypted) client must be able to write chunks
	chopCmd := newChopCommand(context.Background())
	chopCmd.SetArgs([]string{"-s", store, "testdata/blob1.caibx", "testdata/blob1"})
	chopCmd.SetOut(io.Discard)
	chopCmd.SetErr(io.Discard)
	_, err := chopCmd.ExecuteC()
	require.NoError(t, err)

	// And the chunks have to be stored with the plain compressed extension
	matches, err := filepath.Glob(filepath.Join(outdir, "*", "*"))
	require.NoError(t, err)
	require.NotEmpty(t, matches)
	for _, m := range matches {
		require.True(t, strings.HasSuffix(m, ".cacnk"), "chunk %s is not a plain compressed chunk", m)
	}
}

func TestChunkServerEncryptionMissingKey(t *testing.T) {
	// Encryption enabled without a key from flag or environment has to be
	// rejected at startup rather than silently serving plaintext
	t.Setenv("DESYNC_ENCRYPTION_KEY", "")

	for _, args := range [][]string{
		{"--encryption"},
		{"--encryption-algorithm", "aes-256-gcm"},
	} {
		cmd := newChunkServerCommand(context.Background())
		cmd.SetArgs(append(args, "-s", t.TempDir(), "-l", "127.0.0.1:0"))
		cmd.SetOut(io.Discard)
		cmd.SetErr(io.Discard)
		_, err := cmd.ExecuteC()
		require.ErrorContains(t, err, "no encryption key configured")
	}
}
