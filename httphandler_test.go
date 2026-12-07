package desync

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPHandlerReadWrite(t *testing.T) {
	store := t.TempDir()

	upstream, err := NewLocalStore(store, StoreOptions{})
	require.NoError(t, err)

	// Start a read-write capable server and a read-only server
	rw := httptest.NewServer(NewHTTPHandler(upstream, true, false, []converter{Compressor{}}, ""))
	defer rw.Close()
	ro := httptest.NewServer(NewHTTPHandler(upstream, false, false, []converter{Compressor{}}, ""))
	defer ro.Close()

	// Initialize HTTP chunks stores, one RW and the other RO
	rwStoreURL, _ := url.Parse(rw.URL)
	rwStore, err := NewRemoteHTTPStore(rwStoreURL, StoreOptions{})
	require.NoError(t, err)

	roStoreURL, _ := url.Parse(ro.URL)
	roStore, err := NewRemoteHTTPStore(roStoreURL, StoreOptions{})
	require.NoError(t, err)

	// Make up some data and store it in the RW store
	dataIn := []byte("some data")
	chunkIn := NewChunk(dataIn)
	id := chunkIn.ID()

	// Write a chunk
	err = rwStore.StoreChunk(chunkIn)
	require.NoError(t, err)

	// Check it's in the store
	hasChunk, err := rwStore.HasChunk(id)
	require.NoError(t, err)
	require.True(t, hasChunk)

	// Let's try to send some data to the RO store, that should fail
	err = roStore.StoreChunk(chunkIn)
	require.Error(t, err, "expected error writing to read-only chunkstore")
}

func TestHTTPHandlerCompression(t *testing.T) {
	store := t.TempDir()

	upstream, err := NewLocalStore(store, StoreOptions{})
	require.NoError(t, err)

	// Start a server that uses compression, and one that serves uncompressed chunks
	co := httptest.NewServer(NewHTTPHandler(upstream, true, false, []converter{Compressor{}}, ""))
	defer co.Close()
	un := httptest.NewServer(NewHTTPHandler(upstream, true, false, nil, ""))
	defer un.Close()

	// Initialize HTTP chunks stores, one RW and the other RO. Also make one that's
	// trying to get compressed data from a HTTP store that serves only uncompressed.
	coStoreURL, _ := url.Parse(co.URL)
	coStore, err := NewRemoteHTTPStore(coStoreURL, StoreOptions{})
	require.NoError(t, err)

	unStoreURL, _ := url.Parse(un.URL)
	unStore, err := NewRemoteHTTPStore(unStoreURL, StoreOptions{Uncompressed: true})
	require.NoError(t, err)

	invalidStore, err := NewRemoteHTTPStore(unStoreURL, StoreOptions{})
	require.NoError(t, err)

	// Make up some data and store it in the RW store
	dataIn := []byte("some data")
	chunkIn := NewChunk(dataIn)
	id := chunkIn.ID()

	// Try to get compressed chunks from a store that only serves uncompressed chunks
	_, err = invalidStore.GetChunk(id)
	require.Error(t, err, "expected failure trying to get compressed chunks from uncompressed http store")

	err = coStore.StoreChunk(chunkIn)
	require.NoError(t, err)

	// Check it's in the store when looking for compressed chunks
	coExists, err := coStore.HasChunk(id)
	require.NoError(t, err)
	require.True(t, coExists)

	// It's also visible when looking for uncompressed data
	unExists, err := unStore.HasChunk(id)
	require.NoError(t, err)
	require.True(t, unExists)

	// Send it uncompressed
	err = unStore.StoreChunk(chunkIn)
	require.NoError(t, err)

	// Try to get the uncompressed chunk
	_, err = unStore.GetChunk(id)
	require.NoError(t, err)
}

func TestHTTPHandlerEncryption(t *testing.T) {
	// Prep a local store (no encryption)
	store := t.TempDir()
	upstream, err := NewLocalStore(store, StoreOptions{})
	require.NoError(t, err)

	// Start a read-write capable server with Encryption, no Compression
	enc, err := NewXChaCha20Poly1305(testKey(t, testEncryptionKey))
	require.NoError(t, err)
	server := httptest.NewServer(NewHTTPHandler(upstream, true, false, []converter{enc}, ""))
	defer server.Close()

	// Initialize HTTP chunks store (client)
	httpStoreURL, _ := url.Parse(server.URL)
	httpStore, err := NewRemoteHTTPStore(httpStoreURL, StoreOptions{
		Uncompressed:  true,
		Encryption:    true,
		EncryptionKey: testEncryptionKey,
	})
	require.NoError(t, err)

	// Make up some data and store it in the RW store
	dataIn := []byte("some data")
	chunkIn := NewChunk(dataIn)
	id := chunkIn.ID()

	// Write a chunk via HTTP
	err = httpStore.StoreChunk(chunkIn)
	require.NoError(t, err)

	// Read it back via HTTP and compare to the original
	chunkOut, err := httpStore.GetChunk(id)
	require.NoError(t, err)
	dataOut, err := chunkOut.Data()
	require.NoError(t, err)
	require.Equal(t, dataIn, dataOut)
}

func TestHTTPHandlerExtensionMismatch(t *testing.T) {
	chunkID := NewChunk([]byte("some data")).ID()
	id := chunkID.String()

	// A server without compression or encryption has no chunk file extension.
	// Asking it for a compressed chunk has to fail with an error that points
	// at the mismatch, not with an ID parse error.
	h := HTTPHandler{}
	_, err := h.idFromPath("/" + id[0:4] + "/" + id + ".cacnk")
	require.ErrorContains(t, err, "compression and encryption settings")

	// The same path without the extension is accepted
	_, err = h.idFromPath("/" + id[0:4] + "/" + id)
	require.NoError(t, err)
}

// If a server requires authorization, nothing can be read from or written to it
// without the right header.
func TestHTTPHandlerAuthorization(t *testing.T) {
	const auth = "Bearer secret"

	// Chunk and index to read, and others to write
	have, other := NewChunk([]byte("some data")), NewChunk([]byte("other data"))
	chunkPath := func(c *Chunk) string { return "/" + c.ID().String()[:4] + "/" + c.ID().String() }
	index, err := os.ReadFile("testdata/index.caibx")
	require.NoError(t, err)

	servers := map[string]struct {
		readPath, writePath string
		body                []byte
		// new returns a handler, and a function to find out if it was written to
		new func(t *testing.T, auth string) (http.Handler, func() bool)
	}{
		"chunk": {
			readPath:  chunkPath(have),
			writePath: chunkPath(other),
			body:      []byte("other data"),
			new: func(t *testing.T, auth string) (http.Handler, func() bool) {
				s := &TestStore{}
				require.NoError(t, s.StoreChunk(have))
				written := func() bool {
					_, ok := s.Chunks[other.ID()]
					return ok
				}
				return NewHTTPHandler(s, true, false, nil, auth), written
			},
		},
		"index": {
			readPath:  "/index.caibx",
			writePath: "/other.caibx",
			body:      index,
			new: func(t *testing.T, auth string) (http.Handler, func() bool) {
				dir := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(dir, "index.caibx"), index, 0644))
				s, err := NewLocalIndexStore(dir)
				require.NoError(t, err)
				written := func() bool {
					_, err := os.Stat(filepath.Join(dir, "other.caibx"))
					return err == nil
				}
				return NewHTTPIndexHandler(s, true, auth), written
			},
		},
	}
	tests := map[string]struct {
		required string // by the server
		sent     string // by the client
		allowed  bool
	}{
		"correct":               {required: auth, sent: auth, allowed: true},
		"missing":               {required: auth, sent: ""},
		"wrong":                 {required: auth, sent: "Bearer public"},
		"start of it":           {required: auth, sent: "Bearer"},
		"more than it":          {required: auth, sent: auth + "s"},
		"different case":        {required: auth, sent: "bearer secret"},
		"not required":          {required: "", sent: "", allowed: true},
		"not required but sent": {required: "", sent: auth, allowed: true},
	}
	for serverName, server := range servers {
		for name, test := range tests {
			t.Run(serverName+"/"+name, func(t *testing.T) {
				handler, written := server.new(t, test.required)
				status := http.StatusUnauthorized
				if test.allowed {
					status = http.StatusOK
				}
				for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut} {
					path := server.readPath
					if method == http.MethodPut {
						path = server.writePath
					}
					r := httptest.NewRequest(method, path, bytes.NewReader(server.body))
					if test.sent != "" {
						r.Header.Set("Authorization", test.sent)
					}
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, r)
					assert.Equal(t, status, w.Code, method)
				}
				assert.Equal(t, test.allowed, written(), "written to")
			})
		}
	}

	// The client has to send what the server expects
	for name, test := range map[string]struct {
		sent    string
		allowed bool
	}{
		"correct": {sent: auth, allowed: true},
		"missing": {sent: ""},
		"wrong":   {sent: "Bearer public"},
	} {
		t.Run("client/"+name, func(t *testing.T) {
			check := func(err error) {
				t.Helper()
				if test.allowed {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "401")
				}
			}
			location := func(handler http.Handler) *url.URL {
				ts := httptest.NewServer(handler)
				t.Cleanup(ts.Close)
				u, err := url.Parse(ts.URL)
				require.NoError(t, err)
				return u
			}

			handler, _ := servers["chunk"].new(t, auth)
			s, err := NewRemoteHTTPStore(location(handler), StoreOptions{HTTPAuth: test.sent, Uncompressed: true})
			require.NoError(t, err)
			_, err = s.GetChunk(have.ID())
			check(err)

			handler, _ = servers["index"].new(t, auth)
			is, err := NewRemoteHTTPIndexStore(location(handler), StoreOptions{HTTPAuth: test.sent})
			require.NoError(t, err)
			_, err = is.GetIndex("index.caibx")
			check(err)
		})
	}
}

// A chunk that doesn't match its ID is rejected, unless the server isn't meant
// to verify what's written to it.
func TestHTTPHandlerVerifyWrite(t *testing.T) {
	compressed := Converters{Compressor{}}
	plain := []byte("some data")
	id := NewChunk(plain).ID()
	storage := func(data []byte, c Converters) []byte {
		b, err := NewChunk(data).Storage(c)
		require.NoError(t, err)
		return b
	}

	tests := map[string]struct {
		converters Converters
		body       []byte
		skipVerify bool
		stored     bool
	}{
		"valid":                           {body: plain, stored: true},
		"valid compressed":                {converters: compressed, body: storage(plain, compressed), stored: true},
		"other data":                      {body: []byte("other data")},
		"other data compressed":           {converters: compressed, body: storage([]byte("other data"), compressed)},
		"truncated":                       {body: plain[:5]},
		"truncated compressed":            {converters: compressed, body: storage(plain, compressed)[:5]},
		"empty":                           {body: nil},
		"not compressed":                  {converters: compressed, body: plain},
		"valid without verification":      {body: plain, skipVerify: true, stored: true},
		"other data without verification": {body: []byte("other data"), skipVerify: true, stored: true},
		"not compressed, not verified":    {converters: compressed, body: plain, skipVerify: true, stored: true},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			upstream, err := NewLocalStore(t.TempDir(), StoreOptions{Uncompressed: test.converters == nil})
			require.NoError(t, err)
			handler := NewHTTPHandler(upstream, true, test.skipVerify, test.converters, "")

			path := "/" + id.String()[:4] + "/" + id.String() + test.converters.StorageExtension()
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodPut, path, bytes.NewReader(test.body)))

			status := http.StatusBadRequest
			if test.stored {
				status = http.StatusOK
			}
			assert.Equal(t, status, w.Code)
			hasChunk, err := upstream.HasChunk(id)
			require.NoError(t, err)
			assert.Equal(t, test.stored, hasChunk, "stored")
		})
	}
}

// Chunks that can't be stored aren't reported as if they were.
func TestHTTPHandlerWriteError(t *testing.T) {
	failing := &TestStore{StoreChunkFunc: func(*Chunk) error { return errors.New("disk full") }}
	for name, test := range map[string]struct {
		store    Store
		writable bool
		status   int
	}{
		"store fails":     {store: failing, writable: true, status: http.StatusInternalServerError},
		"store read-only": {store: struct{ Store }{&TestStore{}}, writable: true, status: http.StatusBadRequest},
		"not writable":    {store: &TestStore{}, status: http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			data := []byte("some data")
			id := NewChunk(data).ID().String()
			w := httptest.NewRecorder()
			NewHTTPHandler(test.store, test.writable, false, nil, "").
				ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/"+id[:4]+"/"+id, bytes.NewReader(data)))
			require.Equal(t, test.status, w.Code)
		})
	}
}
