package desync

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPStoreURL(t *testing.T) {
	var requestURI string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestURI = r.RequestURI
	}))
	defer ts.Close()
	u, _ := url.Parse(ts.URL)

	chunkID := ChunkID{1, 2, 3, 4}
	tests := map[string]struct {
		storePath  string
		serverPath string
	}{
		"no path":             {"", "/0102/0102030400000000000000000000000000000000000000000000000000000000.cacnk"},
		"slash only":          {"/", "/0102/0102030400000000000000000000000000000000000000000000000000000000.cacnk"},
		"no trailing slash":   {"/path", "/path/0102/0102030400000000000000000000000000000000000000000000000000000000.cacnk"},
		"with trailing slash": {"/path/", "/path/0102/0102030400000000000000000000000000000000000000000000000000000000.cacnk"},
		"long path":           {"/path1/path2", "/path1/path2/0102/0102030400000000000000000000000000000000000000000000000000000000.cacnk"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			u.Path = test.storePath
			s, err := NewRemoteHTTPStore(u, StoreOptions{})
			require.NoError(t, err)
			_, _ = s.GetChunk(chunkID)
			require.Equal(t, test.serverPath, requestURI)
		})
	}
}

// Server errors are retried, others aren't.
func TestRemoteHTTPRetry(t *testing.T) {
	const ok, created, badRequest, forbidden, notFound, badGateway = http.StatusOK, http.StatusCreated,
		http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusBadGateway
	const retry = 5
	data := []byte("some data")
	chunk := NewChunk(data)

	var (
		responses []int // the last one is repeated
		requests  int
		body      []byte // of the server's response
		received  []byte
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status := responses[min(requests, len(responses)-1)]
		requests++
		received, _ = io.ReadAll(r.Body)
		w.WriteHeader(status)
		if status == ok {
			_, _ = w.Write(body)
		}
	}))
	defer ts.Close()
	u, err := url.Parse(ts.URL)
	require.NoError(t, err)
	s, err := NewRemoteHTTPStore(u, StoreOptions{ErrorRetry: retry, ErrorRetryBaseInterval: time.Microsecond, Uncompressed: true})
	require.NoError(t, err)

	get := func() error {
		c, err := s.GetChunk(chunk.ID())
		if err != nil {
			return err
		}
		got, err := c.Data()
		require.Equal(t, data, got)
		return err
	}
	has := func(expected bool) func() error {
		return func() error {
			hasChunk, err := s.HasChunk(chunk.ID())
			require.Equal(t, expected, hasChunk)
			return err
		}
	}
	put := func() error {
		err := s.StoreChunk(chunk)
		require.Equal(t, data, received)
		return err
	}

	for name, test := range map[string]struct {
		operation func() error
		responses []int
		requests  int
		fails     bool
	}{
		"get":                               {get, []int{ok}, 1, false},
		"get bad request":                   {get, []int{badRequest}, 1, true},
		"get forbidden":                     {get, []int{forbidden}, 1, true},
		"get permanent error":               {get, []int{badGateway}, retry, true},
		"get temporary error":               {get, []int{badGateway, ok}, 2, false},
		"get temporary error, then missing": {get, []int{badGateway, badGateway, notFound}, 3, true},

		"has":                               {has(true), []int{ok}, 1, false},
		"has missing":                       {has(false), []int{notFound}, 1, false},
		"has bad request":                   {has(false), []int{badRequest}, 1, true},
		"has forbidden":                     {has(false), []int{forbidden}, 1, true},
		"has permanent error":               {has(false), []int{badGateway}, retry, true},
		"has temporary error":               {has(true), []int{badGateway, ok}, 2, false},
		"has temporary error, then missing": {has(false), []int{badGateway, badGateway, notFound}, 3, false},

		"put":                 {put, []int{ok}, 1, false},
		"put created":         {put, []int{created}, 1, false}, // some servers return this
		"put bad request":     {put, []int{badRequest}, 1, true},
		"put forbidden":       {put, []int{forbidden}, 1, true},
		"put permanent error": {put, []int{badGateway}, retry, true},
		"put temporary error": {put, []int{badGateway, ok}, 2, false}, // sends the data again
	} {
		t.Run(name, func(t *testing.T) {
			responses, requests, body, received = test.responses, 0, data, nil
			err := test.operation()
			if test.fails {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, test.requests, requests)
		})
	}

	// Routers try the next store, but only with this type of error
	t.Run("get missing", func(t *testing.T) {
		responses, requests = []int{notFound}, 0
		_, err := s.GetChunk(chunk.ID())
		require.Equal(t, ChunkMissing{chunk.ID()}, err)
		require.Equal(t, 1, requests)
	})

	t.Run("get invalid", func(t *testing.T) {
		responses, requests, body = []int{ok}, 0, []byte("other data")
		_, err := s.GetChunk(chunk.ID())
		require.ErrorAs(t, err, &ChunkInvalid{})
		require.Equal(t, 1, requests)
	})

	t.Run("put without data", func(t *testing.T) {
		requests = 0
		c, _ := NewChunkWithID(chunk.ID(), nil, true)
		require.Error(t, s.StoreChunk(c))
		require.Zero(t, requests)
	})
}

// When retries are exhausted on a server error, the returned error must
// reflect the actual status code and response body, not a synthetic status
// code 0 or an empty message.
func TestRetryExhaustedError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "service down for maintenance")
	}))
	defer ts.Close()
	u, _ := url.Parse(ts.URL)

	s, err := NewRemoteHTTPStore(u, StoreOptions{ErrorRetry: 2, ErrorRetryBaseInterval: time.Microsecond, Uncompressed: true})
	require.NoError(t, err)

	// GetChunk reports the real status code
	_, err = s.GetChunk(ChunkID{0, 0, 0, 1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "503")

	// HasChunk reports the real status code
	_, err = s.HasChunk(ChunkID{0, 0, 0, 1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "503")

	// StoreChunk reports the response body
	chunk, err := NewChunkWithID(ChunkID{0, 0, 0, 1}, []byte("data"), true)
	require.NoError(t, err)
	err = s.StoreChunk(chunk)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "service down for maintenance")
}

func TestRemoteHTTPPutEncrypted(t *testing.T) {
	body := new(bytes.Buffer)

	// Setup a dummy server that records the request body (raw chunk data)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(body, r.Body)
	}))
	defer ts.Close()
	u, _ := url.Parse(ts.URL)

	// HTTP client store with encryption and compression
	httpStore, err := NewRemoteHTTPStore(u, StoreOptions{
		Uncompressed:  false,
		Encryption:    true,
		EncryptionKey: testEncryptionKey,
	})
	require.NoError(t, err)

	// Prep a test chunk
	dataIn := []byte("some data")
	chunkIn := NewChunk(dataIn)

	// Send the chunk over HTTP
	err = httpStore.StoreChunk(chunkIn)
	require.NoError(t, err)

	// If everything worked, the request body should be the chunk data, first
	// compressed, then encrypted. Unwind it manually to check the layers are in order.
	dec, err := NewXChaCha20Poly1305(testKey(t, testEncryptionKey))
	require.NoError(t, err)
	decrypted, err := dec.fromStorage(body.Bytes())
	require.NoError(t, err)
	uncompressed, err := Decompress(nil, decrypted)
	require.NoError(t, err)
	require.Equal(t, dataIn, uncompressed)
}
