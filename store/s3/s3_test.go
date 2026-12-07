package s3

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/folbricht/desync"
	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type MockCredProvider struct {
}

func (p *MockCredProvider) Retrieve() (credentials.Value, error) {
	return credentials.Value{
		AccessKeyID:     "mainone",
		SecretAccessKey: "thisiskeytrustmedude",
		SessionToken:    "youdontneedtoken",
		SignerType:      credentials.SignatureDefault,
	}, nil
}

func (p *MockCredProvider) RetrieveWithCredContext(_ *credentials.CredContext) (credentials.Value, error) {
	return p.Retrieve()
}

func (p *MockCredProvider) IsExpired() bool {
	return false
}

// A download that's cut off, or a chunk that's not valid (issue #334), is retried.
func TestS3StoreGetChunk(t *testing.T) {
	chunkId, err := desync.ChunkIDFromString("dda036db05bc2b99b6b9303d28496000c34b246457ae4bbf00fe625b5cabd7cd")
	require.NoError(t, err)
	b, err := os.ReadFile("../../cmd/desync/testdata/blob1.store/dda0/" + chunkId.String() + ".cacnk")
	require.NoError(t, err)

	complete := func(w http.ResponseWriter) {
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		_, _ = w.Write(b)
	}
	truncated := func(w http.ResponseWriter) {
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		_, _ = w.Write(b[:len(b)/2])
	}
	reset := func(w http.ResponseWriter) {
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		_, _ = w.Write(b[:len(b)/2])
		rc := http.NewResponseController(w)
		assert.NoError(t, rc.Flush())
		conn, _, err := rc.Hijack()
		if !assert.NoError(t, err) {
			return
		}
		// Closing a socket that doesn't linger sends a TCP RST
		assert.NoError(t, conn.(*net.TCPConn).SetLinger(0))
		assert.NoError(t, conn.Close())
	}

	for name, test := range map[string]struct {
		first    func(http.ResponseWriter) // response to the first request
		retry    int
		checkErr func(*testing.T, error)
	}{
		"no error":              {first: complete},
		"reset, with retry":     {first: reset, retry: 1},
		"truncated, with retry": {first: truncated, retry: 1},
		"reset": {first: reset, checkErr: func(t *testing.T, err error) {
			var opError *net.OpError
			require.ErrorAs(t, err, &opError)
		}},
		"truncated": {first: truncated, checkErr: func(t *testing.T, err error) {
			// Has the reason, and isn't just a hash that doesn't match
			var invalid desync.ChunkInvalid
			require.ErrorAs(t, err, &invalid)
			require.Error(t, invalid.Err)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 {
					test.first(w)
				} else {
					complete(w)
				}
			}))
			defer ts.Close()
			u, err := url.Parse(ts.URL)
			require.NoError(t, err)

			endpoint := url.URL{Scheme: "s3+http", Host: u.Host, Path: "/doomsdaydevices/blob1.store/"}
			store, err := NewStore(&endpoint, credentials.New(&MockCredProvider{}), "vertucon-central",
				desync.StoreOptions{ErrorRetry: test.retry}, minio.BucketLookupAuto)
			require.NoError(t, err)

			chunk, err := store.GetChunk(chunkId)
			require.EqualValues(t, 1+test.retry, requests.Load(), "requests")
			if test.checkErr != nil {
				test.checkErr(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, chunkId, chunk.ID())
		})
	}
}

// A missing chunk is not a transient error and is a normal occurrence when
// the store sits behind a router or cache. GetChunk must return ChunkMissing
// right away instead of going through the ErrorRetry sleep/retry loop.
func TestS3StoreGetMissingChunk(t *testing.T) {
	chunkId, err := desync.ChunkIDFromString("dda036db05bc2b99b6b9303d28496000c34b246457ae4bbf00fe625b5cabd7cd")
	require.NoError(t, err)
	provider := MockCredProvider{}

	var requests int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requests, 1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()
	u, err := url.Parse(ts.URL)
	require.NoError(t, err)

	endpoint := url.URL{Scheme: "s3+http", Host: u.Host, Path: "/doomsdaydevices/blob1.store/"}
	store, err := NewStore(&endpoint, credentials.New(&provider), "vertucon-central",
		desync.StoreOptions{ErrorRetry: 3, ErrorRetryBaseInterval: time.Millisecond}, minio.BucketLookupAuto)
	require.NoError(t, err)

	_, err = store.GetChunk(chunkId)
	var missing desync.ChunkMissing
	require.ErrorAs(t, err, &missing)
	require.EqualValues(t, 1, atomic.LoadInt32(&requests), "missing chunk should not be retried")
}

// A store configured with a timeout must give up on an endpoint that never
// responds. S3 stores previously ignored the timeout option entirely and would
// block for as long as the server held the connection open.
func TestS3StoreTimeout(t *testing.T) {
	chunkId, err := desync.ChunkIDFromString("dda036db05bc2b99b6b9303d28496000c34b246457ae4bbf00fe625b5cabd7cd")
	require.NoError(t, err)
	provider := MockCredProvider{}

	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	// Unblock the handler before shutting the server down, since Close waits
	// for outstanding requests.
	defer ts.Close()
	defer close(release)

	u, err := url.Parse(ts.URL)
	require.NoError(t, err)

	endpoint := url.URL{Scheme: "s3+http", Host: u.Host, Path: "/doomsdaydevices/blob1.store/"}
	store, err := NewStore(&endpoint, credentials.New(&provider), "vertucon-central",
		desync.StoreOptions{Timeout: 100 * time.Millisecond}, minio.BucketLookupAuto)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := store.GetChunk(chunkId)
		done <- err
	}()

	select {
	case err := <-done:
		require.Error(t, err, "expected the request to be cut short by the timeout")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "GetChunk did not observe the store timeout")
	}

	// A negative timeout means infinite, which must produce a context with no
	// deadline rather than one that has already expired.
	ctx, cancel := desync.StoreOptions{Timeout: -1}.ContextWithTimeout(context.Background())
	defer cancel()
	_, hasDeadline := ctx.Deadline()
	require.False(t, hasDeadline, "a negative timeout means no deadline")
}
