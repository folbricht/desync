package s3

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/folbricht/desync"
	"github.com/folbricht/desync/internal/storetest"
	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
)

func TestS3StorePrune(t *testing.T) {
	storetest.TestPrune(t, func(t *testing.T, b *storetest.Bucket, prefix string, opt desync.StoreOptions) desync.PruneStore {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key, ok := strings.CutPrefix(r.URL.Path, "/bucket/")
			query := r.URL.Query()
			switch {
			case ok && r.Method == http.MethodGet && key == "" && query.Get("list-type") == "2":
				names, next, err := b.List(query.Get("prefix"), query.Get("continuation-token"))
				if err != nil {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				type object struct{ Key string }
				result := struct {
					XMLName               xml.Name `xml:"ListBucketResult"`
					IsTruncated           bool
					NextContinuationToken string
					Contents              []object
				}{IsTruncated: next != "", NextContinuationToken: next}
				for _, name := range names {
					result.Contents = append(result.Contents, object{name})
				}
				_ = xml.NewEncoder(w).Encode(result)
			case ok && r.Method == http.MethodDelete:
				if err := b.Delete(key); err != nil {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotImplemented)
			}
		}))
		t.Cleanup(ts.Close)
		u, err := url.Parse(ts.URL)
		require.NoError(t, err)
		location := url.URL{Scheme: "s3+http", Host: u.Host, Path: "/bucket/" + prefix}
		s, err := NewStore(&location, credentials.New(&MockCredProvider{}), "region", opt, minio.BucketLookupPath)
		require.NoError(t, err)
		return s
	})
}
