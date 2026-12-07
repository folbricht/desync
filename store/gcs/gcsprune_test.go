package gcs

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/folbricht/desync"
	"github.com/folbricht/desync/internal/storetest"
	"github.com/stretchr/testify/require"
)

func TestGCSStorePrune(t *testing.T) {
	storetest.TestPrune(t, func(t *testing.T, b *storetest.Bucket, prefix string, opt desync.StoreOptions) desync.PruneStore {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			name, ok := strings.CutPrefix(r.URL.Path, "/storage/v1/b/bucket/o")
			query := r.URL.Query()
			switch {
			case ok && r.Method == http.MethodGet && name == "":
				names, next, err := b.List(query.Get("prefix"), query.Get("pageToken"))
				if err != nil {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				type object struct {
					Name string `json:"name"`
				}
				result := struct {
					Items         []object `json:"items"`
					NextPageToken string   `json:"nextPageToken,omitempty"`
				}{NextPageToken: next}
				for _, name := range names {
					result.Items = append(result.Items, object{name})
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(result)
			case ok && r.Method == http.MethodDelete:
				if err := b.Delete(strings.TrimPrefix(name, "/")); err != nil {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotImplemented)
			}
		}))
		t.Cleanup(ts.Close)
		t.Setenv("STORAGE_EMULATOR_HOST", ts.URL)
		s, err := NewStore(&url.URL{Scheme: "gs", Host: "bucket", Path: "/" + prefix}, opt)
		require.NoError(t, err)
		return s
	})
}
