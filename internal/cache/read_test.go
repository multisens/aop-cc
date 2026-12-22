package cache

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/multisens/aop-cc/internal/storage"
)

// A document of a private base and a file of a broadband server may have no
// Last-Modified.
func TestProxyReadsWithoutLastModified(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "ctx-a.apps.localhost:8080" || r.URL.Path != "/main.ncl" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, "<ncl/>")
	}))
	defer server.Close()
	base, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	fetcher := NewProxyFetcher(base)
	body, original, err := fetcher.Read(context.Background(), "http://ctx-a.apps.localhost:8080/main.ncl")
	if err != nil || string(body) != "<ncl/>" || original != storage.DigestOf(body) {
		t.Fatalf("read %q %q %v", body, original, err)
	}
	if _, _, err := fetcher.Read(context.Background(), "http://ctx-a.apps.localhost:8080/other.ncl"); err == nil {
		t.Fatal("absent file read")
	}
	if _, err := fetcher.Fetch(context.Background(), "http://ctx-a.apps.localhost:8080/main.ncl"); err == nil {
		t.Fatal("object without Last-Modified accepted by the cache")
	}
}
