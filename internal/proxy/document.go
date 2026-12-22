package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"

	"github.com/multisens/aop-cc/internal/storage"
)

// An address on an application origin: its label and its path.
type entryPoint struct {
	label string
	path  string
}

type nclApplication struct {
	appContextID string
	appID        string
}

// A response kept in memory.
type memoryResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

const (
	nclAppType     = "TV30-Ginga-NCL"
	nclContentType = "application/x-ncl+xml"
)

// The NCL applications of a BALD by their entry points, by broadcast and by
// broadband; none when it does not decode.
func nclEntryPoints(payload []byte) map[entryPoint]nclApplication {
	entries := map[entryPoint]nclApplication{}
	var bald wireBald
	if err := json.Unmarshal(payload, &bald); err != nil {
		return entries
	}
	for _, entry := range bald.EntryPackage {
		if entry.AppType != nclAppType {
			continue
		}
		app := nclApplication{appContextID: entry.AppContextID, appID: entry.AppID}
		if entry.BcastEntryPointURL != "" {
			entries[entryPoint{ContextLabel(entry.AppContextID), "/" + entry.BcastEntryPointURL}] = app
		}
		if parsed, err := url.Parse(entry.BbandEntryPointURL); err == nil && parsed.Host != "" {
			entries[entryPoint{BroadbandLabel(entry.AppContextID), parsed.Path}] = app
		}
	}
	return entries
}

// Serves the document of a private base in place of the original (ABNT NBR
// 25608, A.3.22.2); false when the path is not the entry point of an NCL
// application with one, or when the original is no longer the one the
// document comes from. serveOriginal answers the request without the bases.
func (p *Proxy) serveEdited(w http.ResponseWriter, r *http.Request, label string,
	serveOriginal http.HandlerFunc) bool {
	p.mu.RLock()
	app, found := nclApplication{}, false
	if p.tuning != nil {
		app, found = p.nclEntries[p.tuning.ServiceID][entryPoint{label, r.URL.Path}]
	}
	p.mu.RUnlock()
	if !found {
		return false
	}
	stored, found := p.storedDocument(r.Context(), app.appContextID, app.appID)
	if !found {
		return false
	}
	original, isRead := readOriginal(r, serveOriginal)
	if isRead && storage.DigestOf(original) != stored.Original {
		return false
	}
	serveStored(w, r, stored)
	return true
}

// The whole body serveOriginal answers for the URL of the request; false
// when it has none.
func readOriginal(r *http.Request, serveOriginal http.HandlerFunc) ([]byte, bool) {
	request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, r.URL.String(), http.NoBody)
	if err != nil {
		return nil, false
	}
	request.Host = r.Host
	response := &memoryResponse{header: http.Header{}}
	serveOriginal(response, request)
	return response.body.Bytes(), response.status == http.StatusOK
}

// Header is that of http.ResponseWriter.
func (m *memoryResponse) Header() http.Header {
	return m.header
}

// WriteHeader is that of http.ResponseWriter.
func (m *memoryResponse) WriteHeader(status int) {
	if m.status == 0 {
		m.status = status
	}
}

// Write is that of http.ResponseWriter.
func (m *memoryResponse) Write(body []byte) (int, error) {
	m.WriteHeader(http.StatusOK)
	return m.body.Write(body)
}

// A document a private base keeps: that of an application, by its appId, or
// one saved as content, by its Content-Location (Table A.38); false when
// there is none.
func (p *Proxy) storedDocument(ctx context.Context, appContextID string, name string) (storage.BaseDocument, bool) {
	stored, found, err := p.documents.PrivateBaseDocument(ctx, appContextID, name)
	if err != nil {
		slog.Error("document of the private base not read", "name", name, "error", err)
		return storage.BaseDocument{}, false
	}
	return stored, found
}

func serveStored(w http.ResponseWriter, r *http.Request, stored storage.BaseDocument) {
	header := w.Header()
	header.Set("Content-Type", nclContentType)
	header.Set("Access-Control-Allow-Origin", "*")
	header.Set("Cache-Control", noCache)
	header.Set(storage.OriginalHeader, stored.Original)
	header.Set("Content-Length", strconv.Itoa(len(stored.Document)))
	writeBody(w, r, http.StatusOK, []byte(stored.Document))
}
