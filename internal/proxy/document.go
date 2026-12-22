package proxy

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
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

// Serves the document that the editing commands of the service generated
// (ABNT NBR 25608, A.3.22.2) in place of the original; false when the path
// is not the entry point of an edited application.
func (p *Proxy) serveEdited(w http.ResponseWriter, r *http.Request, label string) bool {
	p.mu.RLock()
	app, found := nclApplication{}, false
	if p.tuning != nil {
		app, found = p.nclEntries[p.tuning.ServiceID][entryPoint{label, r.URL.Path}]
	}
	p.mu.RUnlock()
	if !found {
		return false
	}
	return p.serveStored(w, r, app.appContextID, app.appID)
}

// Serves a document the private base keeps: that of an application, by its
// appId, or one saved as content, by its Content-Location (Table A.38);
// false when there is none.
func (p *Proxy) serveStored(w http.ResponseWriter, r *http.Request, appContextID string, name string) bool {
	stored, found, err := p.documents.PrivateBaseDocument(r.Context(), appContextID, name)
	if err != nil {
		slog.Error("document of the private base not read", "name", name, "error", err)
		return false
	}
	if !found {
		return false
	}
	header := w.Header()
	header.Set("Content-Type", nclContentType)
	header.Set("Access-Control-Allow-Origin", "*")
	header.Set("Cache-Control", noCache)
	header.Set("Content-Length", strconv.Itoa(len(stored.Document)))
	writeBody(w, r, http.StatusOK, []byte(stored.Document))
	return true
}
