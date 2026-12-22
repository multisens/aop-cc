package privatebase

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"log/slog"
	"net/url"
	"strings"

	"github.com/multisens/aop-cc/internal/storage"
)

// The application whose entry point is the NCL document with the id, among
// those of the bases baseID reaches (Table A.40: documentId is the id of the
// <ncl> element).
func (m *Manager) applicationOfDocument(ctx context.Context, baseID string, documentID string) (string,
	storage.PrivateApplication, bool) {
	for _, nestedID := range m.reachedFrom(baseID) {
		for _, app := range m.written[m.open.contextID][nestedID].Applications {
			if m.hasDocumentID(ctx, nestedID, app, app.EntryPoint, documentID) {
				return nestedID, app, true
			}
		}
	}
	return "", storage.PrivateApplication{}, false
}

// Whether the document added by command has the id: it is read from the
// origin of its application or, without one, of those its base reaches.
func (m *Manager) isDocument(ctx context.Context, document addedDocument, documentID string) bool {
	for _, nestedID := range m.reachedFrom(document.baseID) {
		for _, app := range m.written[m.open.contextID][nestedID].Applications {
			isOwner := document.appID == "" || document.appID == app.AppID
			if isOwner && m.hasDocumentID(ctx, nestedID, app, document.uri, documentID) {
				return true
			}
		}
	}
	return false
}

func (m *Manager) hasDocumentID(ctx context.Context, appContextID string, app storage.PrivateApplication, uri string,
	documentID string) bool {
	address, err := m.documentURL(appContextID, app.EntryPoint, uri)
	if err != nil {
		slog.Info("document of the private base not read", "uri", uri, "error", err)
		return false
	}
	file, err := m.fetcher.Fetch(ctx, address)
	if err != nil {
		slog.Info("document of the private base not read", "uri", uri, "error", err)
		return false
	}
	return nclID(file.Body) == documentID
}

// The URL of a document in the origin of its application: under the context
// origin, by its Content-Location; under the broadband one, by its path in
// the server of the entry point.
func (m *Manager) documentURL(appContextID string, entryPoint string, uri string) (string, error) {
	entry, err := url.Parse(entryPoint)
	if err != nil {
		return "", err
	}
	document, err := entry.Parse(uri)
	if err != nil {
		return "", err
	}
	if document.Scheme != entry.Scheme || document.Host != entry.Host {
		return "", errors.New("not in the server of the application")
	}
	if entry.Host != "" {
		return m.origins.BroadbandOrigin(appContextID) + document.EscapedPath(), nil
	}
	location := url.URL{Path: "/" + strings.TrimPrefix(uri, "/")}
	return m.origins.ContextOrigin(appContextID) + location.EscapedPath(), nil
}

// The id of the <ncl> element; empty when the file is no NCL document.
func nclID(body []byte) string {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	for {
		token, err := decoder.Token()
		if err != nil {
			return ""
		}
		root, isElement := token.(xml.StartElement)
		if !isElement {
			continue
		}
		if root.Name.Local != "ncl" {
			return ""
		}
		for _, attribute := range root.Attr {
			if attribute.Name.Space == "" && attribute.Name.Local == "id" {
				return attribute.Value
			}
		}
		return ""
	}
}
