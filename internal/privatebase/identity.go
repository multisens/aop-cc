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

// An NCL document of a private base and the digest of its original.
type ownDocument struct {
	url      string
	body     []byte
	original string
}

// The application whose entry point is the NCL document with the id, among
// those of the bases baseID reaches (Table A.40: documentId is the id of the
// <ncl> element).
func (m *Manager) applicationOfDocument(ctx context.Context, baseID string, documentID string) (string,
	storage.PrivateApplication, bool) {
	for _, nestedID := range m.reachedFrom(baseID) {
		for _, app := range m.written[m.open.contextID][nestedID].Applications {
			document, err := m.readDocument(ctx, nestedID, app, app.EntryPoint)
			if err != nil {
				slog.Info("document of the private base not read", "uri", app.EntryPoint, "error", err)
				continue
			}
			if nclID(document.body) == documentID {
				return nestedID, app, true
			}
		}
	}
	return "", storage.PrivateApplication{}, false
}

// The document added by command, when it has the id, and the base it was
// read from: that of its application or, without one, of those its base
// reaches.
func (m *Manager) contentOfID(ctx context.Context, added addedDocument, documentID string) (string, ownDocument,
	bool) {
	for _, nestedID := range m.reachedFrom(added.baseID) {
		for _, app := range m.written[m.open.contextID][nestedID].Applications {
			if added.appID != "" && added.appID != app.AppID {
				continue
			}
			document, err := m.readDocument(ctx, nestedID, app, added.uri)
			if err != nil {
				slog.Info("document of the private base not read", "uri", added.uri, "error", err)
				continue
			}
			if nclID(document.body) == documentID {
				return nestedID, document, true
			}
		}
	}
	return "", ownDocument{}, false
}

// The document added by command is in the base or in an application the base
// reaches.
func (m *Manager) reachesDocument(baseID string, document addedDocument) bool {
	_, _, isOfApplication := m.find(baseID, document.appID)
	return isOfApplication || m.reaches(baseID, document.baseID)
}

// The NCL document as its private base has it, from the origin of its application.
func (m *Manager) readDocument(ctx context.Context, appContextID string, app storage.PrivateApplication, uri string) (
	ownDocument, error) {
	address, err := m.documentURL(appContextID, app.EntryPoint, uri)
	if err != nil {
		return ownDocument{}, err
	}
	body, original, err := m.reader.Read(ctx, address)
	if err != nil {
		return ownDocument{}, err
	}
	if nclID(body) == "" {
		return ownDocument{}, errors.New("not an NCL document with an id")
	}
	return ownDocument{url: address, body: body, original: original}, nil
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
