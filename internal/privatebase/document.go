package privatebase

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type wireObjectEvent struct {
	ContentLocation string    `json:"contentLocation"`
	LastModified    time.Time `json:"lastModified"`
}

type wireEditResult struct {
	Command  string `json:"command"`
	Outcome  string `json:"outcome"`
	Reason   string `json:"reason"`
	Document string `json:"document"`
}

const outcomeIgnored = "ignored"

// The document with all the editing results of the commands of the service
// is kept in the base of its application (A.3.22.2).
func (m *Manager) receiveEditResult(doc topics.DocTopic, payload []byte) {
	if doc.Service != m.open.contextID {
		return
	}
	var result wireEditResult
	if err := json.Unmarshal(payload, &result); err != nil {
		slog.Error("editing result does not decode", "error", err)
		return
	}
	if result.Outcome == outcomeIgnored {
		slog.Error("editing command refused by the formatter", "command", result.Command, "appId", doc.App,
			"reason", result.Reason)
	}
	if result.Document == "" {
		return
	}
	baseID, app, found := m.find(m.open.contextID, doc.App)
	if !found {
		slog.Info("edited document not kept: application not in an open private base", "appId", doc.App)
		return
	}
	document := storage.EditedDocument{LastModified: m.open.versions[app.EntryPoint], Document: result.Document}
	stored, evicted, err := m.store.PrivateBaseDocumentWrite(context.Background(), baseID, app.AppID, document, m.now(),
		m.quota)
	switch {
	case err != nil:
		slog.Error("edited document not kept", "appId", app.AppID, "error", err)
	case !stored:
		slog.Info("edited document refused by the quota of the private base", "appId", app.AppID)
	default:
		slog.Debug("edited document kept", "appId", app.AppID)
	}
	for _, gone := range evicted.AppContextIDs {
		slog.Info("application context evicted from the memory: oldest last access", "appContextId", gone)
	}
	if evicted.PrivateData > 0 {
		slog.Info("private data evicted from the memory: oldest last access", "count", evicted.PrivateData)
	}
}

// A new version of the original document replaces the edited one.
func (m *Manager) receiveAvailable(serviceID int, payload []byte) {
	if m.tuned == nil || *m.tuned != serviceID {
		return
	}
	var event wireObjectEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		slog.Error("object event does not decode", "serviceId", serviceID, "error", err)
		return
	}
	ctx := context.Background()
	m.followTuning(ctx)
	version := event.LastModified.UnixMilli()
	if m.open.contextID == "" || m.open.versions[event.ContentLocation] == version {
		return
	}
	m.open.versions[event.ContentLocation] = version
	for _, entry := range m.signaled() {
		if entry.entryPoint() != event.ContentLocation {
			continue
		}
		edited, found, err := m.store.PrivateBaseDocument(ctx, entry.AppContextID, entry.AppID)
		if err != nil {
			slog.Error("edited document not read", "appId", entry.AppID, "error", err)
			continue
		}
		if found && edited.LastModified != version {
			m.removeDocuments(ctx, entry.AppContextID)
			slog.Info("edited document discarded: new version of the original", "appId", entry.AppID)
		}
	}
}
