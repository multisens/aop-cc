package privatebase

import (
	"context"
	"encoding/json"
	"errors"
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
	previous, _, err := m.store.PrivateBaseDocument(context.Background(), baseID, app.AppID)
	if err != nil {
		slog.Error("document of a private base not read", "appId", app.AppID, "error", err)
	}
	document := storage.BaseDocument{
		LastModified: m.open.versions[app.EntryPoint],
		Document:     result.Document,
		Saved:        previous.Saved,
	}
	if err := m.keep(context.Background(), baseID, app.AppID, document); err != nil {
		slog.Error("edited document not kept", "appId", app.AppID, "error", err)
	}
}

func (m *Manager) keep(ctx context.Context, baseID string, name string, document storage.BaseDocument) error {
	stored, evicted, err := m.store.PrivateBaseDocumentWrite(ctx, baseID, name, document, m.now(), m.quota)
	for _, gone := range evicted.AppContextIDs {
		slog.Info("application context evicted from the memory: oldest last access", "appContextId", gone)
	}
	if evicted.PrivateData > 0 {
		slog.Info("private data evicted from the memory: oldest last access", "count", evicted.PrivateData)
	}
	if err != nil {
		return err
	}
	if !stored {
		return errors.New("refused by the quota of the private base")
	}
	return nil
}

// Saves an NCL document alone, whatever files its application lacks (Table
// A.38): that of an entry point, stopped before, or one added as content.
func (m *Manager) saveDocument(ctx context.Context, baseID string, command Command) error {
	nestedID, app, isEntryPoint := m.application(ctx, baseID, command)
	if !isEntryPoint {
		return m.saveContent(ctx, baseID, command.Arguments[documentIDParameter])
	}
	document, isStored, err := m.store.PrivateBaseDocument(ctx, nestedID, app.AppID)
	if err != nil {
		return err
	}
	if !isStored {
		body, err := m.readDocument(ctx, nestedID, app, app.EntryPoint)
		if err != nil {
			return err
		}
		document = storage.BaseDocument{LastModified: m.open.versions[app.EntryPoint], Document: string(body)}
	}
	document.Saved = true
	if err := m.keep(ctx, nestedID, app.AppID, document); err != nil {
		return err
	}
	if running, isRunning := m.running(ctx); isRunning && running.AppID == app.AppID {
		m.requestApplication(ctx, topics.EndRequest(), app.AppID)
	}
	return nil
}

func (m *Manager) saveContent(ctx context.Context, baseID string, documentID string) error {
	for _, added := range m.open.documents {
		if !m.reachesDocument(baseID, added) {
			continue
		}
		nestedID, body, found := m.contentOfID(ctx, added, documentID)
		if !found {
			continue
		}
		document := storage.BaseDocument{
			LastModified: m.open.versions[added.uri],
			Document:     string(body),
			Saved:        true,
			Content:      true,
		}
		return m.keep(ctx, nestedID, added.uri, document)
	}
	return errors.New("document not in the private base")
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
			m.removeStored(ctx, entry.AppContextID, entry.AppID)
			slog.Info("edited document discarded: new version of the original", "appId", entry.AppID)
		}
	}
}
