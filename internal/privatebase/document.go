package privatebase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type wireEditResult struct {
	ID       string `json:"id"`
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
	ctx := context.Background()
	original := m.open.opened[doc.App]
	if edit := m.open.edit; edit != nil && edit.id == result.ID {
		m.open.edit = nil
		original = edit.original
	}
	if result.Document == "" {
		return
	}
	baseID, app, found := m.find(m.open.contextID, doc.App)
	if !found {
		slog.Info("edited document not kept: application not in an open private base", "appId", doc.App)
		return
	}
	current, err := m.readDocument(ctx, baseID, app, app.EntryPoint)
	if err != nil {
		slog.Error("edited document not kept: original not read", "appId", app.AppID, "error", err)
		return
	}
	if original != "" && original != current.original {
		slog.Info("edited document not kept: it comes from a previous version of the original", "appId", app.AppID)
		return
	}
	previous, _, err := m.store.PrivateBaseDocument(ctx, baseID, app.AppID)
	if err != nil {
		slog.Error("document of a private base not read", "appId", app.AppID, "error", err)
	}
	document := storage.BaseDocument{
		Original: current.original,
		Document: result.Document,
		Saved:    previous.Saved && previous.Original == current.original,
	}
	if err := m.keep(ctx, baseID, app.AppID, document); err != nil {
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
	own, err := m.readDocument(ctx, nestedID, app, app.EntryPoint)
	if err != nil {
		return err
	}
	document := storage.BaseDocument{Original: own.original, Document: string(own.body), Saved: true}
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
		nestedID, own, found := m.contentOfID(ctx, added, documentID)
		if !found {
			continue
		}
		document := storage.BaseDocument{
			Original: own.original,
			Document: string(own.body),
			Saved:    true,
			Content:  true,
		}
		return m.keep(ctx, nestedID, added.uri, document)
	}
	return errors.New("document not in the private base")
}

// A new version of an original document takes the place of the one the base
// keeps, saved or not.
func (m *Manager) receiveAvailable(serviceID int) {
	if m.tuned == nil || *m.tuned != serviceID {
		return
	}
	ctx := context.Background()
	m.followTuning(ctx)
	for baseID, base := range m.written[m.open.contextID] {
		m.discardReplaced(ctx, baseID, base.Applications)
	}
}

func (m *Manager) discardReplaced(ctx context.Context, baseID string, apps []storage.PrivateApplication) {
	documents, err := m.store.PrivateBaseDocuments(ctx, baseID)
	if err != nil {
		slog.Error("documents of a private base not read", "baseId", baseID, "error", err)
		return
	}
	for name, document := range documents {
		for _, app := range apps {
			uri := name
			if !document.Content {
				uri = app.EntryPoint
			}
			if !document.Content && app.AppID != name {
				continue
			}
			current, err := m.readDocument(ctx, baseID, app, uri)
			if err == nil && current.original != document.Original {
				m.removeStored(ctx, baseID, name)
				slog.Info("document of the private base discarded: new version of the original", "name", name)
			}
		}
	}
}

// Asks the formatter for an edit in the document of an application that is
// not running (A.3.22.2: the entities are those of an open private base).
func (m *Manager) editStored(ctx context.Context, baseID string, app storage.PrivateApplication,
	command Command) error {
	own, err := m.readDocument(ctx, baseID, app, app.EntryPoint)
	if err != nil {
		return err
	}
	m.edits++
	edit := storedEdit{
		id:       fmt.Sprintf("private-base-%d-%d", m.now().UnixMilli(), m.edits),
		appID:    app.AppID,
		original: own.original,
		command:  command.Name,
		deadline: m.now().Add(storedEditWait),
	}
	message := messageOf(command, app.AppID)
	message["id"] = edit.id
	message["entryPointUrl"] = own.url
	m.open.edit = &edit
	m.publish(ctx, topics.DocEditStored(m.open.contextID, app.AppID), message)
	return nil
}
