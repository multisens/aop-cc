package privatebase

import (
	"context"
	"log/slog"
	"maps"
	"reflect"
	"slices"

	"github.com/multisens/aop-cc/internal/cache"
	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type wireBases struct {
	ServiceContextID string `json:"serviceContextId"`
}

// @controlCode values the bases follow (10.1, Table A.39).
const (
	storedAutostart = "STORED_AUTOSTART"
	storedPresent   = "STORED_PRESENT"
	storedRemove    = "STORED_REMOVE"
	kill            = "KILL"
)

// write computes the bases of every DTV service context and writes those
// that changed, with a notice.
func (m *Manager) write(ctx context.Context) {
	persisted, err := m.persisted(ctx)
	if err != nil {
		slog.Error("private bases not computed: persisted applications not read", "error", err)
		return
	}
	entries := m.entriesByContext()
	contexts := slices.Collect(maps.Keys(entries))
	for contextID := range m.written {
		if _, signaled := entries[contextID]; !signaled {
			contexts = append(contexts, contextID)
		}
	}
	if m.open.contextID != "" && !slices.Contains(contexts, m.open.contextID) {
		contexts = append(contexts, m.open.contextID)
	}
	slices.Sort(contexts)
	for _, contextID := range contexts {
		var bases map[string]storage.PrivateBase
		if contextID == m.open.contextID {
			bases = m.openBases(ctx, entries[contextID], persisted)
		} else {
			bases = m.closedBases(contextID, entries[contextID], persisted)
		}
		if reflect.DeepEqual(bases, m.written[contextID]) || len(bases) == 0 && len(m.written[contextID]) == 0 {
			continue
		}
		if err := m.store.PrivateBasesWrite(ctx, contextID, bases); err != nil {
			slog.Error("private bases not written", "serviceContextId", contextID, "error", err)
			continue
		}
		m.written[contextID] = bases
		m.publish(ctx, topics.PrivateBases(), wireBases{ServiceContextID: contextID})
	}
}

// The entries of the BALD of each DTV service context with one.
func (m *Manager) entriesByContext() map[string][]Entry {
	entries := map[string][]Entry{}
	for serviceID, bald := range m.balds {
		if contextID, known := m.serviceContext(serviceID); known {
			entries[contextID] = bald
		}
	}
	return entries
}

// The bases of the tuned service: the default one and one for each
// Application Context ID, which opens when it is first signaled. An
// application signaled as stored, or added to be, is persisted once every
// file of it is in the cache.
func (m *Manager) openBases(ctx context.Context, entries []Entry,
	persisted map[string]bool) map[string]storage.PrivateBase {
	bases := map[string]storage.PrivateBase{}
	states := map[string]cache.State{}
	m.assignDocuments(ctx)
	for _, entry := range entries {
		baseID := entry.AppContextID
		if m.open.removedBases[baseID] || m.open.removedApps[entry.AppID] {
			continue
		}
		if leavesBase(entry, persisted) {
			if hasApplication(m.written[m.open.contextID][baseID], entry.AppID) {
				m.removeDocuments(ctx, baseID)
			}
			continue
		}
		if m.open.states[baseID] == "" {
			m.open.states[baseID] = stateOpen
			m.restoreDocuments(ctx, baseID)
		}
		content, asked := states[baseID]
		if !asked {
			content = m.contentOf(ctx, baseID)
			states[baseID] = content
		}
		addition := m.open.added[entry.AppID]
		isStored := entry.ControlCode == storedAutostart || entry.ControlCode == storedPresent
		if content.Complete && !persisted[baseID] && (isStored || addition.persist) {
			m.persist(ctx, baseID, persisted)
		}
		if isStored {
			addition.allResources = true
		}
		isClosed := m.open.states[baseID] == stateClosed
		if isClosed && !persisted[baseID] {
			continue
		}
		app := applicationOf(entry, content, addition, persisted[baseID])
		m.addDocumentFiles(&app)
		addApplicationNode(bases, baseID, app)
	}
	m.keepPersisted(bases, m.open.contextID, persisted)
	for baseID, state := range m.open.states {
		setState(bases, baseID, state)
	}
	setPersistent(bases, m.open.contextID)
	return bases
}

// The added documents without an application belong to the NCL one that runs,
// when their base reaches it.
func (m *Manager) assignDocuments(ctx context.Context) {
	isUnassigned := func(document addedDocument) bool { return document.appID == "" }
	if !slices.ContainsFunc(m.open.documents, isUnassigned) {
		return
	}
	running, isRunning := m.running(ctx)
	if !isRunning || running.AppType != nclAppType {
		return
	}
	for i, document := range m.open.documents {
		if _, _, isReached := m.find(document.baseID, running.AppID); isReached && isUnassigned(document) {
			m.open.documents[i].appID = running.AppID
		}
	}
}

// The files of the documents added to the application join its files, not
// the ones it needs to start.
func (m *Manager) addDocumentFiles(app *storage.PrivateApplication) {
	for _, document := range m.open.documents {
		isListed := slices.ContainsFunc(app.Files, func(file storage.PrivateFile) bool { return file.URI == document.uri })
		if document.appID != app.AppID || isListed {
			continue
		}
		app.Files = append(app.Files, storage.PrivateFile{URI: document.uri})
	}
}

// The bases of a service that is not tuned: closed, with the persisted
// applications only.
func (m *Manager) closedBases(contextID string, entries []Entry,
	persisted map[string]bool) map[string]storage.PrivateBase {
	bases := map[string]storage.PrivateBase{}
	for _, entry := range entries {
		setState(bases, entry.AppContextID, stateClosed)
	}
	m.keepPersisted(bases, contextID, persisted)
	if len(bases) > 0 {
		setState(bases, contextID, stateClosed)
	}
	for baseID := range bases {
		setState(bases, baseID, stateClosed)
	}
	setPersistent(bases, contextID)
	return bases
}

// The persisted applications last written stay in their base, signaled or
// not, but those a command removed.
func (m *Manager) keepPersisted(bases map[string]storage.PrivateBase, contextID string, persisted map[string]bool) {
	isOpen := contextID == m.open.contextID
	for baseID, base := range m.written[contextID] {
		if !persisted[baseID] || isOpen && m.open.removedBases[baseID] {
			continue
		}
		for _, app := range base.Applications {
			if !app.Persistent || isOpen && m.open.removedApps[app.AppID] {
				continue
			}
			addApplicationNode(bases, baseID, app)
		}
		if isOpen && m.open.states[baseID] == "" {
			m.open.states[baseID] = stateOpen
		}
	}
}

func (m *Manager) contentOf(ctx context.Context, appContextID string) cache.State {
	content, err := m.cache.State(ctx, appContextID)
	if err != nil {
		slog.Error("cache not asked for the files of a private base", "baseId", appContextID, "error", err)
		return cache.State{}
	}
	return content
}

func (m *Manager) persist(ctx context.Context, appContextID string, persisted map[string]bool) {
	if err := m.store.PrivateBasePersist(ctx, appContextID); err != nil {
		slog.Error("application not persisted", "appContextId", appContextID, "error", err)
		return
	}
	persisted[appContextID] = true
	slog.Info("application persisted", "appContextId", appContextID)
}

func (m *Manager) persisted(ctx context.Context) (map[string]bool, error) {
	contexts, err := m.store.PersistedContexts(ctx)
	if err != nil {
		return nil, err
	}
	persisted := map[string]bool{}
	for _, contextID := range contexts {
		persisted[contextID] = true
	}
	return persisted, nil
}

// Table A.39: STORED_REMOVE removes the application; KILL, unless it is
// persisted.
func leavesBase(entry Entry, persisted map[string]bool) bool {
	return entry.ControlCode == storedRemove || entry.ControlCode == kill && !persisted[entry.AppContextID]
}

// The applicationId node of an entry, with the files of its Application
// Context ID.
func applicationOf(entry Entry, content cache.State, added addition, isPersisted bool) storage.PrivateApplication {
	app := storage.PrivateApplication{
		AppID:        entry.AppID,
		AppName:      entry.AppName,
		Persistent:   isPersisted,
		EntryPoint:   entry.entryPoint(),
		MinResources: []string{},
		Completion:   content.Complete,
		Files:        []storage.PrivateFile{},
	}
	for _, uri := range content.Files {
		app.Files = append(app.Files, storage.PrivateFile{URI: uri, Completion: 1})
	}
	for _, uri := range content.Missing {
		app.Files = append(app.Files, storage.PrivateFile{URI: uri})
	}
	slices.SortFunc(app.Files, func(one storage.PrivateFile, other storage.PrivateFile) int {
		if one.URI < other.URI {
			return -1
		}
		return 1
	})
	if added.allResources {
		for _, file := range app.Files {
			app.MinResources = append(app.MinResources, file.URI)
		}
	} else if len(added.minResources) > 0 {
		app.MinResources = added.minResources
	}
	return app
}

func (e Entry) entryPoint() string {
	if e.BbandEntryPointURL != "" {
		return e.BbandEntryPointURL
	}
	return e.BcastEntryPointURL
}

// Adds the application to the base; not twice, nor without an entry point.
func addApplicationNode(bases map[string]storage.PrivateBase, baseID string, app storage.PrivateApplication) {
	base := baseOf(bases, baseID)
	if !hasApplication(base, app.AppID) && app.EntryPoint != "" {
		base.Applications = append(base.Applications, app)
	}
	bases[baseID] = base
}

func hasApplication(base storage.PrivateBase, appID string) bool {
	return slices.ContainsFunc(base.Applications, func(app storage.PrivateApplication) bool {
		return app.AppID == appID
	})
}

func setState(bases map[string]storage.PrivateBase, baseID string, state string) {
	base := baseOf(bases, baseID)
	base.State = state
	bases[baseID] = base
}

// A base is persistent when all its applications are; the default one, when
// all those of its nested bases are.
func setPersistent(bases map[string]storage.PrivateBase, defaultID string) {
	count, allPersistent := 0, true
	for baseID, base := range bases {
		base.Persistent = len(base.Applications) > 0
		for _, app := range base.Applications {
			base.Persistent = base.Persistent && app.Persistent
			allPersistent = allPersistent && app.Persistent
			count++
		}
		bases[baseID] = base
	}
	if base, found := bases[defaultID]; found {
		base.Persistent = count > 0 && allPersistent
		bases[defaultID] = base
	}
}

func baseOf(bases map[string]storage.PrivateBase, baseID string) storage.PrivateBase {
	base, found := bases[baseID]
	if !found {
		base = storage.PrivateBase{Applications: []storage.PrivateApplication{}}
	}
	return base
}
