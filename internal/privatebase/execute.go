package privatebase

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type wireApplicationRequest struct {
	ServiceContextID string `json:"serviceContextId"`
	AppID            string `json:"appId"`
}

type wireApplicationChange struct {
	ServiceContextID string `json:"serviceContextId"`
	AppID            string `json:"appId"`
	Change           string `json:"change"`
	Stored           bool   `json:"stored"`
}

// The changes of an application in a base.
const (
	changeAdded   = "added"
	changeRemoved = "removed"
)

const (
	allFiles       = "all"
	externalMemory = "extMem"
	zeroStartTime  = "0"
	nclAppType     = "TV30-Ginga-NCL"
)

// executeDue executes the commands whose instant arrived, in order, and
// gives the instant of the next one, or the deadline of the edit they wait
// for.
func (m *Manager) executeDue(ctx context.Context) time.Time {
	for {
		if edit := m.open.edit; edit != nil {
			if edit.deadline.After(m.now()) {
				return edit.deadline
			}
			slog.Error("editing command without an answer of the formatter", "command", edit.command, "appId", edit.appID)
			m.open.edit = nil
		}
		if len(m.waiting) == 0 {
			return time.Time{}
		}
		first := m.waiting[0]
		if first.at.After(m.now()) {
			return first.at
		}
		m.waiting = m.waiting[1:]
		if err := m.execute(ctx, first.command); err != nil {
			slog.Error("editing command refused", "command", first.command.Name,
				"baseId", first.command.Arguments[baseIDParameter], "error", err)
			continue
		}
		slog.Info("editing command executed", "command", first.command.Name,
			"baseId", first.command.Arguments[baseIDParameter])
		m.write(ctx)
	}
}

// Only the default base of the tuned service and the ones nested in it are
// controlled by its commands (A.3.22.2).
func (m *Manager) execute(ctx context.Context, command Command) error {
	baseID := command.Arguments[baseIDParameter]
	if m.open.contextID == "" {
		return errors.New("no private base open: service unknown")
	}
	if !m.isOfService(baseID) {
		return errors.New("not a private base of the tuned service")
	}
	if command.Arguments[locationParameter] == externalMemory {
		return errors.New("no external memory")
	}
	if command.Arguments[locationParameter] != "" {
		return fmt.Errorf("location %q unknown", command.Arguments[locationParameter])
	}
	state := m.open.states[baseID]
	isOpen := state != "" && state != stateClosed
	if command.Name != openBase && command.Name != removeBase && !isOpen {
		return errors.New("private base not open")
	}
	switch command.Name {
	case openBase:
		m.openBase(ctx, baseID, isOpen)
	case activateBase:
		m.activateBase(baseID)
	case deactivateBase:
		m.open.states[baseID] = stateInactive
	case closeBase:
		return m.closeBase(ctx, baseID)
	case removeBase:
		return m.removeBase(ctx, baseID, state)
	case saveBase:
		return m.saveBase(ctx, baseID)
	case addDocument:
		return m.addDocument(ctx, baseID, command)
	case addApplication:
		return m.addApplication(ctx, baseID, command)
	case removeDocument:
		return m.removeDocument(ctx, baseID, command)
	case removeApplication:
		return m.removeApplication(ctx, baseID, command)
	case saveDocument:
		return m.saveDocument(ctx, baseID, command)
	case saveApplication:
		return m.saveApplication(ctx, baseID, command)
	case startDocument:
		return m.startDocument(ctx, baseID, command)
	case stopDocument:
		return m.stopDocument(ctx, baseID, command)
	default:
		return m.editDocument(ctx, baseID, command)
	}
	return nil
}

func (m *Manager) openBase(ctx context.Context, baseID string, isOpen bool) {
	delete(m.open.removedBases, baseID)
	if !isOpen {
		m.open.states[baseID] = stateOpen
		m.restoreDocuments(ctx, baseID)
	}
}

// One base at a time is active. The inactive bases nested in the default one
// are open again when it is activated: all the applications within it are
// eligible to be launched (A.3.22.2, Table A.38).
func (m *Manager) activateBase(baseID string) {
	left := stateInactive
	if baseID == m.open.contextID {
		left = stateOpen
	}
	for otherID, state := range m.open.states {
		if state == stateActive || state == stateInactive {
			m.open.states[otherID] = left
		}
	}
	m.open.states[baseID] = stateActive
}

// A base is deactivated before it closes (A.3.22.2, Table A.38): one whose
// applications are eligible to be launched is refused. The bases nested in
// the default one close with it.
func (m *Manager) closeBase(ctx context.Context, baseID string) error {
	closing := []string{baseID}
	if baseID == m.open.contextID {
		for nestedID, state := range m.open.states {
			if state == stateActive {
				return fmt.Errorf("private base %s is active", nestedID)
			}
			if nestedID != baseID {
				closing = append(closing, nestedID)
			}
		}
	}
	if m.isEligible(baseID) {
		return errors.New("private base not deactivated")
	}
	for _, closed := range closing {
		m.open.states[closed] = stateClosed
		m.forgetDocuments(func(document addedDocument) bool { return document.baseID == closed })
		m.discard(ctx, m.open.contextID, closed)
	}
	return nil
}

func (m *Manager) removeBase(ctx context.Context, baseID string, state string) error {
	if state != stateClosed {
		return errors.New("private base not closed")
	}
	removed := []string{baseID}
	if baseID == m.open.contextID {
		for nestedID := range m.open.states {
			if nestedID != baseID {
				removed = append(removed, nestedID)
			}
		}
	}
	for _, id := range removed {
		if id != m.open.contextID {
			m.removeDocuments(ctx, id)
		}
		for _, app := range m.written[m.open.contextID][id].Applications {
			m.announce(ctx, app.AppID, changeRemoved, false)
		}
		m.open.removedBases[id] = true
		delete(m.open.states, id)
	}
	return nil
}

// Every application of the base with all its files stored is persisted.
func (m *Manager) saveBase(ctx context.Context, baseID string) error {
	for _, nestedID := range m.reachedFrom(baseID) {
		for _, app := range m.written[m.open.contextID][nestedID].Applications {
			if err := m.persistApplication(ctx, nestedID, app); err != nil {
				slog.Error("application not persisted with its base", "appId", app.AppID, "error", err)
			}
		}
	}
	return nil
}

// The document is the entry point of an application the BALD signals or,
// else, content for a <media> of the documents of the base (A.3.5): it is
// among the files of an application and does not start by itself.
func (m *Manager) addDocument(ctx context.Context, baseID string, command Command) error {
	uris := uriList(command.Arguments[uriListParameter])
	if len(uris) == 0 {
		return errors.New("no document in URIList")
	}
	for _, entry := range m.signaled() {
		if slices.Contains(uris, entry.entryPoint()) && m.reaches(baseID, entry.AppContextID) {
			m.add(ctx, entry, addition{}, false)
			return nil
		}
	}
	for _, uri := range uris {
		m.addContent(baseID, uri)
	}
	return nil
}

func (m *Manager) addContent(baseID string, uri string) {
	isAdded := slices.ContainsFunc(m.open.documents, func(other addedDocument) bool {
		return other.baseID == baseID && other.uri == uri
	})
	if !isAdded {
		m.open.documents = append(m.open.documents, addedDocument{baseID: baseID, uri: uri})
	}
}

// The entry point of the application comes from the BALD.
func (m *Manager) addApplication(ctx context.Context, baseID string, command Command) error {
	entry, found := m.signaledApplication(baseID, command.Arguments[applicationIDParameter])
	if !found {
		return errors.New("application not in the BALD of the private base")
	}
	minimum := command.Arguments[minResourcesParameter]
	added := addition{
		allResources: minimum == allFiles,
		persist:      command.Arguments[storageParameter] != "",
	}
	if !added.allResources {
		added.minResources = uriList(minimum)
	}
	m.add(ctx, entry, added, added.persist || minimum != "")
	return nil
}

func (m *Manager) add(ctx context.Context, entry Entry, added addition, stored bool) {
	delete(m.open.removedApps, entry.AppID)
	m.open.added[entry.AppID] = added
	m.announce(ctx, entry.AppID, changeAdded, stored)
}

// The notice ends the application if it runs and takes its files out of
// the cache.
func (m *Manager) removeApplication(ctx context.Context, baseID string, command Command) error {
	nestedID, app, found := m.application(ctx, baseID, command)
	if !found {
		return errors.New("application not in the private base")
	}
	m.removeDocuments(ctx, nestedID)
	m.open.removedApps[app.AppID] = true
	delete(m.open.added, app.AppID)
	m.forgetDocuments(func(document addedDocument) bool { return document.appID == app.AppID })
	m.announce(ctx, app.AppID, changeRemoved, false)
	return nil
}

// The document of an entry point is removed with its application, which has
// no other (Table 5); one added as content leaves the base alone.
func (m *Manager) removeDocument(ctx context.Context, baseID string, command Command) error {
	if _, _, isApplication := m.application(ctx, baseID, command); isApplication {
		return m.removeApplication(ctx, baseID, command)
	}
	count := len(m.open.documents)
	m.forgetDocuments(func(document addedDocument) bool {
		if !m.reachesDocument(baseID, document) {
			return false
		}
		nestedID, _, isNamed := m.contentOfID(ctx, document, command.Arguments[documentIDParameter])
		if isNamed {
			m.removeStored(ctx, nestedID, document.uri)
		}
		return isNamed
	})
	if len(m.open.documents) == count {
		return errors.New("document not in the private base")
	}
	return nil
}

// An application is stopped before it is persisted.
func (m *Manager) saveApplication(ctx context.Context, baseID string, command Command) error {
	nestedID, app, found := m.application(ctx, baseID, command)
	if !found {
		return errors.New("application not in the private base")
	}
	if !app.Completion {
		return errors.New("application without all its files stored")
	}
	if running, isRunning := m.running(ctx); isRunning && running.AppID == app.AppID {
		m.requestApplication(ctx, topics.EndRequest(), app.AppID)
	}
	return m.persistApplication(ctx, nestedID, app)
}

func (m *Manager) persistApplication(ctx context.Context, baseID string, app storage.PrivateApplication) error {
	if app.Persistent {
		return nil
	}
	if !app.Completion {
		return errors.New("application without all its files stored")
	}
	return m.store.PrivateBasePersist(ctx, baseID)
}

// An application that does not run is started by the lifecycle manager; the
// document of the one that runs, by the formatter.
func (m *Manager) startDocument(ctx context.Context, baseID string, command Command) error {
	start := command.Arguments[startTimeParameter]
	if start == zeroStartTime {
		command = immediate(command)
		start = ""
	}
	if start != "" {
		at, err := startInstant(start)
		if err != nil {
			return err
		}
		if at.After(m.now()) {
			m.enqueue(immediate(command), at)
			return nil
		}
	}
	nestedID, app, found := m.application(ctx, baseID, command)
	if !found {
		return errors.New("document not in the private base")
	}
	if !m.isEligible(nestedID) {
		return errors.New("private base not active")
	}
	if running, isRunning := m.running(ctx); isRunning && running.AppID == app.AppID {
		return m.editDocument(ctx, baseID, command)
	}
	m.open.startAt = nil
	if command.Arguments[interfaceIDParameter] != "" || start != "" {
		m.open.startAt = &documentStart{
			appID:       app.AppID,
			documentID:  documentOf(command, app.AppID),
			interfaceID: command.Arguments[interfaceIDParameter],
			startTime:   start,
		}
	}
	m.requestApplication(ctx, topics.StartRequest(), app.AppID)
	return nil
}

// The document that stops ends its application (Table A.39, DESTROY).
func (m *Manager) stopDocument(ctx context.Context, baseID string, command Command) error {
	nestedID, app, found := m.application(ctx, baseID, command)
	if !found {
		return errors.New("document not in the private base")
	}
	if !m.isEligible(nestedID) {
		return errors.New("private base not active")
	}
	if running, isRunning := m.running(ctx); !isRunning || running.AppID != app.AppID {
		return errors.New("document is not of the application running")
	}
	m.requestApplication(ctx, topics.EndRequest(), app.AppID)
	return nil
}

// A command for the formatter: its parameters by name, but the base.
func (m *Manager) editDocument(ctx context.Context, baseID string, command Command) error {
	if !needsPresentation(command.Name) {
		running, isRunning := m.running(ctx)
		nestedID, app, found := m.application(ctx, baseID, command)
		if found && (!isRunning || running.AppID != app.AppID) {
			return m.editStored(ctx, nestedID, app, command)
		}
	}
	running, err := m.runningIn(ctx, baseID, command)
	if err != nil {
		return err
	}
	if running.AppType != nclAppType {
		return errors.New("application running is not an NCL one")
	}
	m.publish(ctx, topics.DocEdit(running.ServiceContextID, running.AppID), messageOf(command, running.AppID))
	return nil
}

func needsPresentation(name string) bool {
	return slices.Contains([]string{startDocument, stopDocument, pauseDocument, resumeDocument}, name)
}

func messageOf(command Command, appID string) map[string]any {
	message := map[string]any{"command": command.Name}
	setPresent(message, documentIDParameter, documentOf(command, appID))
	for name, argument := range command.Arguments {
		switch {
		case name == documentIDParameter:
		case name == baseIDParameter || argument == "" && name != valueParameter:
		case name == uriListParameter:
			message[name] = uriList(argument)
		default:
			message[name] = argument
		}
	}
	return message
}

// The formatter has the document of the application started by
// startDocument: it starts again from the interface and the instant of the
// command.
func (m *Manager) receiveNodes(doc topics.DocTopic, payload []byte) {
	m.followOpened(doc, len(payload) > 0)
	start := m.open.startAt
	if start == nil || len(payload) == 0 || doc.Service != m.open.contextID || doc.App != start.appID {
		return
	}
	m.open.startAt = nil
	for _, name := range []string{stopDocument, startDocument} {
		message := map[string]any{"command": name}
		setPresent(message, documentIDParameter, start.documentID)
		if name == startDocument {
			setPresent(message, interfaceIDParameter, start.interfaceID)
			setPresent(message, startTimeParameter, start.startTime)
		}
		m.publish(context.Background(), topics.DocEdit(doc.Service, doc.App), message)
	}
}

// The original an application opened is the one of the first inventory of
// its nodes; it runs until the empty one. A document it replaces leaves the
// base, as no event tells a new version by broadband.
func (m *Manager) followOpened(doc topics.DocTopic, isRunning bool) {
	if doc.Service != m.open.contextID {
		return
	}
	if !isRunning {
		delete(m.open.opened, doc.App)
		return
	}
	baseID, app, found := m.find(m.open.contextID, doc.App)
	if !found || m.open.opened[doc.App] != "" {
		return
	}
	ctx := context.Background()
	own, err := m.readDocument(ctx, baseID, app, app.EntryPoint)
	if err != nil {
		slog.Error("document of the running application not read", "appId", app.AppID, "error", err)
		return
	}
	m.open.opened[app.AppID] = own.original
	m.discardReplaced(ctx, baseID, []storage.PrivateApplication{app})
}

// The documentId for the formatter, which knows the id of the document only:
// none when it is the @appId (Table A.39).
func documentOf(command Command, appID string) string {
	documentID := command.Arguments[documentIDParameter]
	if documentID == appID {
		return ""
	}
	return documentID
}

func setPresent(message map[string]any, name string, value string) {
	if value != "" {
		message[name] = value
	}
}

// The running application, when the command reaches it: its base is baseId
// or nested in it, and is eligible, and documentId is not another
// application of the bases. The formatter refuses a documentId that is not
// the id of its document.
func (m *Manager) runningIn(ctx context.Context, baseID string, command Command) (storage.App, error) {
	running, isRunning := m.running(ctx)
	if !isRunning {
		return storage.App{}, errors.New("no application running")
	}
	documentID := command.Arguments[documentIDParameter]
	_, _, isApplication := m.find(m.open.contextID, documentID)
	nestedID, _, found := m.find(baseID, running.AppID)
	if !found || documentID == "" || isApplication && documentID != running.AppID {
		return storage.App{}, errors.New("document is not of the application running")
	}
	if !m.isEligible(nestedID) {
		return storage.App{}, errors.New("private base not active")
	}
	return running, nil
}

func (m *Manager) running(ctx context.Context) (storage.App, bool) {
	running, found, err := m.store.CurrentAppRead(ctx)
	if err != nil {
		slog.Error("running application not read", "error", err)
		return storage.App{}, false
	}
	return running, found && running.ServiceContextID == m.open.contextID
}

func (m *Manager) forgetDocuments(isGone func(addedDocument) bool) {
	m.open.documents = slices.DeleteFunc(m.open.documents, isGone)
}

// The application of a command and its base: by applicationId or by
// documentId, which is its @appId (Table A.39) or the id of the NCL document
// of its entry point.
func (m *Manager) application(ctx context.Context, baseID string, command Command) (string,
	storage.PrivateApplication, bool) {
	documentID := command.Arguments[documentIDParameter]
	nestedID, app, found := m.find(baseID, cmp.Or(command.Arguments[applicationIDParameter], documentID))
	if found || documentID == "" {
		return nestedID, app, found
	}
	return m.applicationOfDocument(ctx, baseID, documentID)
}

func (m *Manager) find(baseID string, appID string) (string, storage.PrivateApplication, bool) {
	for _, nestedID := range m.reachedFrom(baseID) {
		for _, app := range m.written[m.open.contextID][nestedID].Applications {
			if app.AppID == appID {
				return nestedID, app, true
			}
		}
	}
	return "", storage.PrivateApplication{}, false
}

// The default base reaches the open ones nested in it.
func (m *Manager) reachedFrom(baseID string) []string {
	if baseID != m.open.contextID {
		return []string{baseID}
	}
	reached := []string{}
	for nestedID, state := range m.open.states {
		if state != stateClosed {
			reached = append(reached, nestedID)
		}
	}
	slices.Sort(reached)
	return reached
}

func (m *Manager) reaches(baseID string, nestedID string) bool {
	return slices.Contains(m.reachedFrom(baseID), nestedID)
}

// The base is eligible to have its applications launched: active, or open
// under the active default base.
func (m *Manager) isEligible(baseID string) bool {
	state := m.open.states[baseID]
	return state == stateActive || state == stateOpen && m.open.states[m.open.contextID] == stateActive
}

// The default base, those opened and those of the BALD, removed or not.
func (m *Manager) isOfService(baseID string) bool {
	if baseID == m.open.contextID || m.open.states[baseID] != "" || m.open.removedBases[baseID] {
		return true
	}
	return slices.ContainsFunc(m.signaled(), func(entry Entry) bool {
		return entry.AppContextID == baseID
	})
}

func (m *Manager) signaled() []Entry {
	if m.tuned == nil {
		return nil
	}
	return m.balds[*m.tuned]
}

func (m *Manager) signaledApplication(baseID string, appID string) (Entry, bool) {
	for _, entry := range m.signaled() {
		if entry.AppID == appID && m.reaches(baseID, entry.AppContextID) {
			return entry, true
		}
	}
	return Entry{}, false
}

func (m *Manager) announce(ctx context.Context, appID string, change string, stored bool) {
	message := wireApplicationChange{ServiceContextID: m.open.contextID, AppID: appID, Change: change, Stored: stored}
	m.publish(ctx, topics.PrivateBaseApplication(), message)
}

func (m *Manager) requestApplication(ctx context.Context, topic string, appID string) {
	m.publish(ctx, topic, wireApplicationRequest{ServiceContextID: m.open.contextID, AppID: appID})
}

// The command without its startTime, which has arrived.
func immediate(command Command) Command {
	arguments := map[string]string{}
	for name, argument := range command.Arguments {
		if name != startTimeParameter {
			arguments[name] = argument
		}
	}
	return Command{Name: command.Name, Arguments: arguments}
}

// An instant of IETF RFC 9557: RFC 3339 with an optional suffix in
// brackets.
func startInstant(text string) (time.Time, error) {
	stamp, _, _ := strings.Cut(text, "[")
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return time.Time{}, fmt.Errorf("startTime %q is not an instant of RFC 9557", text)
	}
	return at, nil
}
