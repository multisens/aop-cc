// Package privatebase is aop-private-base-manager (ABNT NBR 25608, 7.11):
// it keeps the private bases of each DTV service context and the Private
// Base Data Structure that describes them, and executes the editing commands
// of the DASH stream of the tuned service (A.3.22.2). The application
// lifecycle manager starts and ends the applications, and the NCL formatter
// edits the document.
package privatebase

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/multisens/aop-cc/internal/cache"
	"github.com/multisens/aop-cc/internal/proxy"
	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Publisher publishes a message that is not retained.
type Publisher interface {
	PublishEvent(ctx context.Context, topic string, payload []byte) error
}

// Store keeps the private bases and reads the running application.
type Store interface {
	PrivateBasesWrite(ctx context.Context, serviceContextID string, bases map[string]storage.PrivateBase) error
	PrivateBases(ctx context.Context, serviceContextID string) (map[string]storage.PrivateBase, error)
	PrivateBaseContexts(ctx context.Context) ([]string, error)
	PrivateBasePersist(ctx context.Context, appContextID string) error
	PersistedContexts(ctx context.Context) ([]string, error)
	PrivateBaseDocumentWrite(ctx context.Context, appContextID string, name string, document storage.BaseDocument,
		now time.Time, quota storage.Quota) (bool, storage.Evicted, error)
	PrivateBaseDocument(ctx context.Context, appContextID string, name string) (storage.BaseDocument, bool, error)
	PrivateBaseDocuments(ctx context.Context, appContextID string) (map[string]storage.BaseDocument, error)
	PrivateBaseDocumentRemove(ctx context.Context, appContextID string, name string) error
	PrivateBaseDocumentsRemove(ctx context.Context, appContextID string) error
	CurrentAppRead(ctx context.Context) (storage.App, bool, error)
}

// CacheReader tells what the Application Context Cache has of an
// Application Context ID.
type CacheReader interface {
	State(ctx context.Context, appContextID string) (cache.State, error)
}

// Reader reads a file from the object proxy, by the URL of its origin, with
// the digest of its original.
type Reader interface {
	Read(ctx context.Context, url string) (body []byte, original string, err error)
}

// Manager keeps what it subscribes to, the bases of the tuned service and
// the commands waiting for their instant.
type Manager struct {
	publisher Publisher
	store     Store
	cache     CacheReader
	reader    Reader
	origins   proxy.Origins
	quota     storage.Quota
	now       func() time.Time
	mu        sync.Mutex
	// globalServiceId of each serviceId, by the SLT of each RF channel.
	contexts map[int]map[int]string
	balds    map[int][]Entry
	tuned    *int
	open     service
	// The bases of each DTV service context as last written.
	written map[string]map[string]storage.PrivateBase
	waiting []waiting
	changed chan struct{}
	// The number of edits without a presentation, for the id of the next.
	edits int
}

// Entry is an EntryPackage of the BALD (10.1.2, Table 10), as far as the
// manager reads it.
type Entry struct {
	AppID              string `json:"appId"`
	AppContextID       string `json:"appContextId"`
	AppName            string `json:"appName"`
	ControlCode        string `json:"controlCode"`
	BbandEntryPointURL string `json:"bbandEntryPointUrl"`
	BcastEntryPointURL string `json:"bcastEntryPointUrl"`
}

// The tuned service, whose bases the commands reach: the state of each
// base; the bases, the applications removed by command; the applications
// added by command.
type service struct {
	contextID    string
	states       map[string]string
	removedBases map[string]bool
	removedApps  map[string]bool
	added        map[string]addition
	// The documents added by command that are no entry point of the BALD.
	documents []addedDocument
	// The document to start from an interface or a past instant once its
	// application runs.
	startAt *documentStart
	// The digest of the original of the document each application opened, by
	// appId, while it runs.
	opened map[string]string
	// The edit the formatter makes in the document of an application that is
	// not running; the next commands wait for it.
	edit *storedEdit
}

// The parameters of addApplication: the files the application starts with,
// all or listed, and whether it is to be persisted.
type addition struct {
	allResources bool
	minResources []string
	persist      bool
}

// A file of a document added to a base as content of its applications. It
// belongs to the application that ran when it was added or, without one, to
// the next that runs.
type addedDocument struct {
	baseID string
	appID  string
	uri    string
}

type documentStart struct {
	appID       string
	documentID  string
	interfaceID string
	startTime   string
}

// An edit without a presentation: the document it changes and until when its
// result is awaited.
type storedEdit struct {
	id       string
	appID    string
	original string
	command  string
	deadline time.Time
}

// A command and the instant it is for.
type waiting struct {
	command Command
	at      time.Time
}

type wireBald struct {
	EntryPackage []Entry `json:"EntryPackage"`
}

type wireSlt struct {
	Service []struct {
		ServiceID       *int   `json:"serviceId"`
		GlobalServiceID string `json:"globalServiceId"`
	} `json:"Service"`
}

type wireTuning struct {
	ServiceID *int `json:"serviceId"`
}

// The body of Table C.36, as far as the manager reads it.
type wireEvent struct {
	EventTime     float64  `json:"eventTime"`
	CurrentTime   *float64 `json:"currentTime"`
	Data          string   `json:"data"`
	Base64Encoded bool     `json:"base64Encoded"`
}

// The values of the state attribute (Table 5).
const (
	stateOpen     = "open"
	stateActive   = "active"
	stateInactive = "inactive"
	stateClosed   = "closed"
)

// The wait without a command ahead: the loop wakes on a change anyway.
const idleWait = time.Hour

// The wait for the result of an edit without a presentation.
const storedEditWait = 5 * time.Second

// New gives a Manager without anything received.
func New(publisher Publisher, store Store, cacheReader CacheReader, reader Reader, origins proxy.Origins,
	quota storage.Quota, now func() time.Time) *Manager {
	return &Manager{
		publisher: publisher,
		store:     store,
		cache:     cacheReader,
		reader:    reader,
		origins:   origins,
		quota:     quota,
		now:       now,
		contexts:  map[int]map[int]string{},
		balds:     map[int][]Entry{},
		written:   map[string]map[string]storage.PrivateBase{},
		changed:   make(chan struct{}, 1),
	}
}

// Filters are the topics the manager subscribes to.
func Filters() []string {
	return []string{
		topics.Tuned(),
		topics.LLSTableFilter(topics.SLT),
		topics.SLSFragmentFilter(topics.BALD),
		topics.EditingEvent(),
		topics.DocNodesFilter(),
		topics.DocEditResultFilter(),
		topics.ObjectFilter(topics.ObjectAvailable),
	}
}

// Receive takes a message of one of the Filters; an empty payload removes
// what the topic held.
func (m *Manager) Receive(topic string, payload []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.CacheChanged()
	if topic == topics.Tuned() {
		m.receiveTuning(payload)
		return
	}
	if topic == topics.EditingEvent() {
		m.receiveEvent(payload)
		return
	}
	if bsid, table, isLls := topics.LLSTable(topic); isLls && table == topics.SLT {
		m.receiveSlt(bsid, payload)
		return
	}
	if serviceID, fragment, isSls := topics.SLSFragment(topic); isSls && fragment == topics.BALD {
		m.receiveBald(serviceID, payload)
		return
	}
	if serviceID, _, isObject := topics.ObjectEvent(topic); isObject {
		m.receiveAvailable(serviceID)
		return
	}
	if doc, isDoc := topics.ParseDoc(topic); isDoc && doc.IsDocNodes() {
		m.receiveNodes(doc, payload)
		return
	} else if isDoc && doc.IsEditResult() {
		m.receiveEditResult(doc, payload)
		return
	}
	slog.Error("message ignored: not a topic of the private base manager", "topic", topic)
}

// CacheChanged asks for the bases to be computed again.
func (m *Manager) CacheChanged() {
	select {
	case m.changed <- struct{}{}:
	default:
	}
}

// Run closes the bases a previous run left open, then follows each change
// and executes each command at its instant, until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	m.mu.Lock()
	m.load(ctx)
	m.mu.Unlock()
	for {
		m.mu.Lock()
		next := m.apply(ctx)
		m.mu.Unlock()
		wait := idleWait
		if !next.IsZero() {
			wait = next.Sub(m.now())
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-m.changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// The bases of a previous run; apply writes them closed. Called with the
// lock held.
func (m *Manager) load(ctx context.Context) {
	contexts, err := m.store.PrivateBaseContexts(ctx)
	if err != nil {
		slog.Error("private bases not read at boot", "error", err)
		return
	}
	for _, contextID := range contexts {
		bases, err := m.store.PrivateBases(ctx, contextID)
		if err != nil {
			slog.Error("private bases not read at boot", "serviceContextId", contextID, "error", err)
			bases = map[string]storage.PrivateBase{}
		}
		m.written[contextID] = bases
		for baseID := range bases {
			m.discard(ctx, contextID, baseID)
		}
	}
}

// apply follows the tuning, writes the bases that changed and executes the
// commands due; it gives the instant of the next command, zero without one.
// Called with the lock held.
func (m *Manager) apply(ctx context.Context) time.Time {
	m.followTuning(ctx)
	m.write(ctx)
	return m.executeDue(ctx)
}

// When the DTV service context is established, its default base is opened
// and activated; the bases of the service left are closed, their
// non-persistent content discarded (A.3.22.2).
func (m *Manager) followTuning(ctx context.Context) {
	contextID := ""
	if m.tuned != nil {
		contextID, _ = m.serviceContext(*m.tuned)
	}
	if contextID == m.open.contextID {
		return
	}
	if m.open.contextID != "" {
		for baseID := range m.written[m.open.contextID] {
			m.discard(ctx, m.open.contextID, baseID)
		}
		slog.Info("private bases closed: service left", "serviceContextId", m.open.contextID)
	}
	m.open = service{
		contextID:    contextID,
		states:       map[string]string{},
		removedBases: map[string]bool{},
		removedApps:  map[string]bool{},
		added:        map[string]addition{},
		opened:       map[string]string{},
	}
	if contextID != "" {
		m.open.states[contextID] = stateActive
		slog.Info("default private base opened and activated", "serviceContextId", contextID)
	}
}

// The documents of a base are not persistent unless they are saved or its
// applications are; the default base has none of its own.
func (m *Manager) discard(ctx context.Context, contextID string, baseID string) {
	if baseID == contextID {
		return
	}
	persisted, err := m.persisted(ctx)
	if err != nil || persisted[baseID] {
		return
	}
	documents, err := m.store.PrivateBaseDocuments(ctx, baseID)
	if err != nil {
		slog.Error("documents of a private base not read", "baseId", baseID, "error", err)
		return
	}
	for name, document := range documents {
		if !document.Saved {
			m.removeStored(ctx, baseID, name)
		}
	}
}

func (m *Manager) removeStored(ctx context.Context, baseID string, name string) {
	if err := m.store.PrivateBaseDocumentRemove(ctx, baseID, name); err != nil {
		slog.Error("document not removed", "baseId", baseID, "name", name, "error", err)
	}
}

// A base that opens has the documents saved in it.
func (m *Manager) restoreDocuments(ctx context.Context, baseID string) {
	documents, err := m.store.PrivateBaseDocuments(ctx, baseID)
	if err != nil {
		slog.Error("documents of a private base not read", "baseId", baseID, "error", err)
		return
	}
	for name, document := range documents {
		if document.Content {
			m.addContent(baseID, name)
		}
	}
}

func (m *Manager) removeDocuments(ctx context.Context, baseID string) {
	if err := m.store.PrivateBaseDocumentsRemove(ctx, baseID); err != nil {
		slog.Error("edited documents not removed", "baseId", baseID, "error", err)
	}
}

func (m *Manager) receiveTuning(payload []byte) {
	var serviceID *int
	if len(payload) > 0 {
		var wire wireTuning
		err := json.Unmarshal(payload, &wire)
		if err != nil || wire.ServiceID == nil {
			slog.Error("tuning does not decode; no service tuned", "error", err)
		} else {
			serviceID = wire.ServiceID
		}
	}
	isSame := m.tuned != nil && serviceID != nil && *m.tuned == *serviceID
	if !isSame {
		m.waiting = nil
	}
	m.tuned = serviceID
}

func (m *Manager) receiveSlt(bsid int, payload []byte) {
	delete(m.contexts, bsid)
	if len(payload) == 0 {
		return
	}
	var wire wireSlt
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("SLT does not decode", "bsid", bsid, "error", err)
		return
	}
	services := map[int]string{}
	for _, item := range wire.Service {
		if item.ServiceID != nil && item.GlobalServiceID != "" {
			services[*item.ServiceID] = item.GlobalServiceID
		}
	}
	m.contexts[bsid] = services
}

// A new BALD signals again the applications the commands removed, and undoes
// what they asked to store.
func (m *Manager) receiveBald(serviceID int, payload []byte) {
	delete(m.balds, serviceID)
	if m.tuned != nil && *m.tuned == serviceID {
		m.open.removedApps = map[string]bool{}
		m.open.added = map[string]addition{}
	}
	if len(payload) == 0 {
		return
	}
	var wire wireBald
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("BALD does not decode; no application in the bases", "serviceId", serviceID, "error", err)
		return
	}
	m.balds[serviceID] = wire.EntryPackage
}

// A command waits from the instant of the player to that of the event; one
// that does not parse is refused.
func (m *Manager) receiveEvent(payload []byte) {
	if m.tuned == nil {
		slog.Info("editing command ignored: no service tuned")
		return
	}
	var event wireEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		slog.Error("editing event does not decode", "error", err)
		return
	}
	text := event.Data
	if event.Base64Encoded {
		decoded, err := base64.StdEncoding.DecodeString(event.Data)
		if err != nil {
			slog.Error("editing event does not decode", "error", err)
			return
		}
		text = string(decoded)
	}
	command, err := Parse(text)
	if err != nil {
		slog.Error("editing command refused", "error", err)
		return
	}
	at := m.now()
	if event.CurrentTime != nil && event.EventTime > *event.CurrentTime {
		at = at.Add(time.Duration((event.EventTime - *event.CurrentTime) * float64(time.Second)))
	}
	m.enqueue(command, at)
}

// The commands are in the order of their instants; of one instant, in that
// of arrival.
func (m *Manager) enqueue(command Command, at time.Time) {
	m.waiting = append(m.waiting, waiting{command: command, at: at})
	slices.SortStableFunc(m.waiting, func(one waiting, other waiting) int {
		return one.at.Compare(other.at)
	})
}

// The globalServiceId of a serviceId, by any SLT.
func (m *Manager) serviceContext(serviceID int) (string, bool) {
	for _, services := range m.contexts {
		if contextID, found := services[serviceID]; found {
			return contextID, true
		}
	}
	return "", false
}

func (m *Manager) publish(ctx context.Context, topic string, message any) {
	payload, err := json.Marshal(message)
	if err != nil {
		slog.Error("message not encoded", "topic", topic, "error", err)
		return
	}
	if err := m.publisher.PublishEvent(ctx, topic, payload); err != nil {
		slog.Error("message not published", "topic", topic, "error", err)
	}
}
