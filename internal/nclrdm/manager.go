// Package nclrdm is ginga-ncl-remote-device-manager, the Remote Device
// Manager of Ginga-NCL (ABNT NBR 25608, A.3.20): it keeps the available
// devices of each class, in availability order, and gives the Ginga-NCL
// engine the list of each class while an NCL application runs; it takes the
// actions of the engine on the copies of nodes for one device and sends
// them to the device (Tables A.31 and A.32), and reports to the engine the
// transitions the device notifies (Table A.33), as Table A.34 describes;
// it asks each device the capabilities of the <class_id> group of
// Table A.19 (Tables C.78 and C.79). The devices are reached through the
// relay of tv3ws, in API versions 2.0 and 100.0; the sensory-effect class
// is left to aop-sensory-effect-manager.
package nclrdm

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Publisher publishes retained (Publish) or not (PublishEvent).
type Publisher interface {
	Publish(ctx context.Context, topic string, payload []byte) error
	PublishEvent(ctx context.Context, topic string, payload []byte) error
}

// Store reads the registrations of C.6.15 that tv3ws projects and the
// running application.
type Store interface {
	RemoteDevice(ctx context.Context, apiVersion string, handle string) (storage.RemoteDevice, bool, error)
	RemoteDeviceHandles(ctx context.Context, apiVersion string) ([]string, error)
	CurrentAppRead(ctx context.Context) (storage.App, bool, error)
}

// Manager keeps the devices and the running document; every change runs
// in Run, one at a time.
type Manager struct {
	publisher Publisher
	store     Store
	events    chan func(ctx context.Context)
	// The available devices, by handle.
	devices map[string]*device
	// The place of the next device that becomes available.
	nextOrder int
	// The running NCL application; nil when there is none.
	app *application
}

// An available device: id is the deviceId of C.6.15.5 in 100.0 and the
// handle in 2.0.
type device struct {
	apiVersion        string
	handle            string
	id                string
	class             string
	supportedTypes    []string
	screenSize        string
	screenGraphicSize string
	order             int
}

// The running NCL application.
type application struct {
	service string
	app     string
	// The copies of nodes for one device, by node id.
	copies map[string]*remoteCopy
	// The last list published for each class.
	published map[string]string
	// The devices whose communication session with the application ended
	// or was refused (C.6.15.5), by handle.
	excluded map[string]bool
	// The devices asked their capabilities in the session of the
	// application, by handle.
	requested map[string]bool
	// The values of the properties of the nodes, by topic levels below
	// {doc}.
	values map[string]json.RawMessage
}

// A change of the state of a broadcaster application.
type wireApplicationState struct {
	ServiceContextID string `json:"serviceContextId"`
	AppID            string `json:"appId"`
	State            string `json:"state"`
}

// A copy of a node for one device (A.3.20.4): path is its place below
// {doc}.
type remoteCopy struct {
	path     string
	nodeID   string
	deviceID string
	mime     string
	src      string
	// The node metadata (Table A.31) was sent.
	prepared bool
	// The device is in stand-by: the actions are stored (Table A.34).
	paused bool
	stored []wireNodeAction
}

const (
	apiVersionV2       = "2.0"
	apiVersionV100     = "100.0"
	sensoryEffectClass = "sensory-effect"
	stateConnected     = "connected"
	bodyType           = "body"
	nclAppType         = "TV30-Ginga-NCL"
	stateStarted       = "started"
	stateEnded         = "ended"
	eventsBuffer       = 256
)

// New gives a Manager with no device and no application.
func New(publisher Publisher, store Store) *Manager {
	return &Manager{
		publisher: publisher,
		store:     store,
		events:    make(chan func(ctx context.Context), eventsBuffer),
		devices:   map[string]*device{},
	}
}

// Filters are the topics the manager subscribes to.
func Filters() []string {
	filters := []string{
		topics.ApplicationState(),
		topics.RemoteDevicesCleared(),
		topics.RemoteDeviceEventsFilter(),
		topics.RemoteDeviceRegistryFilter(),
		topics.RemoteDeviceFromDeviceFilter(),
		topics.DocNodesFilter(),
	}
	filters = append(filters, topics.DocActionFilters()...)
	return append(filters, topics.DocValueFilters()...)
}

// Receive queues a message of one of the Filters for Run.
func (m *Manager) Receive(topic string, payload []byte) {
	m.events <- func(ctx context.Context) {
		m.handle(ctx, topic, payload)
	}
}

// Run takes the devices already available and then handles each event,
// until the context ends.
func (m *Manager) Run(ctx context.Context) {
	m.loadDevices(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-m.events:
			event(ctx)
		}
	}
}

func (m *Manager) handle(ctx context.Context, topic string, payload []byte) {
	if topic == topics.ApplicationState() {
		m.receiveApplicationState(ctx, payload)
		return
	}
	if topic == topics.RemoteDevicesCleared() {
		m.receiveCleared(ctx, payload)
		return
	}
	if class, found := topics.RemoteDeviceEventsClass(topic); found {
		if class != sensoryEffectClass {
			m.receiveAvailability(ctx, payload)
		}
		return
	}
	if class, found := topics.RemoteDeviceRegistryClass(topic); found {
		if class != sensoryEffectClass {
			m.receiveRegistry(ctx, payload)
		}
		return
	}
	if class, handle, found := topics.RemoteDeviceFromDevice(topic); found {
		if class != sensoryEffectClass {
			m.receiveFromDevice(ctx, handle, payload)
		}
		return
	}
	doc, found := topics.ParseDoc(topic)
	if !found {
		return
	}
	switch {
	case doc.IsDocNodes():
		m.receiveNodes(ctx, doc, payload)
	case doc.IsAction():
		m.receiveAction(ctx, doc, payload)
	case doc.IsValue():
		m.receiveValue(ctx, doc, payload)
	}
}

// Takes the registrations already stored, but the ones of the
// sensory-effect class: in 100.0, the connected ones; in 2.0, every one, as
// the version does not keep the connection. Their availability order is the
// order read.
func (m *Manager) loadDevices(ctx context.Context) {
	for _, apiVersion := range []string{apiVersionV2, apiVersionV100} {
		handles, err := m.store.RemoteDeviceHandles(ctx, apiVersion)
		if err != nil {
			slog.Error("remote device registrations not read", "apiVersion", apiVersion, "error", err)
			continue
		}
		for _, handle := range handles {
			registration, found, err := m.store.RemoteDevice(ctx, apiVersion, handle)
			if err != nil || !found {
				continue
			}
			if registration.DeviceClass == sensoryEffectClass {
				continue
			}
			if apiVersion == apiVersionV100 && registration.State != stateConnected {
				continue
			}
			m.addDevice(ctx, apiVersion, registration, registration.DeviceID)
		}
	}
}

// The start of an NCL application gives the engine the lists before its
// document starts (A.3.20.4); its end clears them.
func (m *Manager) receiveApplicationState(ctx context.Context, payload []byte) {
	var change wireApplicationState
	if err := json.Unmarshal(payload, &change); err != nil {
		slog.Error("application state does not decode", "error", err)
		return
	}
	doc := topics.DocTopic{Service: change.ServiceContextID, App: change.AppID}
	switch change.State {
	case stateStarted:
		current, found, err := m.store.CurrentAppRead(ctx)
		if err != nil || !found || current.AppType != nclAppType || current.AppID != change.AppID {
			return
		}
		m.startApplication(ctx, doc)
	case stateEnded:
		if m.isRunning(doc) {
			m.endApplication(ctx)
		}
	}
}

// C.6.15.6: a device joins or leaves the available devices of its class.
func (m *Manager) receiveAvailability(ctx context.Context, payload []byte) {
	var event wireAvailability
	if err := json.Unmarshal(payload, &event); err != nil {
		slog.Error("remote-device event does not decode", "error", err)
		return
	}
	switch event.EventType {
	case eventAvailable:
		registration, found, err := m.store.RemoteDevice(ctx, event.APIVersion, event.Handle)
		if err != nil || !found {
			slog.Error("registration of an available device not read", "handle", event.Handle, "error", err)
			return
		}
		registration.DeviceClass = event.ClassID
		m.addDevice(ctx, event.APIVersion, registration, event.DeviceID)
	case eventUnavailable:
		current := m.devices[event.Handle]
		if current == nil {
			return
		}
		delete(m.devices, event.Handle)
		m.publishList(ctx, current.class)
	default:
		slog.Error("remote-device event of unknown type", "eventType", event.EventType)
	}
}

// A registration that stays in its class may change its supported types
// (C.6.15.2).
func (m *Manager) receiveRegistry(ctx context.Context, payload []byte) {
	var change wireRegistry
	if err := json.Unmarshal(payload, &change); err != nil {
		slog.Error("registry change does not decode", "error", err)
		return
	}
	current := m.devices[change.Handle]
	if change.Event != eventUpdated || current == nil {
		return
	}
	registration, found, err := m.store.RemoteDevice(ctx, current.apiVersion, current.handle)
	if err != nil || !found {
		return
	}
	current.supportedTypes = registration.SupportedTypes
	m.publishList(ctx, current.class)
}

// tv3ws started with no registration of the API version.
func (m *Manager) receiveCleared(ctx context.Context, payload []byte) {
	var change wireRegistry
	if err := json.Unmarshal(payload, &change); err != nil || change.Event != eventCleared {
		slog.Error("cleared notice does not decode", "error", err)
		return
	}
	classes := map[string]bool{}
	for handle, current := range m.devices {
		if current.apiVersion == change.APIVersion {
			classes[current.class] = true
			delete(m.devices, handle)
		}
	}
	for class := range classes {
		m.publishList(ctx, class)
	}
}

// A message of the device: a transition (Table A.33), its capabilities
// (Table C.79) or, in 100.0, the end or the refusal of the session of the
// application (C.6.15.5), after which the device leaves the lists of the
// application.
func (m *Manager) receiveFromDevice(ctx context.Context, handle string, payload []byte) {
	current := m.devices[handle]
	if current == nil {
		return
	}
	var message wireFromDevice
	if err := json.Unmarshal(payload, &message); err != nil {
		slog.Error("message of the device does not decode", "handle", handle, "error", err)
		return
	}
	switch {
	case message.Event == sessionEnded || message.Event == sessionRefused:
		if m.app != nil {
			m.app.excluded[handle] = true
			m.publishList(ctx, current.class)
		}
	case message.Event != "":
		slog.Debug("session notice of the device", "handle", handle, "event", message.Event)
	case message.Capabilities != nil:
		m.takeCapabilities(ctx, current, message.Capabilities)
	case message.Transition != "":
		m.report(ctx, current, message)
	default:
		slog.Error("message of the device of unknown form; discarded", "handle", handle)
	}
}

// The inventory of the document: the copies of nodes for one device; an
// inventory of an application not started here starts it, and the empty
// inventory ends it.
func (m *Manager) receiveNodes(ctx context.Context, doc topics.DocTopic, payload []byte) {
	if len(payload) == 0 {
		if m.isRunning(doc) {
			m.endApplication(ctx)
		}
		return
	}
	var nodes []wireNode
	if err := json.Unmarshal(payload, &nodes); err != nil {
		slog.Error("node inventory does not decode", "error", err)
		return
	}
	if !m.isRunning(doc) {
		m.startApplication(ctx, doc)
	}
	m.app.takeNodes(nodes)
}

// An action of the engine on a copy: the preparation start sends the node
// metadata (Table A.31), the others the action (Table A.32), stored while
// the device is in stand-by (Table A.34).
func (m *Manager) receiveAction(ctx context.Context, doc topics.DocTopic, payload []byte) {
	if !m.isRunning(doc) {
		return
	}
	copied, rest := m.app.copyAt(doc.Levels)
	if copied == nil {
		return
	}
	label, event, found := actionOf(rest)
	if !found || event == attributionEvent {
		return
	}
	var action wireAction
	if err := json.Unmarshal(payload, &action); err != nil {
		slog.Error("action does not decode", "error", err)
		return
	}
	if event == preparationEvent && action.Action == actionStart && label == "" {
		copied.prepared = true
		m.sendToDevice(ctx, copied.deviceID, m.app.metadata(copied))
		return
	}
	m.act(ctx, copied, wireNodeAction{
		NodeID: copied.nodeID, Label: label, AppID: m.app.app, EventType: event, Action: action.Action,
	})
}

// The value of a property: kept for the node metadata and, on a copy
// already prepared, sent as an attribution (Table A.32).
func (m *Manager) receiveValue(ctx context.Context, doc topics.DocTopic, payload []byte) {
	if !m.isRunning(doc) {
		return
	}
	levels := strings.Join(doc.Levels, "/")
	if len(payload) == 0 {
		delete(m.app.values, levels)
		return
	}
	m.app.values[levels] = payload
	copied, rest := m.app.copyAt(doc.Levels)
	if copied == nil || !copied.prepared || len(rest) != 3 || rest[0] == srcProperty {
		return
	}
	m.act(ctx, copied, wireNodeAction{
		NodeID: copied.nodeID, Label: rest[0], AppID: m.app.app, EventType: attributionEvent,
		Action: actionStart, Value: payload,
	})
}

// Adds the device in the last place of the availability order; in 2.0 it
// is asked its capabilities, in 100.0 when an NCL application runs.
func (m *Manager) addDevice(ctx context.Context, apiVersion string, registration storage.RemoteDevice, id string) {
	if id == "" {
		id = registration.Handle
	}
	m.nextOrder++
	current := &device{
		apiVersion:     apiVersion,
		handle:         registration.Handle,
		id:             id,
		class:          registration.DeviceClass,
		supportedTypes: registration.SupportedTypes,
		order:          m.nextOrder,
	}
	m.devices[current.handle] = current
	if apiVersion == apiVersionV2 {
		m.requestCapabilities(ctx, current)
	}
	m.requestInSession(ctx, current)
	m.publishList(ctx, current.class)
}

// The application starts with the lists of every class with an available
// device; in 100.0, its session with each device asks the capabilities.
func (m *Manager) startApplication(ctx context.Context, doc topics.DocTopic) {
	m.endApplication(ctx)
	m.app = newApplication(doc)
	classes := map[string]bool{}
	for _, current := range m.devices {
		m.requestInSession(ctx, current)
		classes[current.class] = true
	}
	for class := range classes {
		m.publishList(ctx, class)
	}
}

// In 100.0, asks the capabilities of the device in the session of the
// running application, once in the session (C.6.15.5).
func (m *Manager) requestInSession(ctx context.Context, current *device) {
	if m.app == nil || current.apiVersion != apiVersionV100 {
		return
	}
	if m.app.requested[current.handle] || m.app.excluded[current.handle] {
		return
	}
	m.app.requested[current.handle] = true
	m.requestCapabilities(ctx, current)
}

// Table C.78.
func (m *Manager) requestCapabilities(ctx context.Context, current *device) {
	m.send(ctx, current, capabilityRequest())
}

// Table C.79: keeps the sizes of the <class_id> group of Table A.19.
func (m *Manager) takeCapabilities(ctx context.Context, current *device, capabilities []wireCapability) {
	for _, capability := range capabilities {
		if capability.Name != capabilityScreenSize && capability.Name != capabilityScreenGraphicSize {
			continue
		}
		size, err := screenSizeOf(capability.Value)
		if err != nil {
			slog.Error("capability of the device discarded", "handle", current.handle, "name", capability.Name, "error", err)
			continue
		}
		if capability.Name == capabilityScreenSize {
			current.screenSize = size
		} else {
			current.screenGraphicSize = size
		}
	}
	m.publishList(ctx, current.class)
}

// Table A.33: the transition goes to the engine as the report of the
// device on its copy; the stand-by of the device stores the actions on the
// copy, its end sends them (Table A.34).
func (m *Manager) report(ctx context.Context, current *device, message wireFromDevice) {
	if m.app == nil {
		return
	}
	copied := m.app.copies[message.NodeID]
	if copied == nil || copied.deviceID != current.id || !reportedEvents[message.EventType] {
		slog.Warn("transition of the device discarded", "handle", current.handle, "nodeId", message.NodeID,
			"eventType", message.EventType)
		return
	}
	topic := topics.DocReport(m.app.service, m.app.app, copied.path, message.Label, message.EventType+eventSuffix)
	m.publishEvent(ctx, topic, wireReport{Transition: message.Transition, Device: current.id})
	if message.EventType != presentationEvent || message.Label != "" {
		return
	}
	switch message.Transition {
	case transitionPauses:
		copied.paused = true
	case transitionResumes:
		copied.paused = false
		stored := copied.stored
		copied.stored = nil
		for _, action := range stored {
			m.sendToDevice(ctx, copied.deviceID, action)
		}
	}
}

// Sends the action, or stores it while the device is in stand-by.
func (m *Manager) act(ctx context.Context, copied *remoteCopy, action wireNodeAction) {
	if copied.paused {
		copied.stored = append(copied.stored, action)
		return
	}
	m.sendToDevice(ctx, copied.deviceID, action)
}

// Sends to the available device of the id; a device no longer available
// leaves the message out (Table A.34).
func (m *Manager) sendToDevice(ctx context.Context, deviceID string, message any) {
	for _, current := range m.devices {
		if current.id == deviceID {
			m.send(ctx, current, message)
			return
		}
	}
}

func (m *Manager) send(ctx context.Context, current *device, message any) {
	m.publishEvent(ctx, topics.RemoteDeviceToDevice(current.class, current.handle), message)
}

// Publishes the list of the class for the running application, when it
// changed: its available devices, in availability order, but the ones
// whose session with the application ended.
func (m *Manager) publishList(ctx context.Context, class string) {
	if m.app == nil {
		return
	}
	var available []*device
	for _, current := range m.devices {
		if current.class == class && !m.app.excluded[current.handle] {
			available = append(available, current)
		}
	}
	slices.SortFunc(available, func(a, b *device) int { return a.order - b.order })
	list := make([]wireListedDevice, 0, len(available))
	for _, current := range available {
		// A device with no type presents none, which an absent list
		// would not say.
		supportedTypes := current.supportedTypes
		if supportedTypes == nil {
			supportedTypes = []string{}
		}
		list = append(list, wireListedDevice{
			ID: current.id, SupportedTypes: supportedTypes,
			ScreenSize: current.screenSize, ScreenGraphicSize: current.screenGraphicSize,
		})
	}
	payload, err := json.Marshal(list)
	if err != nil {
		slog.Error("device list does not encode", "error", err)
		return
	}
	if m.app.published[class] == string(payload) {
		return
	}
	m.app.published[class] = string(payload)
	topic := topics.DocDevices(m.app.service, m.app.app, class)
	if err := m.publisher.Publish(ctx, topic, payload); err != nil {
		slog.Error("device list not published", "topic", topic, "error", err)
	}
}

// Clears the lists published for the application.
func (m *Manager) endApplication(ctx context.Context) {
	if m.app == nil {
		return
	}
	for class := range m.app.published {
		topic := topics.DocDevices(m.app.service, m.app.app, class)
		if err := m.publisher.Publish(ctx, topic, []byte{}); err != nil {
			slog.Error("device list not cleared", "topic", topic, "error", err)
		}
	}
	m.app = nil
}

func (m *Manager) isRunning(doc topics.DocTopic) bool {
	return m.app != nil && m.app.service == doc.Service && m.app.app == doc.App
}

// Publishes the message, not retained.
func (m *Manager) publishEvent(ctx context.Context, topic string, message any) {
	payload, err := json.Marshal(message)
	if err != nil {
		slog.Error("message does not encode", "topic", topic, "error", err)
		return
	}
	if err := m.publisher.PublishEvent(ctx, topic, payload); err != nil {
		slog.Error("message not published", "topic", topic, "error", err)
	}
}

func newApplication(doc topics.DocTopic) *application {
	return &application{
		service:   doc.Service,
		app:       doc.App,
		copies:    map[string]*remoteCopy{},
		published: map[string]string{},
		excluded:  map[string]bool{},
		requested: map[string]bool{},
		values:    map[string]json.RawMessage{},
	}
}

// Takes the copies of the inventory; a copy already known keeps its state.
func (a *application) takeNodes(nodes []wireNode) {
	body := ""
	for _, node := range nodes {
		if node.Type == bodyType {
			body = node.ID
		}
	}
	copies := map[string]*remoteCopy{}
	for _, node := range nodes {
		if node.DeviceID == "" {
			continue
		}
		if known := a.copies[node.ID]; known != nil && known.deviceID == node.DeviceID {
			copies[node.ID] = known
			continue
		}
		copies[node.ID] = &remoteCopy{
			path: body + "/" + node.ID, nodeID: node.ID, deviceID: node.DeviceID, mime: node.MIME, src: node.Src,
		}
	}
	a.copies = copies
}

// The copy the levels below {doc} are of, and the levels below it; nil
// when they are of no copy.
func (a *application) copyAt(levels []string) (*remoteCopy, []string) {
	joined := strings.Join(levels, "/")
	for _, copied := range a.copies {
		if rest, found := strings.CutPrefix(joined, copied.path+"/"); found {
			return copied, strings.Split(rest, "/")
		}
	}
	return nil, nil
}

// Table A.31: the properties are the values the engine published for the
// copy, but src, which goes in nodeSrc.
func (a *application) metadata(copied *remoteCopy) wireNodeMetadata {
	metadata := wireNodeMetadata{NodeID: copied.nodeID, NodeSrc: copied.src, AppID: a.app, Type: copied.mime}
	names := []string{}
	values := map[string]json.RawMessage{}
	for levels, value := range a.values {
		rest, found := strings.CutPrefix(levels, copied.path+"/")
		if !found {
			continue
		}
		parts := strings.Split(rest, "/")
		if len(parts) != 3 || parts[0] == srcProperty {
			continue
		}
		names = append(names, parts[0])
		values[parts[0]] = value
	}
	slices.Sort(names)
	for _, name := range names {
		metadata.Properties = append(metadata.Properties, wireProperty{Name: name, Value: values[name]})
	}
	return metadata
}

// The interface and the event of the levels of an action below its node:
// [label/]{event}Event/actionNotification; a selection, which names a
// key, is not an action the device takes.
func actionOf(rest []string) (string, string, bool) {
	label := ""
	if len(rest) == 3 {
		label, rest = rest[0], rest[1:]
	}
	if len(rest) != 2 {
		return "", "", false
	}
	event, found := strings.CutSuffix(rest[0], eventSuffix)
	if !found || (event != presentationEvent && event != preparationEvent && event != attributionEvent) {
		return "", "", false
	}
	return label, event, true
}
