// Package sensoryeffect is aop-sensory-effect-manager (ABNT NBR 25608, 7.8,
// 9.3 and A.4.8): the registry of sensory effect renderers, kept in
// sensory-effect-renderer:{rendererId}, and the control of each renderer
// for C.6.16.3 and for the <effect> elements of NCL applications (A.3.19),
// which the Ginga-NCL engine publishes. A remote renderer is an SE
// Presentation Engine registered through C.6.15 and reached through the
// relay of tv3ws; a local one is a driver that registers itself and takes
// the commands on its own topics.
package sensoryeffect

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Publisher publishes events.
type Publisher interface {
	PublishEvent(ctx context.Context, topic string, payload []byte) error
}

// Store keeps the registry and reads the registrations of C.6.15 and the
// running broadcaster application.
type Store interface {
	SensoryEffectRendererWrite(ctx context.Context, rendererID string, fields map[string]string) error
	SensoryEffectRendererRemove(ctx context.Context, rendererID string) error
	SensoryEffectRenderersClear(ctx context.Context) error
	RemoteDevice(ctx context.Context, apiVersion string, handle string) (storage.RemoteDevice, bool, error)
	RemoteDeviceHandles(ctx context.Context, apiVersion string) ([]string, error)
	CurrentAppRead(ctx context.Context) (storage.App, bool, error)
}

// Manager keeps the registry; every change runs in Run, one at a time.
type Manager struct {
	publisher Publisher
	store     Store
	timeout   time.Duration
	events    chan func(ctx context.Context)
	renderers map[string]*renderer
	// nodeId of the effect of each renderer and type, while it is not
	// stopped, and the command waiting for its notification.
	nodes   map[string]node
	pending map[string]command
	// Registrations of C.6.15 whose device blocked the session of the
	// manager (Table C.X4), by API version and handle.
	blocked map[string]bool
	// The <effect> elements of the running NCL application, by nodeId.
	effects map[string]*nclEffect
}

// Capability is a capability of Table C.81.
type Capability struct {
	EffectType      string `json:"effectType"`
	Location        string `json:"location,omitempty"`
	PreparationTime *int64 `json:"preparationTime,omitempty"`
	State           string `json:"state"`
}

// Renderer is the object of Table C.82.
type Renderer struct {
	ID             string       `json:"id"`
	SupportedTypes []string     `json:"supportedTypes"`
	Capabilities   []Capability `json:"capabilities"`
}

type renderer struct {
	Renderer
	path       string
	driverID   string
	handle     string
	apiVersion string
	connected  bool
}

type node struct {
	rendererID string
	effectType string
	// Whether the SE Presentation Engine already got the node (Table A.42).
	announced bool
}

// The command waiting, with how many notifications it still waits for.
type command struct {
	requestID string
	remaining int
	timer     *time.Timer
}

// A command of C.6.16.3, as tv3ws publishes it.
type wireCommand struct {
	RequestID  string            `json:"requestId"`
	EffectType string            `json:"effectType"`
	Action     string            `json:"action"`
	Properties []json.RawMessage `json:"properties"`
}

// The command to the local renderer, in the vocabulary of Table C.83.
type wireRendererCommand struct {
	NodeID     string            `json:"nodeId"`
	EffectType string            `json:"effectType"`
	Action     string            `json:"action"`
	Properties []json.RawMessage `json:"properties"`
}

// Table A.33.
type wireTransition struct {
	NodeID     string `json:"nodeId"`
	EventType  string `json:"eventType"`
	Transition string `json:"transition"`
}

type wireResult struct {
	RequestID string    `json:"requestId"`
	Renderer  *Renderer `json:"renderer,omitempty"`
	Error     string    `json:"error,omitempty"`
}

type wireChange struct {
	Event      string `json:"event"`
	RendererID string `json:"rendererId"`
}

// DefaultTimeout is how long a command waits for the notification of the
// renderer before C.6.16.3 answers error 200.
const DefaultTimeout = 5 * time.Second

// The class of C.6.15.2, the paths of A.4.8.2 and the states of Table C.81.
const (
	deviceClass    = "sensory-effect"
	pathRemote     = "remote"
	pathLocal      = "local"
	stateStopped   = "stopped"
	statePlaying   = "playing"
	statePrepared  = "prepared"
	statePreparing = "preparing"
	notActuated    = "not-actuated"
	eventsBuffer   = 256
)

// New gives a Manager with an empty registry; timeout is the wait of a
// command.
func New(publisher Publisher, store Store, timeout time.Duration) *Manager {
	return &Manager{
		publisher: publisher,
		store:     store,
		timeout:   timeout,
		events:    make(chan func(ctx context.Context), eventsBuffer),
		renderers: map[string]*renderer{},
		nodes:     map[string]node{},
		pending:   map[string]command{},
		blocked:   map[string]bool{},
		effects:   map[string]*nclEffect{},
	}
}

// Filters are the topics the manager subscribes to.
func Filters() []string {
	return []string{
		topics.RemoteEffectRegistry(),
		topics.RemoteDevicesCleared(),
		topics.RemoteEffectFromDeviceFilter(),
		topics.EffectCommandFilter(),
		topics.LocalEffectRegistrationFilter(),
		topics.LocalEffectEventsFilter(),
		topics.DocEffectsFilter(),
	}
}

// Receive queues a message of one of the Filters for Run.
func (m *Manager) Receive(topic string, payload []byte) {
	m.events <- func(ctx context.Context) {
		m.handle(ctx, topic, payload)
	}
}

// Run clears the registry left by a previous run, takes the registrations
// of C.6.15 already stored and then handles each event, until the context
// ends.
func (m *Manager) Run(ctx context.Context) {
	if err := m.store.SensoryEffectRenderersClear(ctx); err != nil {
		slog.Error("registry of sensory effect renderers not cleared", "error", err)
	}
	m.loadRemote(ctx)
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
	if topic == topics.RemoteEffectRegistry() || topic == topics.RemoteDevicesCleared() {
		m.receiveRegistry(ctx, payload)
		return
	}
	if handle, found := topics.RemoteEffectFromDevice(topic); found {
		m.receiveFromDevice(ctx, handle, payload)
		return
	}
	if rendererID, found := topics.EffectCommand(topic); found {
		m.receiveCommand(ctx, rendererID, payload)
		return
	}
	if driverID, found := topics.LocalEffectRegistrationDriver(topic); found {
		m.receiveLocalRegistration(ctx, driverID, payload)
		return
	}
	if driverID, found := topics.LocalEffectEventsDriver(topic); found {
		m.receiveLocalEvent(ctx, driverID, payload)
		return
	}
	if doc, found := topics.ParseDoc(topic); found && doc.IsEffects() {
		m.receiveEffect(ctx, payload)
	}
}

// C.6.16.3: sends the command to the renderer and waits for its
// notification; a renderer that does not exist, does not support the type,
// is not connected, is already running a command or runs an <effect>
// element of the type gives error 200 (Table C.83).
func (m *Manager) receiveCommand(ctx context.Context, rendererID string, payload []byte) {
	var wire wireCommand
	if err := json.Unmarshal(payload, &wire); err != nil || wire.RequestID == "" {
		slog.Error("command of C.6.16.3 does not decode", "rendererId", rendererID, "error", err)
		return
	}
	current, found := m.renderers[rendererID]
	if !found || !slices.Contains(current.SupportedTypes, wire.EffectType) || !current.connected ||
		m.takenByEffect(rendererID, wire.EffectType) {
		m.publishResult(ctx, rendererID, wireResult{RequestID: wire.RequestID, Error: notActuated})
		return
	}
	nodeID := m.nodeOf(rendererID, wire.EffectType)
	if _, busy := m.pending[nodeID]; busy {
		m.publishResult(ctx, rendererID, wireResult{RequestID: wire.RequestID, Error: notActuated})
		return
	}
	properties := wire.Properties
	if properties == nil {
		properties = []json.RawMessage{}
	}
	sent, err := m.sendCommand(ctx, current, nodeID, wire.Action, properties)
	if err != nil {
		slog.Error("command not sent to the renderer", "rendererId", rendererID, "error", err)
		m.publishResult(ctx, rendererID, wireResult{RequestID: wire.RequestID, Error: notActuated})
		return
	}
	requestID := wire.RequestID
	timer := time.AfterFunc(m.timeout, func() {
		m.events <- func(ctx context.Context) {
			m.expire(ctx, nodeID, requestID)
		}
	})
	m.pending[nodeID] = command{requestID: requestID, remaining: sent, timer: timer}
}

// The command of the node got no notification in time.
func (m *Manager) expire(ctx context.Context, nodeID string, requestID string) {
	waiting, found := m.pending[nodeID]
	if !found || waiting.requestID != requestID {
		return
	}
	delete(m.pending, nodeID)
	m.publishResult(ctx, m.nodes[nodeID].rendererID, wireResult{RequestID: requestID, Error: notActuated})
}

// Table A.33 of the renderer: on an <effect> element, the renderer follows
// it; on a command, the transition gives the state of the effect of the
// node, written and told, and the last one the command waits for answers
// it.
func (m *Manager) receiveTransition(ctx context.Context, sender *renderer, wire wireTransition) {
	if effect, found := m.effects[wire.NodeID]; found {
		m.receiveEffectTransition(ctx, sender, effect, wire)
		return
	}
	effect, found := m.nodes[wire.NodeID]
	if !found {
		slog.Error("transition of an unknown node", "nodeId", wire.NodeID)
		return
	}
	current, found := m.renderers[effect.rendererID]
	if !found {
		return
	}
	state, changes := stateAfter(wire.EventType, wire.Transition)
	if changes {
		current.setState(effect.effectType, state)
		if state == stateStopped {
			delete(m.nodes, wire.NodeID)
		}
		m.save(ctx, current, "updated")
	}
	waiting, found := m.pending[wire.NodeID]
	if !found {
		return
	}
	waiting.remaining = waiting.remaining - 1
	if waiting.remaining > 0 {
		m.pending[wire.NodeID] = waiting
		return
	}
	waiting.timer.Stop()
	delete(m.pending, wire.NodeID)
	answer := current.Renderer
	m.publishResult(ctx, current.ID, wireResult{RequestID: waiting.requestID, Renderer: &answer})
}

// The nodeId of the effect of the renderer and type, created on the first
// command and kept until the effect stops.
func (m *Manager) nodeOf(rendererID string, effectType string) string {
	for nodeID, effect := range m.nodes {
		if effect.rendererID == rendererID && effect.effectType == effectType {
			return nodeID
		}
	}
	nodeID := newID()
	m.nodes[nodeID] = node{rendererID: rendererID, effectType: effectType}
	return nodeID
}

// The command to the local renderer as it is; to the SE Presentation
// Engine, in the messages of A.4.8.2. Gives how many notifications answer
// it.
func (m *Manager) sendCommand(ctx context.Context, current *renderer, nodeID string, action string,
	properties []json.RawMessage) (int, error) {
	switch current.path {
	case pathLocal:
		effect := m.nodes[nodeID]
		sent := wireRendererCommand{NodeID: nodeID, EffectType: effect.effectType, Action: action, Properties: properties}
		if err := m.sendToRenderer(ctx, current, sent); err != nil {
			return 0, err
		}
		return 1, nil
	case pathRemote:
		return m.sendToEngine(ctx, current, nodeID, action, properties)
	default:
		return 0, fmt.Errorf("renderer of unknown path %q", current.path)
	}
}

func (m *Manager) sendToRenderer(ctx context.Context, current *renderer, message any) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}
	if current.path == pathLocal {
		return m.publisher.PublishEvent(ctx, topics.LocalEffectCommand(current.driverID), payload)
	}
	return m.publisher.PublishEvent(ctx, topics.RemoteEffectToDevice(current.handle), payload)
}

// Adds or rewrites the renderer in the storage and tells the change; a
// failed write is logged, and the next change rewrites the whole record.
// The renderer not connected leaves the <effect> elements, and each one
// takes the renderers that can render it.
func (m *Manager) save(ctx context.Context, current *renderer, event string) {
	m.renderers[current.ID] = current
	if !current.connected {
		m.leaveEffects(current.ID)
	}
	m.enterEffects(ctx)
	if err := m.store.SensoryEffectRendererWrite(ctx, current.ID, current.fields()); err != nil {
		slog.Error("renderer not written", "rendererId", current.ID, "error", err)
		return
	}
	m.publishChange(ctx, event, current.ID)
}

// Takes the renderer out of the registry: its commands waiting get error
// 200, its nodes are dropped, and it leaves the <effect> elements.
func (m *Manager) remove(ctx context.Context, current *renderer) {
	delete(m.renderers, current.ID)
	m.leaveEffects(current.ID)
	m.failPending(ctx, current)
	for nodeID, effect := range m.nodes {
		if effect.rendererID == current.ID {
			delete(m.nodes, nodeID)
		}
	}
	if err := m.store.SensoryEffectRendererRemove(ctx, current.ID); err != nil {
		slog.Error("renderer not removed", "rendererId", current.ID, "error", err)
		return
	}
	m.publishChange(ctx, "removed", current.ID)
}

// The commands of the renderer waiting for a notification get error 200.
func (m *Manager) failPending(ctx context.Context, current *renderer) {
	for nodeID, effect := range m.nodes {
		if effect.rendererID != current.ID {
			continue
		}
		if waiting, found := m.pending[nodeID]; found {
			waiting.timer.Stop()
			delete(m.pending, nodeID)
			m.publishResult(ctx, current.ID, wireResult{RequestID: waiting.requestID, Error: notActuated})
		}
	}
}

func (m *Manager) publishChange(ctx context.Context, event string, rendererID string) {
	m.publish(ctx, topics.EffectRenderers(), wireChange{Event: event, RendererID: rendererID})
}

func (m *Manager) publishResult(ctx context.Context, rendererID string, result wireResult) {
	m.publish(ctx, topics.EffectResult(rendererID), result)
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

// The fields of sensory-effect-renderer:{rendererId}: the driverId of a
// local renderer, or the handle and the API version of a remote one.
func (r *renderer) fields() map[string]string {
	types, _ := json.Marshal(r.SupportedTypes)
	capabilities, _ := json.Marshal(r.Capabilities)
	fields := map[string]string{
		"path":           r.path,
		"supportedTypes": string(types),
		"capabilities":   string(capabilities),
	}
	if r.path == pathLocal {
		fields["driverId"] = r.driverID
		return fields
	}
	fields["handle"] = r.handle
	fields["apiVersion"] = r.apiVersion
	return fields
}

// Keeps the capabilities of the types that stay; a new type is stopped.
func (r *renderer) setTypes(supportedTypes []string) {
	known := map[string]Capability{}
	for _, capability := range r.Capabilities {
		known[capability.EffectType] = capability
	}
	r.SupportedTypes = supportedTypes
	r.Capabilities = []Capability{}
	for _, effectType := range supportedTypes {
		capability, found := known[effectType]
		if !found {
			capability = Capability{EffectType: effectType, State: stateStopped}
		}
		r.Capabilities = append(r.Capabilities, capability)
	}
}

func (r *renderer) capability(effectType string) *Capability {
	for i := range r.Capabilities {
		if r.Capabilities[i].EffectType == effectType {
			return &r.Capabilities[i]
		}
	}
	return nil
}

func (r *renderer) setState(effectType string, state string) {
	if capability := r.capability(effectType); capability != nil {
		capability.State = state
	}
}

// The state of Table C.81 after the transition of Table A.33; false when
// the transition does not change it, as the ones of attribution.
func stateAfter(eventType string, transition string) (string, bool) {
	switch eventType {
	case eventPreparation:
		switch transition {
		case "starts":
			return statePreparing, true
		case "stops":
			return statePrepared, true
		case "aborts":
			return stateStopped, true
		default:
		}
	case eventPresentation:
		switch transition {
		case "starts", "resumes":
			return statePlaying, true
		case "stops", "aborts":
			return stateStopped, true
		case "pauses":
			return statePrepared, true
		default:
		}
	default:
	}
	return "", false
}

// A random UUID, version 4 of IETF RFC 9562.
func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
