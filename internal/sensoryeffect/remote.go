package sensoryeffect

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// A change of a registration of the sensory-effect class, from tv3ws.
type wireRegistry struct {
	Event      string `json:"event"`
	Handle     string `json:"handle"`
	APIVersion string `json:"apiVersion"`
	Connected  bool   `json:"connected"`
}

// A message of C.6.15.5 on the communication session of the manager, in
// API version 100.0.
type wireSession struct {
	Event  string `json:"event"`
	Reason string `json:"reason"`
}

// Table A.43.
type wireCapabilityRequest struct {
	Type         string               `json:"type"`
	Capabilities []wireCapabilityName `json:"capabilities"`
}

type wireCapabilityName struct {
	Name string `json:"name"`
}

// Table A.44.
type wireCapabilityReport struct {
	Type         string           `json:"type"`
	Capabilities []wireNamedValue `json:"capabilities"`
}

// A capability as Table A.44 informs it.
type wireNamedValue struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

// Table A.42. appId is left out when no broadcaster application is
// running.
type wireEffectNode struct {
	NodeID     string            `json:"nodeId"`
	Type       string            `json:"type"`
	AppID      string            `json:"appId,omitempty"`
	Properties []json.RawMessage `json:"properties"`
}

// Table A.32: label and value only on an attribution, which names the
// property in label.
type wireNodeAction struct {
	NodeID    string          `json:"nodeId"`
	Label     string          `json:"label,omitempty"`
	AppID     string          `json:"appId,omitempty"`
	EventType string          `json:"eventType"`
	Action    string          `json:"action"`
	Value     json.RawMessage `json:"value,omitempty"`
}

// The capabilities of Table A.45, asked for each type, and the state,
// taken when the device sends it.
const (
	capabilityLocation        = "location"
	capabilityPreparationTime = "preparationTime"
	capabilityState           = "state"
	millisPerSecond           = 1000
	stateConnected            = "connected"
	apiVersionV2              = "2.0"
)

// The actions of Table C.83 and the events of Table A.32.
const (
	actionPrepare     = "prepare"
	actionStart       = "start"
	actionPause       = "pause"
	actionResume      = "resume"
	actionStop        = "stop"
	actionSet         = "set"
	eventPresentation = "presentation"
	eventPreparation  = "preparation"
	eventAttribution  = "attribution"
)

// The API versions that serve C.6.15.
var apiVersions = []string{"2.0", "100.0"}

// The type of Table C.81 of each type a device registers with: the names
// of Table A.41, and the ones of Table C.81 itself.
var effectTypes = map[string]string{
	"LightType":       "LightType",
	"TemperatureType": "TemperatureType",
	"WindType":        "WindType",
	"VibrationType":   "VibrationType",
	"SprayingType":    "SprayingEffect",
	"ScentType":       "ScentType",
	"FogType":         "FogEffect",
	"SprayingEffect":  "SprayingEffect",
	"FogEffect":       "FogEffect",
}

// The type of A.3.19, used in Tables A.42 and A.43, of each type of Table
// C.81.
var nodeTypes = map[string]string{
	"LightType":       "LightType",
	"TemperatureType": "TemperatureType",
	"WindType":        "WindType",
	"VibrationType":   "VibrationType",
	"SprayingEffect":  "SprayingType",
	"ScentType":       "ScentType",
	"FogEffect":       "FogType",
}

// The states of Table C.81.
var states = []string{statePreparing, statePrepared, statePlaying, stateStopped, "idle"}

// The registrations of C.6.15 already stored when the manager starts. A
// registration of 2.0 is taken as connected: the one whose device
// disconnects is removed.
func (m *Manager) loadRemote(ctx context.Context) {
	for _, apiVersion := range apiVersions {
		handles, err := m.store.RemoteDeviceHandles(ctx, apiVersion)
		if err != nil {
			slog.Error("registrations of C.6.15 not read", "apiVersion", apiVersion, "error", err)
			continue
		}
		for _, handle := range handles {
			m.syncRemote(ctx, apiVersion, handle, nil)
		}
	}
}

func (m *Manager) receiveRegistry(ctx context.Context, payload []byte) {
	var wire wireRegistry
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("registry change does not decode", "error", err)
		return
	}
	switch wire.Event {
	case "registered", "updated":
		connected := wire.Connected
		m.syncRemote(ctx, wire.APIVersion, wire.Handle, &connected)
	case "cancelled":
		delete(m.blocked, remoteKey(wire.APIVersion, wire.Handle))
		if current := m.remote(wire.APIVersion, wire.Handle); current != nil {
			m.remove(ctx, current)
		}
	case "cleared":
		for key := range m.blocked {
			if strings.HasPrefix(key, remoteKey(wire.APIVersion, "")) {
				delete(m.blocked, key)
			}
		}
		for _, current := range m.renderers {
			if current.apiVersion == wire.APIVersion {
				m.remove(ctx, current)
			}
		}
	default:
		slog.Error("registry change of unknown event", "event", wire.Event)
	}
}

// Reads the registration and adds, rewrites or removes its renderer; a
// registration whose device blocked the manager has none. connected nil
// is the boot, which takes it from the registration. A renderer that
// connects is asked its capabilities (Table A.43).
func (m *Manager) syncRemote(ctx context.Context, apiVersion string, handle string, connected *bool) {
	if m.blocked[remoteKey(apiVersion, handle)] {
		return
	}
	device, found, err := m.store.RemoteDevice(ctx, apiVersion, handle)
	if err != nil {
		slog.Error("registration of C.6.15 not read", "handle", handle, "error", err)
		return
	}
	current := m.remote(apiVersion, handle)
	if !found || device.DeviceClass != deviceClass {
		if current != nil {
			m.remove(ctx, current)
		}
		return
	}
	isConnected := device.State == stateConnected || apiVersion == apiVersionV2
	if connected != nil {
		isConnected = *connected
	}
	event := "updated"
	wasConnected := false
	if current == nil {
		current = &renderer{Renderer: Renderer{ID: newID()}, path: pathRemote, handle: handle, apiVersion: apiVersion}
		event = "added"
	} else {
		wasConnected = current.connected
	}
	supportedTypes := effectTypesOf(device.SupportedTypes, handle)
	current.setTypes(supportedTypes)
	current.connected = isConnected
	m.save(ctx, current, event)
	if isConnected && !wasConnected {
		m.requestCapabilities(ctx, current)
	}
}

// Table A.43, one request per type.
func (m *Manager) requestCapabilities(ctx context.Context, current *renderer) {
	for _, effectType := range current.SupportedTypes {
		request := wireCapabilityRequest{
			Type:         nodeTypes[effectType],
			Capabilities: []wireCapabilityName{{Name: capabilityLocation}, {Name: capabilityPreparationTime}},
		}
		if err := m.sendToRenderer(ctx, current, request); err != nil {
			slog.Error("capability request not sent", "rendererId", current.ID, "error", err)
		}
	}
}

// A message of the device: a notification of Table A.33, a report of
// Table A.44 or a message of C.6.15.5 on the session of the manager. Any
// other is logged and discarded.
func (m *Manager) receiveFromDevice(ctx context.Context, handle string, payload []byte) {
	current := m.remoteByHandle(handle)
	if current == nil {
		slog.Error("message of a device without renderer", "handle", handle)
		return
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(payload, &members); err != nil {
		slog.Error("message of the device does not decode", "handle", handle, "error", err)
		return
	}
	if _, found := members["event"]; found {
		m.receiveSession(ctx, current, payload)
		return
	}
	if _, found := members["transition"]; found {
		var wire wireTransition
		if err := json.Unmarshal(payload, &wire); err != nil {
			slog.Error("transition does not decode", "handle", handle, "error", err)
			return
		}
		m.receiveTransition(ctx, current, wire)
		return
	}
	if _, found := members["capabilities"]; found {
		m.receiveCapabilities(ctx, current, payload)
		return
	}
	slog.Error("message of the device is neither of Table A.33 nor of Table A.44", "handle", handle)
}

// C.6.15.5: the device blocked the manager (blockedByDevice,
// refusedByDevice), and the renderer leaves the registry while the
// registration exists; the session refused, suspended or ended otherwise
// gives error 200 to the commands waiting; the resumed session changes
// nothing.
func (m *Manager) receiveSession(ctx context.Context, current *renderer, payload []byte) {
	var wire wireSession
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("session message does not decode", "handle", current.handle, "error", err)
		return
	}
	switch wire.Event {
	case "sessionEnded", "sessionRefused":
		if wire.Reason == "blockedByDevice" || wire.Reason == "refusedByDevice" {
			m.blocked[remoteKey(current.apiVersion, current.handle)] = true
			m.remove(ctx, current)
			return
		}
		m.failPending(ctx, current)
	case "sessionSuspended":
		m.failPending(ctx, current)
	case "sessionResumed":
	default:
		slog.Error("session message of unknown event", "handle", current.handle, "event", wire.Event)
	}
}

// Table A.44: location and preparationTime, in seconds (Table A.45), and the
// state, of Table C.81.
func (m *Manager) receiveCapabilities(ctx context.Context, current *renderer, payload []byte) {
	var wire wireCapabilityReport
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("capability report does not decode", "rendererId", current.ID, "error", err)
		return
	}
	capability := current.capability(effectTypes[wire.Type])
	if capability == nil {
		slog.Error("capability of a type the renderer does not support", "rendererId", current.ID, "type", wire.Type)
		return
	}
	applyCapabilities(current.ID, capability, wire.Capabilities, millisPerSecond)
	m.save(ctx, current, "updated")
}

func (m *Manager) remote(apiVersion string, handle string) *renderer {
	for _, current := range m.renderers {
		if current.apiVersion == apiVersion && current.handle == handle {
			return current
		}
	}
	return nil
}

func (m *Manager) remoteByHandle(handle string) *renderer {
	for _, current := range m.renderers {
		if current.handle == handle {
			return current
		}
	}
	return nil
}

// The types of Table C.81 of the registered types, once each; a type
// outside Table A.41 is logged and left out.
func effectTypesOf(registered []string, handle string) []string {
	supportedTypes := []string{}
	for _, name := range registered {
		effectType, found := effectTypes[name]
		if !found {
			slog.Error("type outside Table A.41 left out", "handle", handle, "type", name)
			continue
		}
		if slices.Contains(supportedTypes, effectType) {
			continue
		}
		supportedTypes = append(supportedTypes, effectType)
	}
	return supportedTypes
}

// Takes location, preparationTime, times millisPerUnit, and state; other
// capabilities are not kept, and an invalid value is logged and left out.
func applyCapabilities(rendererID string, capability *Capability, reported []wireNamedValue, millisPerUnit int64) {
	for _, named := range reported {
		switch named.Name {
		case capabilityLocation:
			var location string
			if err := json.Unmarshal(named.Value, &location); err != nil || location == "" {
				slog.Error("location is not a text", "rendererId", rendererID)
				continue
			}
			capability.Location = location
		case capabilityPreparationTime:
			var units int64
			if err := json.Unmarshal(named.Value, &units); err != nil || units < 0 {
				slog.Error("preparationTime is not a whole non-negative number", "rendererId", rendererID)
				continue
			}
			millis := units * millisPerUnit
			capability.PreparationTime = &millis
		case capabilityState:
			var state string
			if err := json.Unmarshal(named.Value, &state); err != nil || !slices.Contains(states, state) {
				slog.Error("state is not one of Table C.81", "rendererId", rendererID)
				continue
			}
			capability.State = state
		default:
		}
	}
}

// The command of C.6.16.3 to the SE Presentation Engine: the node (Table
// A.42), with the properties of the command, before its first action; an
// attribution (Table A.32) for each property of set, or of a command on a
// node already sent; and the action (Table A.32), but for set. Gives how
// many messages of Table A.32 it sent.
func (m *Manager) sendToEngine(ctx context.Context, current *renderer, nodeID string, action string,
	properties []json.RawMessage) (int, error) {
	appID, err := m.runningAppID(ctx)
	if err != nil {
		return 0, err
	}
	effect := m.nodes[nodeID]
	attributed := properties
	if !effect.announced && action != actionSet {
		attributed = nil
	}
	actions, err := nodeActions(nodeID, appID, action, attributed)
	if err != nil {
		return 0, err
	}
	if !effect.announced {
		announced := wireEffectNode{NodeID: nodeID, Type: nodeTypes[effect.effectType], AppID: appID, Properties: properties}
		if err := m.sendToRenderer(ctx, current, announced); err != nil {
			return 0, err
		}
		effect.announced = true
		m.nodes[nodeID] = effect
	}
	for _, sent := range actions {
		if err := m.sendToRenderer(ctx, current, sent); err != nil {
			return 0, err
		}
	}
	return len(actions), nil
}

// The appId of the running broadcaster application; empty when none runs.
func (m *Manager) runningAppID(ctx context.Context) (string, error) {
	app, found, err := m.store.CurrentAppRead(ctx)
	if err != nil {
		return "", fmt.Errorf("running application not read: %w", err)
	}
	if !found {
		return "", nil
	}
	return app.AppID, nil
}

// The messages of Table A.32 of a command: an attribution for each of the
// properties, then the action, but for set; an error when there is none.
func nodeActions(nodeID string, appID string, action string, properties []json.RawMessage) ([]wireNodeAction, error) {
	actions := []wireNodeAction{}
	for _, property := range properties {
		var named wireNamedValue
		if err := json.Unmarshal(property, &named); err != nil {
			return nil, fmt.Errorf("property does not decode: %w", err)
		}
		attribution := wireNodeAction{
			NodeID:    nodeID,
			Label:     named.Name,
			AppID:     appID,
			EventType: eventAttribution,
			Action:    actionStart,
			Value:     named.Value,
		}
		actions = append(actions, attribution)
	}
	if action != actionSet {
		eventType, nodeAction, found := nodeActionOf(action)
		if !found {
			return nil, fmt.Errorf("action %q has no message of Table A.32", action)
		}
		actions = append(actions, wireNodeAction{NodeID: nodeID, AppID: appID, EventType: eventType, Action: nodeAction})
	}
	if len(actions) == 0 {
		return nil, fmt.Errorf("command %q gives no message of Table A.32", action)
	}
	return actions, nil
}

// The eventType and action of Table A.32 of an action of Table C.83 other
// than set.
func nodeActionOf(action string) (string, string, bool) {
	switch action {
	case actionPrepare:
		return eventPreparation, actionStart, true
	case actionStart, actionPause, actionResume, actionStop:
		return eventPresentation, action, true
	default:
		return "", "", false
	}
}

// Key of a registration of C.6.15 in blocked.
func remoteKey(apiVersion string, handle string) string {
	return apiVersion + " " + handle
}
