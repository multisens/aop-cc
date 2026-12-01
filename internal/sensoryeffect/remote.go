package sensoryeffect

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
)

// A change of a registration of the sensory-effect class, from tv3ws.
type wireRegistry struct {
	Event      string `json:"event"`
	Handle     string `json:"handle"`
	APIVersion string `json:"apiVersion"`
	Connected  bool   `json:"connected"`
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
		if current := m.remote(wire.APIVersion, wire.Handle); current != nil {
			m.remove(ctx, current)
		}
	case "cleared":
		for _, current := range m.renderers {
			if current.apiVersion == wire.APIVersion {
				m.remove(ctx, current)
			}
		}
	default:
		slog.Error("registry change of unknown event", "event", wire.Event)
	}
}

// Reads the registration and adds, rewrites or removes its renderer.
// connected nil is the boot, which takes it from the registration. A
// renderer that connects is asked its capabilities (Table A.43).
func (m *Manager) syncRemote(ctx context.Context, apiVersion string, handle string, connected *bool) {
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
	supportedTypes, deviceTypes := effectTypesOf(device.SupportedTypes, handle)
	current.setTypes(supportedTypes)
	current.deviceTypes = deviceTypes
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
			Type:         current.deviceTypes[effectType],
			Capabilities: []wireCapabilityName{{Name: capabilityLocation}, {Name: capabilityPreparationTime}},
		}
		if err := m.sendToRenderer(ctx, current, request); err != nil {
			slog.Error("capability request not sent", "rendererId", current.ID, "error", err)
		}
	}
}

// A message of the device: a notification of Table A.33 or a report of
// Table A.44. Any other is logged and discarded.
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
	if _, found := members["transition"]; found {
		var wire wireTransition
		if err := json.Unmarshal(payload, &wire); err != nil {
			slog.Error("transition does not decode", "handle", handle, "error", err)
			return
		}
		m.receiveTransition(ctx, wire)
		return
	}
	if _, found := members["capabilities"]; found {
		m.receiveCapabilities(ctx, current, payload)
		return
	}
	slog.Error("message of the device is neither of Table A.33 nor of Table A.44", "handle", handle)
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

// The types of Table C.81 of the registered types, and the name the device
// gave each one; a type outside Table A.41 is logged and left out.
func effectTypesOf(registered []string, handle string) ([]string, map[string]string) {
	supportedTypes := []string{}
	deviceTypes := map[string]string{}
	for _, name := range registered {
		effectType, found := effectTypes[name]
		if !found {
			slog.Error("type outside Table A.41 left out", "handle", handle, "type", name)
			continue
		}
		if _, repeated := deviceTypes[effectType]; repeated {
			continue
		}
		supportedTypes = append(supportedTypes, effectType)
		deviceTypes[effectType] = name
	}
	return supportedTypes, deviceTypes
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
