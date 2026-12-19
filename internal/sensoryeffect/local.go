package sensoryeffect

import (
	"context"
	"encoding/json"
	"log/slog"
)

// The registration of a local renderer, retained on its topic.
type wireLocalRegistration struct {
	SupportedTypes []string `json:"supportedTypes"`
	Capabilities   []struct {
		EffectType   string           `json:"effectType"`
		Capabilities []wireNamedValue `json:"capabilities"`
	} `json:"capabilities"`
}

// The preparationTime of a local renderer is already in ms.
const millisPerMilli = 1

// The registration of the driver adds or rewrites its renderer, connected;
// the empty one, also its last will, removes it.
func (m *Manager) receiveLocalRegistration(ctx context.Context, driverID string, payload []byte) {
	current := m.local(driverID)
	if len(payload) == 0 {
		if current != nil {
			m.remove(ctx, current)
		}
		return
	}
	var wire wireLocalRegistration
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("registration of the local renderer does not decode", "driverId", driverID, "error", err)
		return
	}
	event := "updated"
	if current == nil {
		current = &renderer{Renderer: Renderer{ID: newID()}, path: pathLocal, driverID: driverID}
		event = "added"
	}
	current.setTypes(wire.SupportedTypes)
	for _, reported := range wire.Capabilities {
		capability := current.capability(reported.EffectType)
		if capability == nil {
			slog.Error("capability of a type the local renderer does not support", "driverId", driverID,
				"type", reported.EffectType)
			continue
		}
		applyCapabilities(current.ID, capability, reported.Capabilities, millisPerMilli)
	}
	current.connected = true
	m.save(ctx, current, event)
}

// A notification of Table A.33 of a local renderer.
func (m *Manager) receiveLocalEvent(ctx context.Context, driverID string, payload []byte) {
	var wire wireTransition
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("notification of the local renderer does not decode", "error", err)
		return
	}
	m.receiveTransition(ctx, m.local(driverID), wire)
}

func (m *Manager) local(driverID string) *renderer {
	for _, current := range m.renderers {
		if current.path == pathLocal && current.driverID == driverID {
			return current
		}
	}
	return nil
}
