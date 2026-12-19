package sensoryeffect

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"strings"
)

// An instruction of the Ginga-NCL engine for an <effect> element (A.3.19),
// on the effects topic of the document.
type wireEffect struct {
	ID         string            `json:"id"`
	Type       string            `json:"type"`
	Action     string            `json:"action"`
	Properties map[string]string `json:"properties"`
}

// An <effect> element of the running NCL application, whose nodeId is its
// id. The renderers follow its state (A.4.8.1): each one that can render it
// gets it, and the ones that aborted it stay out until it stops. A stopped
// effect keeps its renderers, for their notifications, until it starts
// again.
type nclEffect struct {
	effectType string
	// The properties as the renderers last got them.
	properties map[string]string
	state      string
	renderers  []string
	aborted    []string
}

// The state of an <effect> paused by the document, beside the ones of
// Table C.81; the actions of the engine beyond Table C.83; the property of
// the position of the effect; and the term of an NCL 3D location that
// matches any other.
const (
	statePaused      = "paused"
	actionAbort      = "abort"
	propertyLocation = "location"
	anyTerm          = "*"
	locationTerms    = 3
)

// The NCL 3D location (x:y:z) of each (inter)cardinal coordinate, with the
// viewer facing the screen and the north ahead.
var cardinalLocations = map[string]string{
	"N":  "*:*:front",
	"NE": "right:*:front",
	"E":  "right:*:*",
	"SE": "right:*:back",
	"S":  "*:*:back",
	"SW": "left:*:back",
	"W":  "left:*:*",
	"NW": "left:*:front",
}

// An instruction of the engine: the renderers of the effect get the
// action, and the ones that can render it and are not in it yet enter it.
func (m *Manager) receiveEffect(ctx context.Context, payload []byte) {
	var wire wireEffect
	if err := json.Unmarshal(payload, &wire); err != nil || wire.ID == "" {
		slog.Error("instruction of an effect element does not decode", "error", err)
		return
	}
	effectType, found := effectTypes[wire.Type]
	if !found {
		slog.Error("effect element of a type outside A.3.19", "nodeId", wire.ID, "type", wire.Type)
		return
	}
	effect, found := m.effects[wire.ID]
	if !found {
		effect = &nclEffect{effectType: effectType, properties: map[string]string{}, state: stateStopped}
		m.effects[wire.ID] = effect
	}
	properties := wire.Properties
	if properties == nil {
		properties = map[string]string{}
	}
	if effect.state == stateStopped && (wire.Action == actionPrepare || wire.Action == actionStart) {
		effect.properties = maps.Clone(properties)
		effect.renderers = nil
		effect.aborted = nil
	}
	switch wire.Action {
	case actionPrepare:
		effect.state = statePrepared
	case actionStart:
		m.sendToEffect(ctx, wire.ID, effect, eventPresentation, actionStart)
		effect.state = statePlaying
	case actionPause:
		m.sendToEffect(ctx, wire.ID, effect, eventPresentation, actionPause)
		effect.state = statePaused
	case actionResume:
		m.sendToEffect(ctx, wire.ID, effect, eventPresentation, actionResume)
		effect.state = statePlaying
	case actionStop:
		m.sendToEffect(ctx, wire.ID, effect, eventPresentation, actionStop)
		effect.state = stateStopped
		return
	case actionAbort:
		event := eventPresentation
		if effect.state == statePrepared {
			event = eventPreparation
		}
		m.sendToEffect(ctx, wire.ID, effect, event, actionAbort)
		effect.state = stateStopped
		return
	case actionSet:
		m.attribute(ctx, wire.ID, effect, properties)
	default:
		slog.Error("instruction of an effect element of unknown action", "nodeId", wire.ID, "action", wire.Action)
		return
	}
	m.enterEffect(ctx, wire.ID, effect)
}

// Table A.32, or the command of Table C.83 to a local renderer, to every
// renderer of the effect; a local renderer stops on an abort.
func (m *Manager) sendToEffect(ctx context.Context, nodeID string, effect *nclEffect, event string, action string) {
	appID, err := m.runningAppID(ctx)
	if err != nil {
		slog.Error("action of an effect element not sent", "nodeId", nodeID, "error", err)
		return
	}
	for _, rendererID := range effect.renderers {
		current, found := m.renderers[rendererID]
		if !found {
			continue
		}
		var message any = wireNodeAction{NodeID: nodeID, AppID: appID, EventType: event, Action: action}
		if current.path == pathLocal {
			localAction := action
			if action == actionAbort {
				localAction = actionStop
			}
			message = wireRendererCommand{NodeID: nodeID, EffectType: effect.effectType, Action: localAction,
				Properties: []json.RawMessage{}}
		}
		m.sendToEffectRenderer(ctx, current, nodeID, message)
	}
}

// The properties that changed go to the renderers of the effect: an
// attribution each (Table A.32), or a set (Table C.83) to a local renderer.
func (m *Manager) attribute(ctx context.Context, nodeID string, effect *nclEffect, properties map[string]string) {
	changed := map[string]string{}
	for name, value := range properties {
		if effect.properties[name] != value {
			changed[name] = value
		}
	}
	effect.properties = maps.Clone(properties)
	if len(changed) == 0 || effect.state == stateStopped {
		return
	}
	appID, err := m.runningAppID(ctx)
	if err != nil {
		slog.Error("attribution of an effect element not sent", "nodeId", nodeID, "error", err)
		return
	}
	named := namedProperties(changed)
	for _, rendererID := range effect.renderers {
		current, found := m.renderers[rendererID]
		if !found {
			continue
		}
		if current.path == pathLocal {
			message := wireRendererCommand{NodeID: nodeID, EffectType: effect.effectType, Action: actionSet,
				Properties: named}
			m.sendToEffectRenderer(ctx, current, nodeID, message)
			continue
		}
		attributions, err := nodeActions(nodeID, appID, actionSet, named)
		if err != nil {
			slog.Error("attribution of an effect element not built", "nodeId", nodeID, "error", err)
			return
		}
		for _, attribution := range attributions {
			m.sendToEffectRenderer(ctx, current, nodeID, attribution)
		}
	}
}

// Every renderer that can render the effect and is not in it enters it, in
// the state of the effect.
func (m *Manager) enterEffect(ctx context.Context, nodeID string, effect *nclEffect) {
	if effect.state == stateStopped {
		return
	}
	for _, current := range m.renderers {
		if m.canRender(effect, current) {
			m.enter(ctx, nodeID, effect, current)
		}
	}
}

// Every effect of the document takes the renderers that can render it.
func (m *Manager) enterEffects(ctx context.Context) {
	for nodeID, effect := range m.effects {
		m.enterEffect(ctx, nodeID, effect)
	}
}

// The renderer gets the effect as it is: the node (Table A.42), the start of
// its preparation and, when the effect is presented, the start of its
// presentation, and its pause when paused (Table A.32); a local renderer
// gets the same as commands of Table C.83, the properties on the prepare.
func (m *Manager) enter(ctx context.Context, nodeID string, effect *nclEffect, current *renderer) {
	appID, err := m.runningAppID(ctx)
	if err != nil {
		slog.Error("effect element not sent to the renderer", "nodeId", nodeID, "rendererId", current.ID,
			"error", err)
		return
	}
	effect.renderers = append(effect.renderers, current.ID)
	actions := []string{actionPrepare}
	if effect.state == statePlaying || effect.state == statePaused {
		actions = append(actions, actionStart)
	}
	if effect.state == statePaused {
		actions = append(actions, actionPause)
	}
	properties := namedProperties(effect.properties)
	if current.path == pathRemote {
		node := wireEffectNode{NodeID: nodeID, Type: nodeTypes[effect.effectType], AppID: appID, Properties: properties}
		m.sendToEffectRenderer(ctx, current, nodeID, node)
	}
	for _, action := range actions {
		if current.path == pathLocal {
			sent := []json.RawMessage{}
			if action == actionPrepare {
				sent = properties
			}
			message := wireRendererCommand{NodeID: nodeID, EffectType: effect.effectType, Action: action,
				Properties: sent}
			m.sendToEffectRenderer(ctx, current, nodeID, message)
			continue
		}
		event, nodeAction, _ := nodeActionOf(action)
		message := wireNodeAction{NodeID: nodeID, AppID: appID, EventType: event, Action: nodeAction}
		m.sendToEffectRenderer(ctx, current, nodeID, message)
	}
}

func (m *Manager) sendToEffectRenderer(ctx context.Context, current *renderer, nodeID string, message any) {
	if err := m.sendToRenderer(ctx, current, message); err != nil {
		slog.Error("message of an effect element not sent", "nodeId", nodeID, "rendererId", current.ID,
			"error", err)
	}
}

// Table A.33 of a renderer on an <effect> element: the state of the
// renderer follows it, and the renderer that aborts leaves the effect
// until it stops.
func (m *Manager) receiveEffectTransition(ctx context.Context, current *renderer, effect *nclEffect,
	wire wireTransition) {
	if current == nil || !slices.Contains(effect.renderers, current.ID) {
		slog.Error("transition of an effect element from a renderer outside it", "nodeId", wire.NodeID)
		return
	}
	if wire.Transition == "aborts" {
		effect.renderers = slices.DeleteFunc(effect.renderers, func(id string) bool { return id == current.ID })
		effect.aborted = append(effect.aborted, current.ID)
	}
	state, changes := stateAfter(wire.EventType, wire.Transition)
	if changes {
		current.setState(effect.effectType, state)
		m.save(ctx, current, "updated")
	}
}

// The renderer is connected, presents the type, is not in the effect nor
// aborted it, is not taken in the type by a command of C.6.16.3 and is at
// the position of the effect.
func (m *Manager) canRender(effect *nclEffect, current *renderer) bool {
	if !current.connected || !slices.Contains(current.SupportedTypes, effect.effectType) {
		return false
	}
	if slices.Contains(effect.renderers, current.ID) || slices.Contains(effect.aborted, current.ID) {
		return false
	}
	if m.takenByCommand(current.ID, effect.effectType) {
		return false
	}
	capability := current.capability(effect.effectType)
	return locationsMatch(effect.properties[propertyLocation], capability.Location)
}

// Whether a command of C.6.16.3 runs on the type of the renderer.
func (m *Manager) takenByCommand(rendererID string, effectType string) bool {
	for _, effect := range m.nodes {
		if effect.rendererID == rendererID && effect.effectType == effectType {
			return true
		}
	}
	return false
}

// Whether an <effect> element runs on the type of the renderer.
func (m *Manager) takenByEffect(rendererID string, effectType string) bool {
	for _, effect := range m.effects {
		if effect.state != stateStopped && effect.effectType == effectType &&
			slices.Contains(effect.renderers, rendererID) {
			return true
		}
	}
	return false
}

// The renderer leaves every effect it is in.
func (m *Manager) leaveEffects(rendererID string) {
	for _, effect := range m.effects {
		effect.renderers = slices.DeleteFunc(effect.renderers, func(id string) bool { return id == rendererID })
	}
}

// The properties as Table A.42 and Table C.83 carry them, by name.
func namedProperties(properties map[string]string) []json.RawMessage {
	named := []json.RawMessage{}
	for _, name := range slices.Sorted(maps.Keys(properties)) {
		value, _ := json.Marshal(properties[name])
		property, _ := json.Marshal(wireNamedValue{Name: name, Value: value})
		named = append(named, property)
	}
	return named
}

// Whether the location of the effect and of the renderer match: an absent
// one matches any; two NCL 3D locations, the (inter)cardinal coordinates
// taken as one, match term by term, a "*" matching any term; any other
// location only matches the same text.
func locationsMatch(effect string, renderer string) bool {
	if effect == "" || renderer == "" {
		return true
	}
	effectTerms, effectIs3D := location3D(effect)
	rendererTerms, rendererIs3D := location3D(renderer)
	if !effectIs3D || !rendererIs3D {
		return effect == renderer
	}
	for i := range effectTerms {
		if effectTerms[i] != anyTerm && rendererTerms[i] != anyTerm && effectTerms[i] != rendererTerms[i] {
			return false
		}
	}
	return true
}

// The x, y and z terms of an NCL 3D location or of an (inter)cardinal
// coordinate; false for any other text.
func location3D(location string) ([]string, bool) {
	if translated, found := cardinalLocations[location]; found {
		location = translated
	}
	terms := strings.Split(location, ":")
	return terms, len(terms) == locationTerms
}
