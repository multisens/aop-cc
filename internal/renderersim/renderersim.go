// Package renderersim is a simulated local renderer of sensory effects,
// with no physical device: it registers itself with
// aop-sensory-effect-manager, answers each command with the notification
// of Table A.33 that the command gives, and logs the command and its
// properties.
package renderersim

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/multisens/aop-cc/internal/config"
	"github.com/multisens/aop-cc/internal/topics"
)

// Publisher publishes retained messages and events.
type Publisher interface {
	Publish(ctx context.Context, topic string, payload []byte) error
	PublishEvent(ctx context.Context, topic string, payload []byte) error
}

// Renderer is the simulated renderer of a driverId.
type Renderer struct {
	publisher Publisher
	driverID  string
	types     []config.RendererType
}

// The command of Table C.83, with the nodeId of the manager.
type wireCommand struct {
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

type wireRegistration struct {
	SupportedTypes []string         `json:"supportedTypes"`
	Capabilities   []wireCapability `json:"capabilities"`
}

type wireCapability struct {
	EffectType   string           `json:"effectType"`
	Capabilities []wireNamedValue `json:"capabilities"`
}

type wireNamedValue struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

// The event and the transition each action of Table C.83 gives, but
// prepare, whose preparation ends after the preparation time.
var transitions = map[string]wireTransition{
	"start":  {EventType: "presentation", Transition: "starts"},
	"pause":  {EventType: "presentation", Transition: "pauses"},
	"resume": {EventType: "presentation", Transition: "resumes"},
	"stop":   {EventType: "presentation", Transition: "stops"},
	"set":    {EventType: "attribution", Transition: "stops"},
}

// New gives the renderer of the driverId, with the simulated types.
func New(publisher Publisher, driverID string, types []config.RendererType) *Renderer {
	return &Renderer{publisher: publisher, driverID: driverID, types: types}
}

// Filters are the topics the renderer subscribes to: its commands.
func (r *Renderer) Filters() []string {
	return []string{topics.LocalEffectCommand(r.driverID)}
}

// Register publishes the retained registration: the types and, of each,
// the location and the preparation time, in ms.
func (r *Renderer) Register(ctx context.Context) error {
	registration := wireRegistration{SupportedTypes: []string{}, Capabilities: []wireCapability{}}
	for _, simulated := range r.types {
		registration.SupportedTypes = append(registration.SupportedTypes, simulated.EffectType)
		registration.Capabilities = append(registration.Capabilities, wireCapability{
			EffectType: simulated.EffectType,
			Capabilities: []wireNamedValue{
				{Name: "location", Value: simulated.Location},
				{Name: "preparationTime", Value: simulated.PreparationTimeMs},
			},
		})
	}
	payload, err := json.Marshal(registration)
	if err != nil {
		return err
	}
	return r.publisher.Publish(ctx, topics.LocalEffectRegistration(r.driverID), payload)
}

// Unregister clears the retained registration.
func (r *Renderer) Unregister(ctx context.Context) error {
	return r.publisher.Publish(ctx, topics.LocalEffectRegistration(r.driverID), []byte{})
}

// Receive takes a command: prepare gives starts of the preparation and,
// after the preparation time of the type, stops; each other action gives
// its transition. A command that does not decode is logged and discarded.
func (r *Renderer) Receive(topic string, payload []byte) {
	var command wireCommand
	if err := json.Unmarshal(payload, &command); err != nil {
		slog.Error("command does not decode", "error", err)
		return
	}
	slog.Info("command", "nodeId", command.NodeID, "effectType", command.EffectType, "action", command.Action,
		"properties", string(rawList(command.Properties)))
	ctx := context.Background()
	if command.Action == "prepare" {
		r.notify(ctx, wireTransition{NodeID: command.NodeID, EventType: "preparation", Transition: "starts"})
		time.AfterFunc(r.preparationTime(command.EffectType), func() {
			r.notify(ctx, wireTransition{NodeID: command.NodeID, EventType: "preparation", Transition: "stops"})
		})
		return
	}
	transition, known := transitions[command.Action]
	if !known {
		slog.Error("action outside Table C.83", "action", command.Action)
		return
	}
	transition.NodeID = command.NodeID
	r.notify(ctx, transition)
}

func (r *Renderer) notify(ctx context.Context, transition wireTransition) {
	payload, err := json.Marshal(transition)
	if err != nil {
		slog.Error("notification not encoded", "error", err)
		return
	}
	if err := r.publisher.PublishEvent(ctx, topics.LocalEffectEvents(r.driverID), payload); err != nil {
		slog.Error("notification not published", "error", err)
	}
}

func (r *Renderer) preparationTime(effectType string) time.Duration {
	for _, simulated := range r.types {
		if simulated.EffectType == effectType {
			return time.Duration(simulated.PreparationTimeMs) * time.Millisecond
		}
	}
	return 0
}

// The properties as a JSON list, for the log.
func rawList(properties []json.RawMessage) []byte {
	encoded, err := json.Marshal(properties)
	if err != nil {
		return []byte("[]")
	}
	return encoded
}
