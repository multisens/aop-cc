package sensoryeffect

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type message struct {
	topic   string
	payload string
}

type fakePublisher struct {
	mu       sync.Mutex
	messages []message
}

type fakeStore struct {
	mu        sync.Mutex
	renderers map[string]map[string]string
	devices   map[string]storage.RemoteDevice
	cleared   bool
}

const (
	handleA      = "2b7f6c1e-4d3a-4f8b-9c2d-1e0f3a4b5c6d"
	handleB      = "3c8a7d2f-5e4b-4a9c-8d1e-2f3a4b5c6d7e"
	shortTimeout = 100 * time.Millisecond
	waitLimit    = 2 * time.Second
)

func (p *fakePublisher) PublishEvent(ctx context.Context, topic string, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, message{topic: topic, payload: string(payload)})
	return nil
}

func (s *fakeStore) SensoryEffectRendererWrite(ctx context.Context, rendererID string, fields map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renderers[rendererID] = fields
	return nil
}

func (s *fakeStore) SensoryEffectRendererRemove(ctx context.Context, rendererID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.renderers, rendererID)
	return nil
}

func (s *fakeStore) SensoryEffectRenderersClear(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renderers = map[string]map[string]string{}
	s.cleared = true
	return nil
}

func (s *fakeStore) RemoteDevice(ctx context.Context, apiVersion string, handle string) (storage.RemoteDevice, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	device, found := s.devices[apiVersion+" "+handle]
	return device, found, nil
}

func (s *fakeStore) RemoteDeviceHandles(ctx context.Context, apiVersion string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	handles := []string{}
	for key, device := range s.devices {
		if strings.HasPrefix(key, apiVersion+" ") {
			handles = append(handles, device.Handle)
		}
	}
	return handles, nil
}

// A renderer kept with supportedTypes and capabilities, two seconds of
// preparation and a location, after the capabilities of the device.
func TestRemoteRendererLifecycle(t *testing.T) {
	publisher, store, manager := start(t)
	store.addDevice("2.0", handleA, "sensory-effect", "WindType", "SprayingType", "light")

	manager.Receive(topics.RemoteEffectRegistry(), registry("registered", handleA, "2.0", false))
	rendererID := waitChange(t, publisher, "added")
	fields := store.renderer(t, rendererID)
	if fields["supportedTypes"] != `["WindType","SprayingEffect"]` || fields["handle"] != handleA || fields["apiVersion"] != "2.0" {
		t.Fatalf("registro gravado: %v", fields)
	}
	if len(publisher.on(topics.RemoteEffectToDevice(handleA))) != 0 {
		t.Fatal("pedido de capacidades antes da conexao")
	}

	manager.Receive(topics.RemoteEffectRegistry(), registry("updated", handleA, "2.0", true))
	requests := waitMessages(t, publisher, topics.RemoteEffectToDevice(handleA), 2)
	if requests[1] != `{"type":"SprayingType","capabilities":[{"name":"location"},{"name":"preparationTime"}]}` {
		t.Fatalf("Tabela A.43 com o nome do registro: %s", requests[1])
	}

	report := `{"type":"SprayingType","capabilities":[{"name":"location","value":"left"},` +
		`{"name":"preparationTime","value":2},{"name":"color","value":"red"}]}`
	manager.Receive(fromDevice(handleA), []byte(report))
	waitFor(t, func() bool { return strings.Contains(store.renderer(t, rendererID)["capabilities"], "left") })
	capabilities := store.renderer(t, rendererID)["capabilities"]
	want := `[{"effectType":"WindType","state":"stopped"},` +
		`{"effectType":"SprayingEffect","location":"left","preparationTime":2000,"state":"stopped"}]`
	if capabilities != want {
		t.Fatalf("capacidades: %s", capabilities)
	}

	manager.Receive(topics.RemoteEffectRegistry(), registry("cancelled", handleA, "2.0", false))
	waitChange(t, publisher, "removed")
	if _, found := store.renderers[rendererID]; found {
		t.Fatal("renderizador continua gravado")
	}
}

// C.6.16.3: the command goes with a nodeId; the notification of Table A.33
// answers it with the state after the transition; no notification, a
// renderer busy, a type not supported or a device not connected give error
// 200.
func TestRemoteCommand(t *testing.T) {
	publisher, store, manager := start(t)
	store.addDevice("100.0", handleB, "sensory-effect", "WindType")
	manager.Receive(topics.RemoteEffectRegistry(), registry("registered", handleB, "100.0", true))
	rendererID := waitChange(t, publisher, "added")
	waitMessages(t, publisher, topics.RemoteEffectToDevice(handleB), 1)

	manager.Receive(commandTopic(rendererID), commandOf("q1", "WindType", "start"))
	sent := waitMessages(t, publisher, topics.RemoteEffectToDevice(handleB), 2)[1]
	var wire wireRendererCommand
	if err := json.Unmarshal([]byte(sent), &wire); err != nil || wire.NodeID == "" || wire.Action != "start" {
		t.Fatalf("comando ao dispositivo: %s", sent)
	}

	manager.Receive(commandTopic(rendererID), commandOf("q2", "WindType", "stop"))
	if result := waitResult(t, publisher, rendererID, "q2"); result.Error != notActuated {
		t.Fatalf("comando com outro esperando: %+v", result)
	}

	transition := `{"nodeId":"` + wire.NodeID + `","eventType":"presentation","transition":"starts"}`
	manager.Receive(fromDevice(handleB), []byte(transition))
	result := waitResult(t, publisher, rendererID, "q1")
	if result.Renderer == nil || result.Renderer.Capabilities[0].State != statePlaying {
		t.Fatalf("resposta do start: %+v", result)
	}

	manager.Receive(commandTopic(rendererID), commandOf("q3", "WindType", "pause"))
	if result := waitResult(t, publisher, rendererID, "q3"); result.Error != notActuated {
		t.Fatalf("sem notificacao no prazo: %+v", result)
	}
	paused := waitMessages(t, publisher, topics.RemoteEffectToDevice(handleB), 3)[2]
	if !strings.Contains(paused, wire.NodeID) {
		t.Fatalf("o efeito mantem o nodeId ate parar: %s", paused)
	}

	manager.Receive(commandTopic(rendererID), commandOf("q4", "FogEffect", "start"))
	if result := waitResult(t, publisher, rendererID, "q4"); result.Error != notActuated {
		t.Fatalf("tipo nao suportado: %+v", result)
	}

	manager.Receive(topics.RemoteEffectRegistry(), registry("updated", handleB, "100.0", false))
	manager.Receive(commandTopic(rendererID), commandOf("q5", "WindType", "stop"))
	if result := waitResult(t, publisher, rendererID, "q5"); result.Error != notActuated {
		t.Fatalf("dispositivo desconectado: %+v", result)
	}
}

// On boot the registry is cleared and the stored registrations of the
// class come back; the cleared event of a version removes its renderers.
func TestBootAndCleared(t *testing.T) {
	publisher := &fakePublisher{}
	store := newStore()
	store.renderers["velho"] = map[string]string{"path": "remote"}
	store.addDevice("2.0", handleA, "sensory-effect", "LightType")
	store.addDevice("100.0", handleB, "ncl-360-vr", "application/x-ncl360")
	manager := New(publisher, store, shortTimeout)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go manager.Run(ctx)

	rendererID := waitChange(t, publisher, "added")
	if !store.cleared || len(store.renderers) != 1 {
		t.Fatalf("partida: limpo %v, renderizadores %v", store.cleared, store.renderers)
	}
	if len(waitMessages(t, publisher, topics.RemoteEffectToDevice(handleA), 1)) != 1 {
		t.Fatal("o registro da 2.0 guardado e tomado como conectado")
	}

	manager.Receive(topics.RemoteEffectRegistry(), []byte(`{"event":"cleared","apiVersion":"2.0"}`))
	waitChange(t, publisher, "removed")
	if _, found := store.renderers[rendererID]; found {
		t.Fatal("cleared nao removeu o renderizador da 2.0")
	}
}

// A local renderer registers itself on its topic, takes the commands on
// another and answers on its events; the empty registration, its last
// will, removes it.
func TestLocalRenderer(t *testing.T) {
	publisher, store, manager := start(t)
	registration := `{"supportedTypes":["LightType"],"capabilities":[{"effectType":"LightType",` +
		`"capabilities":[{"name":"location","value":"center"},{"name":"preparationTime","value":500}]}]}`
	manager.Receive(topics.LocalEffectRegistration("sim-1"), []byte(registration))
	rendererID := waitChange(t, publisher, "added")
	fields := store.renderer(t, rendererID)
	if fields["path"] != "local" || fields["driverId"] != "sim-1" || fields["handle"] != "" ||
		fields["capabilities"] != `[{"effectType":"LightType","location":"center","preparationTime":500,"state":"stopped"}]` {
		t.Fatalf("registro local gravado: %v", fields)
	}

	manager.Receive(commandTopic(rendererID), commandOf("q1", "LightType", "prepare"))
	sent := waitMessages(t, publisher, topics.LocalEffectCommand("sim-1"), 1)[0]
	var wire wireRendererCommand
	if err := json.Unmarshal([]byte(sent), &wire); err != nil || wire.Action != "prepare" {
		t.Fatalf("comando ao renderizador local: %s", sent)
	}
	starts := `{"nodeId":"` + wire.NodeID + `","eventType":"preparation","transition":"starts"}`
	manager.Receive(topics.LocalEffectEvents("sim-1"), []byte(starts))
	if result := waitResult(t, publisher, rendererID, "q1"); result.Renderer == nil ||
		result.Renderer.Capabilities[0].State != statePreparing {
		t.Fatalf("resposta do prepare: %+v", result)
	}
	stops := `{"nodeId":"` + wire.NodeID + `","eventType":"preparation","transition":"stops"}`
	manager.Receive(topics.LocalEffectEvents("sim-1"), []byte(stops))
	waitFor(t, func() bool { return strings.Contains(store.renderer(t, rendererID)["capabilities"], statePrepared) })

	manager.Receive(topics.LocalEffectRegistration("sim-1"), nil)
	waitChange(t, publisher, "removed")
	waitFor(t, func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		_, found := store.renderers[rendererID]
		return !found
	})
}

func TestStateAfter(t *testing.T) {
	cases := []struct {
		eventType  string
		transition string
		state      string
		changes    bool
	}{
		{"preparation", "starts", statePreparing, true},
		{"preparation", "stops", statePrepared, true},
		{"presentation", "starts", statePlaying, true},
		{"presentation", "resumes", statePlaying, true},
		{"presentation", "pauses", statePrepared, true},
		{"presentation", "stops", stateStopped, true},
		{"presentation", "aborts", stateStopped, true},
		{"attribution", "stops", "", false},
	}
	for _, c := range cases {
		state, changes := stateAfter(c.eventType, c.transition)
		if state != c.state || changes != c.changes {
			t.Errorf("%s %s: %q %v", c.eventType, c.transition, state, changes)
		}
	}
}

func start(t *testing.T) (*fakePublisher, *fakeStore, *Manager) {
	publisher := &fakePublisher{}
	store := newStore()
	manager := New(publisher, store, shortTimeout)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go manager.Run(ctx)
	// Run handles the events after the boot: this one marks its end.
	booted := make(chan struct{})
	manager.events <- func(context.Context) { close(booted) }
	<-booted
	return publisher, store, manager
}

func newStore() *fakeStore {
	return &fakeStore{renderers: map[string]map[string]string{}, devices: map[string]storage.RemoteDevice{}}
}

func (s *fakeStore) addDevice(apiVersion string, handle string, class string, supportedTypes ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.devices[apiVersion+" "+handle] = storage.RemoteDevice{Handle: handle, DeviceClass: class, SupportedTypes: supportedTypes}
}

func (s *fakeStore) renderer(t *testing.T, rendererID string) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	fields, found := s.renderers[rendererID]
	if !found {
		t.Fatalf("renderizador %s nao gravado", rendererID)
	}
	return fields
}

func (p *fakePublisher) on(topic string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	payloads := []string{}
	for _, m := range p.messages {
		if m.topic == topic {
			payloads = append(payloads, m.payload)
		}
	}
	return payloads
}

func registry(event string, handle string, apiVersion string, connected bool) []byte {
	payload, _ := json.Marshal(wireRegistry{Event: event, Handle: handle, APIVersion: apiVersion, Connected: connected})
	return payload
}

func commandOf(requestID string, effectType string, action string) []byte {
	payload, _ := json.Marshal(wireCommand{RequestID: requestID, EffectType: effectType, Action: action})
	return payload
}

func fromDevice(handle string) string {
	return "aop/remote-devices/sensory-effect/" + handle + "/from-device"
}

func commandTopic(rendererID string) string {
	return "aop/sensory-effect-manager/renderers/" + rendererID + "/command"
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condicao nao alcancada no prazo")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitMessages(t *testing.T, publisher *fakePublisher, topic string, count int) []string {
	t.Helper()
	waitFor(t, func() bool { return len(publisher.on(topic)) >= count })
	return publisher.on(topic)
}

// The rendererId of the last change of the event.
func waitChange(t *testing.T, publisher *fakePublisher, event string) string {
	t.Helper()
	var rendererID string
	waitFor(t, func() bool {
		for _, payload := range publisher.on(topics.EffectRenderers()) {
			var change wireChange
			if json.Unmarshal([]byte(payload), &change) == nil && change.Event == event {
				rendererID = change.RendererID
			}
		}
		return rendererID != ""
	})
	return rendererID
}

func waitResult(t *testing.T, publisher *fakePublisher, rendererID string, requestID string) wireResult {
	t.Helper()
	var result wireResult
	waitFor(t, func() bool {
		for _, payload := range publisher.on(topics.EffectResult(rendererID)) {
			var candidate wireResult
			if json.Unmarshal([]byte(payload), &candidate) == nil && candidate.RequestID == requestID {
				result = candidate
				return true
			}
		}
		return false
	})
	return result
}
