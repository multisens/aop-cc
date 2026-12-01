package renderersim

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/config"
	"github.com/multisens/aop-cc/internal/topics"
)

type message struct {
	topic    string
	payload  string
	retained bool
}

type fakePublisher struct {
	mu       sync.Mutex
	messages []message
}

const (
	driverID  = "sim-1"
	waitLimit = 2 * time.Second
)

func (p *fakePublisher) Publish(ctx context.Context, topic string, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, message{topic: topic, payload: string(payload), retained: true})
	return nil
}

func (p *fakePublisher) PublishEvent(ctx context.Context, topic string, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, message{topic: topic, payload: string(payload)})
	return nil
}

// The retained registration has the types and, of each, the location and
// the preparation time; the unregistration clears it.
func TestRegistration(t *testing.T) {
	publisher := &fakePublisher{}
	renderer := New(publisher, driverID, []config.RendererType{{EffectType: "LightType", Location: "center",
		PreparationTimeMs: 500}})
	if err := renderer.Register(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := renderer.Unregister(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []message{
		{topic: topics.LocalEffectRegistration(driverID), retained: true,
			payload: `{"supportedTypes":["LightType"],"capabilities":[{"effectType":"LightType","capabilities":` +
				`[{"name":"location","value":"center"},{"name":"preparationTime","value":500}]}]}`},
		{topic: topics.LocalEffectRegistration(driverID), retained: true, payload: ""},
	}
	if len(publisher.messages) != 2 || publisher.messages[0] != want[0] || publisher.messages[1] != want[1] {
		t.Fatalf("registro: %+v", publisher.messages)
	}
}

// prepare gives starts of the preparation and, after the preparation time,
// stops; the other actions, their transition with the same nodeId.
func TestCommands(t *testing.T) {
	publisher := &fakePublisher{}
	renderer := New(publisher, driverID, []config.RendererType{{EffectType: "WindType", Location: "left",
		PreparationTimeMs: 20}})
	command := func(action string) []byte {
		return []byte(`{"nodeId":"n1","effectType":"WindType","action":"` + action + `","properties":[]}`)
	}
	renderer.Receive(topics.LocalEffectCommand(driverID), command("prepare"))
	waitFor(t, func() bool { return len(publisher.events()) == 2 })
	for _, action := range []string{"start", "pause", "resume", "set", "stop", "abort"} {
		renderer.Receive(topics.LocalEffectCommand(driverID), command(action))
	}
	renderer.Receive(topics.LocalEffectCommand(driverID), []byte("nao e json"))
	want := []string{
		`{"nodeId":"n1","eventType":"preparation","transition":"starts"}`,
		`{"nodeId":"n1","eventType":"preparation","transition":"stops"}`,
		`{"nodeId":"n1","eventType":"presentation","transition":"starts"}`,
		`{"nodeId":"n1","eventType":"presentation","transition":"pauses"}`,
		`{"nodeId":"n1","eventType":"presentation","transition":"resumes"}`,
		`{"nodeId":"n1","eventType":"attribution","transition":"stops"}`,
		`{"nodeId":"n1","eventType":"presentation","transition":"stops"}`,
	}
	events := publisher.events()
	if len(events) != len(want) {
		t.Fatalf("notificacoes: %v", events)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Errorf("notificacao %d: %s", i, events[i])
		}
	}
}

func (p *fakePublisher) events() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	payloads := []string{}
	for _, m := range p.messages {
		if m.topic == topics.LocalEffectEvents(driverID) {
			payloads = append(payloads, m.payload)
		}
	}
	return payloads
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
