package sensoryeffect

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/multisens/aop-cc/internal/topics"
)

const (
	handleC     = "4d9b8e3a-6f5c-4b0d-9e2f-3a4b5c6d7e8f"
	effectTopic = "aop/1004/app-1/doc/effects"
	windNode    = `{"nodeId":"wind","appId":"app-1",`
)

// A.4.8.1: the <effect> goes to every renderer of its type at its position,
// the renderers follow its state, the one that aborts leaves it, the one
// that comes enters it as it is, and C.6.16.3 does not take a renderer it
// runs on.
func TestTheEffectGoesToEveryRendererAtItsPosition(t *testing.T) {
	publisher, store, manager := start(t)
	store.setApp("app-1")
	connectRemote(t, publisher, store, manager, handleA, "right:middle:front")
	connectRemote(t, publisher, store, manager, handleB, "left:middle:back")
	manager.Receive(topics.LocalEffectRegistration("sim-1"), []byte(`{"supportedTypes":["WindType"]}`))
	local := topics.LocalEffectCommand("sim-1")
	toA := topics.RemoteEffectToDevice(handleA)
	toB := topics.RemoteEffectToDevice(handleB)
	toC := topics.RemoteEffectToDevice(handleC)

	prepare := `{"id":"wind","type":"WindType","action":"prepare",` +
		`"properties":{"location":"NE","intensityValue":"5"}}`
	manager.Receive(effectTopic, []byte(prepare))
	sentA := waitMessages(t, publisher, toA, 3)
	node := `{"nodeId":"wind","type":"WindType","appId":"app-1","properties":` +
		`[{"name":"intensityValue","value":"5"},{"name":"location","value":"NE"}]}`
	if sentA[1] != node || sentA[2] != windNode+`"eventType":"preparation","action":"start"}` {
		t.Fatalf("Table A.42 and the preparation to the renderer at the position: %v", sentA[1:])
	}
	prepared := `{"nodeId":"wind","effectType":"WindType","action":"prepare","properties":` +
		`[{"name":"intensityValue","value":"5"},{"name":"location","value":"NE"}]}`
	if sent := waitMessages(t, publisher, local, 1); sent[0] != prepared {
		t.Fatalf("prepare to the local renderer with no location: %s", sent[0])
	}
	settle(manager)
	if sent := publisher.on(toB); len(sent) != 1 {
		t.Fatalf("the renderer at another position got the effect: %v", sent)
	}

	manager.Receive(effectTopic, []byte(`{"id":"wind","type":"WindType","action":"start","properties":{}}`))
	if sent := waitMessages(t, publisher, toA, 4); sent[3] != windNode+`"eventType":"presentation","action":"start"}` {
		t.Fatalf("start to the renderer in the effect: %s", sent[3])
	}
	if sent := waitMessages(t, publisher, local, 2); sent[1] != windCommand("start", "[]") {
		t.Fatalf("start to the local renderer: %s", sent[1])
	}

	localID := store.rendererOf(t, "sim-1")
	manager.Receive(commandTopic(localID), commandOf("q1", "WindType", "stop"))
	if result := waitResult(t, publisher, localID, "q1"); result.Error != notActuated {
		t.Fatalf("C.6.16.3 on a renderer the effect runs on: %+v", result)
	}

	aborts := `{"nodeId":"wind","eventType":"presentation","transition":"aborts"}`
	manager.Receive(fromDevice(handleA), []byte(aborts))
	manager.Receive(effectTopic, []byte(`{"id":"wind","type":"WindType","action":"pause","properties":{}}`))
	if sent := waitMessages(t, publisher, local, 3); sent[2] != windCommand("pause", "[]") {
		t.Fatalf("pause to the local renderer: %s", sent[2])
	}
	settle(manager)
	if sent := publisher.on(toA); len(sent) != 4 {
		t.Fatalf("the renderer that aborted is still in the effect: %v", sent[4:])
	}

	store.addDevice("100.0", handleC, "sensory-effect", "WindType")
	manager.Receive(topics.RemoteEffectRegistry(), registry("registered", handleC, "100.0", true))
	sentC := waitMessages(t, publisher, toC, 5)
	entered := slices.DeleteFunc(slices.Clone(sentC), func(m string) bool { return strings.Contains(m, "capabilities") })
	want := []string{
		`{"nodeId":"wind","type":"WindType","appId":"app-1","properties":` +
			`[{"name":"intensityValue","value":"5"},{"name":"location","value":"NE"}]}`,
		windNode + `"eventType":"preparation","action":"start"}`,
		windNode + `"eventType":"presentation","action":"start"}`,
		windNode + `"eventType":"presentation","action":"pause"}`,
	}
	if !slices.Equal(entered, want) {
		t.Fatalf("the renderer that comes enters the paused effect: %v", entered)
	}

	set := `{"id":"wind","type":"WindType","action":"set","properties":{"location":"NE","intensityValue":"7"}}`
	manager.Receive(effectTopic, []byte(set))
	attribution := `{"nodeId":"wind","label":"intensityValue","appId":"app-1","eventType":"attribution",` +
		`"action":"start","value":"7"}`
	if sent := waitMessages(t, publisher, toC, 6); sent[5] != attribution {
		t.Fatalf("attribution of the property that changed: %s", sent[5])
	}
	if sent := waitMessages(t, publisher, local, 4); sent[3] != windCommand("set", `[{"name":"intensityValue","value":"7"}]`) {
		t.Fatalf("set to the local renderer: %s", sent[3])
	}

	manager.Receive(effectTopic, []byte(`{"id":"wind","type":"WindType","action":"abort","properties":{}}`))
	if sent := waitMessages(t, publisher, toC, 7); sent[6] != windNode+`"eventType":"presentation","action":"abort"}` {
		t.Fatalf("abort to the remote renderer: %s", sent[6])
	}
	if sent := waitMessages(t, publisher, local, 5); sent[4] != windCommand("stop", "[]") {
		t.Fatalf("a local renderer stops on the abort: %s", sent[4])
	}
	manager.Receive(fromDevice(handleC), []byte(aborts))
	rendererC := store.rendererOfHandle(t, handleC)
	waitFor(t, func() bool { return strings.Contains(store.renderer(t, rendererC)["capabilities"], stateStopped) })

	manager.Receive(commandTopic(localID), commandOf("q2", "WindType", "start"))
	if sent := waitMessages(t, publisher, local, 6); strings.Contains(sent[5], `"nodeId":"wind"`) {
		t.Fatalf("C.6.16.3 after the effect stopped: %s", sent[5])
	}
}

// Table A.45 and A.3.19: an absent location matches any; NCL 3D locations
// match term by term, "*" matching any; (inter)cardinal coordinates are
// taken as NCL 3D locations.
func TestLocationsMatch(t *testing.T) {
	cases := []struct {
		effect, renderer string
		match            bool
	}{
		{"", "left:top:front", true},
		{"left:top:front", "", true},
		{"left:*:front", "left:bottom:front", true},
		{"left:top:front", "right:top:front", false},
		{"NE", "right:middle:front", true},
		{"NE", "SW", false},
		{"N", "NW", true},
		{"center", "center", true},
		{"center", "left:top:front", false},
	}
	for _, c := range cases {
		if got := locationsMatch(c.effect, c.renderer); got != c.match {
			t.Errorf("locationsMatch(%q, %q) = %v, want %v", c.effect, c.renderer, got, c.match)
		}
	}
}

// Registers the device of the handle in 2.0, connected, with WindType at
// the location.
func connectRemote(t *testing.T, publisher *fakePublisher, store *fakeStore, manager *Manager, handle string,
	location string) {
	t.Helper()
	store.addDevice("2.0", handle, "sensory-effect", "WindType")
	manager.Receive(topics.RemoteEffectRegistry(), registry("registered", handle, "2.0", true))
	waitMessages(t, publisher, topics.RemoteEffectToDevice(handle), 1)
	report := `{"type":"WindType","capabilities":[{"name":"location","value":"` + location + `"}]}`
	manager.Receive(fromDevice(handle), []byte(report))
	settle(manager)
}

// Waits until the manager handled every message it got.
func settle(manager *Manager) {
	handled := make(chan struct{})
	manager.events <- func(context.Context) { close(handled) }
	<-handled
}

// The command of Table C.83 on the wind node to the local renderer.
func windCommand(action string, properties string) string {
	return `{"nodeId":"wind","effectType":"WindType","action":"` + action + `","properties":` + properties + `}`
}

func (s *fakeStore) rendererOfHandle(t *testing.T, handle string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for rendererID, fields := range s.renderers {
		if fields["handle"] == handle {
			return rendererID
		}
	}
	t.Fatalf("remote renderer %s not written", handle)
	return ""
}

func (s *fakeStore) rendererOf(t *testing.T, driverID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for rendererID, fields := range s.renderers {
		if fields["driverId"] == driverID {
			return rendererID
		}
	}
	t.Fatalf("local renderer %s not written", driverID)
	return ""
}
