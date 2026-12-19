package nclrdm

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type publication struct {
	topic    string
	payload  string
	retained bool
}

type fakePublisher struct {
	published []publication
}

func (p *fakePublisher) Publish(ctx context.Context, topic string, payload []byte) error {
	p.published = append(p.published, publication{topic, string(payload), true})
	return nil
}

func (p *fakePublisher) PublishEvent(ctx context.Context, topic string, payload []byte) error {
	p.published = append(p.published, publication{topic, string(payload), false})
	return nil
}

// The payloads published on the topic, in order.
func (p *fakePublisher) on(topic string) []string {
	payloads := []string{}
	for _, published := range p.published {
		if published.topic == topic {
			payloads = append(payloads, published.payload)
		}
	}
	return payloads
}

func (p *fakePublisher) last(t *testing.T, topic string) string {
	t.Helper()
	payloads := p.on(topic)
	if len(payloads) == 0 {
		t.Fatalf("nothing published on %s", topic)
	}
	return payloads[len(payloads)-1]
}

type fakeStore struct {
	devices map[string]storage.RemoteDevice
	app     *storage.App
}

func (s *fakeStore) CurrentAppRead(ctx context.Context) (storage.App, bool, error) {
	if s.app == nil {
		return storage.App{}, false, nil
	}
	return *s.app, true, nil
}

func (s *fakeStore) RemoteDevice(ctx context.Context, apiVersion string, handle string) (storage.RemoteDevice, bool, error) {
	device, found := s.devices[apiVersion+" "+handle]
	return device, found, nil
}

func (s *fakeStore) RemoteDeviceHandles(ctx context.Context, apiVersion string) ([]string, error) {
	handles := []string{}
	for key, device := range s.devices {
		if strings.HasPrefix(key, apiVersion+" ") {
			handles = append(handles, device.Handle)
		}
	}
	return handles, nil
}

const (
	class   = "vr"
	service = "svc"
	app     = "app"
)

var capabilityRequestPayload = `{"capabilities":[{"name":"screenSize"},{"name":"screenGraphicSize"}]}`

func newManager() (*Manager, *fakePublisher, *fakeStore) {
	publisher := &fakePublisher{}
	store := &fakeStore{devices: map[string]storage.RemoteDevice{}}
	return New(publisher, store), publisher, store
}

// Registers the device in the store and makes it available.
func available(m *Manager, store *fakeStore, apiVersion, handle, deviceID string, types ...string) {
	store.devices[apiVersion+" "+handle] = storage.RemoteDevice{Handle: handle, DeviceID: deviceID, DeviceClass: class,
		SupportedTypes: types, State: stateConnected}
	event := wireAvailability{EventType: eventAvailable, ClassID: class, DeviceID: deviceID, Handle: handle, APIVersion: apiVersion}
	m.handle(context.Background(), "aop/remote-devices/"+class+"/events", mustJSON(event))
}

func unavailable(m *Manager, apiVersion, handle, deviceID string) {
	event := wireAvailability{EventType: eventUnavailable, ClassID: class, DeviceID: deviceID, Handle: handle, APIVersion: apiVersion}
	m.handle(context.Background(), "aop/remote-devices/"+class+"/events", mustJSON(event))
}

func fromDevice(m *Manager, handle string, message string) {
	m.handle(context.Background(), "aop/remote-devices/"+class+"/"+handle+"/from-device", []byte(message))
}

// The lifecycle manager starts the NCL application.
func started(m *Manager, store *fakeStore) {
	store.app = &storage.App{ServiceContextID: service, AppID: app, AppType: nclAppType}
	state := wireApplicationState{ServiceContextID: service, AppID: app, State: stateStarted}
	m.handle(context.Background(), topics.ApplicationState(), mustJSON(state))
}

func inventory(m *Manager, nodes string) {
	m.handle(context.Background(), "aop/"+service+"/"+app+"/doc/nodes", []byte(nodes))
}

func mustJSON(v any) []byte {
	payload, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return payload
}

// A.3.20.3 and Table A.19: from the start of the NCL application, before
// its document, the list of each class follows the availability order,
// with the sizes the device informed; the end of the application clears
// it.
func TestTheListFollowsTheAvailableDevices(t *testing.T) {
	m, publisher, store := newManager()
	listTopic := topics.DocDevices(service, app, class)
	available(m, store, apiVersionV2, "h1", "h1", "image/png")
	if got := publisher.on(topics.RemoteDeviceToDevice(class, "h1")); len(got) != 1 || got[0] != capabilityRequestPayload {
		t.Fatalf("capability request in 2.0 (Table C.78): %v", got)
	}
	if len(publisher.on(listTopic)) != 0 {
		t.Fatal("list published with no NCL application")
	}

	started(m, store)
	if got, want := publisher.last(t, listTopic), `[{"id":"h1","supportedTypes":["image/png"]}]`; got != want {
		t.Fatalf("list at the start of the application = %s, want %s", got, want)
	}
	available(m, store, apiVersionV2, "h2", "h2")
	if got, want := publisher.last(t, listTopic), `[{"id":"h1","supportedTypes":["image/png"]},{"id":"h2","supportedTypes":[]}]`; got != want {
		t.Fatalf("list = %s, want %s", got, want)
	}

	fromDevice(m, "h2", `{"capabilities":[{"name":"screenSize","value":"1920,1080"},{"name":"screenGraphicSize","value":[1280,720]}]}`)
	want := `[{"id":"h1","supportedTypes":["image/png"]},` +
		`{"id":"h2","supportedTypes":[],"screenSize":"1920,1080","screenGraphicSize":"1280,720"}]`
	if got := publisher.last(t, listTopic); got != want {
		t.Fatalf("list with the capabilities (Table C.79) = %s, want %s", got, want)
	}

	unavailable(m, apiVersionV2, "h1", "h1")
	if got, want := publisher.last(t, listTopic), `[{"id":"h2","supportedTypes":[],"screenSize":"1920,1080","screenGraphicSize":"1280,720"}]`; got != want {
		t.Fatalf("list without the device that left = %s, want %s", got, want)
	}

	inventory(m, ``)
	if got := publisher.last(t, listTopic); got != "" {
		t.Fatalf("end of the application: list %q, want the empty publication", got)
	}
}

// Tables A.31 to A.34: the preparation start sends the node metadata, the
// other actions go as they are, the transitions of the device of the copy
// reach the engine with its id, and the actions in stand-by wait for the
// resumption.
func TestActionsAndTransitionsOfACopy(t *testing.T) {
	m, publisher, store := newManager()
	available(m, store, apiVersionV2, "h1", "h1", "image/png")
	available(m, store, apiVersionV2, "h2", "h2", "image/png")
	inventory(m, `[{"id":"b","type":"body"},{"id":"m","type":"media","mime":"image/png","src":"m.png","device":"vr"},`+
		`{"id":"mRD00","type":"media","mime":"image/png","src":"m.png","device":"vr(1)","deviceId":"h1"}]`)
	doc := "aop/" + service + "/" + app + "/doc/b/mRD00"
	m.handle(context.Background(), doc+"/width/attributionEvent/value", []byte(`"50%"`))
	m.handle(context.Background(), doc+"/src/attributionEvent/value", []byte(`"m.png"`))
	toDevice := topics.RemoteDeviceToDevice(class, "h1")
	before := len(publisher.on(toDevice))

	m.handle(context.Background(), doc+"/preparationEvent/actionNotification", []byte(`{"action":"start"}`))
	m.handle(context.Background(), doc+"/presentationEvent/actionNotification", []byte(`{"action":"start"}`))
	sent := publisher.on(toDevice)[before:]
	want := []string{
		`{"nodeId":"mRD00","nodeSrc":"m.png","appId":"app","type":"image/png","properties":[{"name":"width","value":"50%"}]}`,
		`{"nodeId":"mRD00","appId":"app","eventType":"presentation","action":"start"}`,
	}
	if len(sent) != 2 || sent[0] != want[0] || sent[1] != want[1] {
		t.Fatalf("to the device = %v, want %v", sent, want)
	}

	report := doc + "/presentationEvent/eventNotification"
	fromDevice(m, "h1", `{"nodeId":"mRD00","appId":"app","eventType":"presentation","transition":"starts"}`)
	fromDevice(m, "h2", `{"nodeId":"mRD00","appId":"app","eventType":"presentation","transition":"stops"}`)
	if got := publisher.on(report); len(got) != 1 || got[0] != `{"transition":"starts","device":"h1"}` {
		t.Fatalf("reports to the engine = %v, want only the one of the device of the copy", got)
	}

	fromDevice(m, "h1", `{"nodeId":"mRD00","appId":"app","eventType":"presentation","transition":"pauses"}`)
	m.handle(context.Background(), doc+"/presentationEvent/actionNotification", []byte(`{"action":"stop"}`))
	if len(publisher.on(toDevice)) != before+2 {
		t.Fatal("action sent to the device in stand-by")
	}
	m.handle(context.Background(), doc+"/width/attributionEvent/value", []byte(`"25%"`))
	fromDevice(m, "h1", `{"nodeId":"mRD00","appId":"app","eventType":"presentation","transition":"resumes"}`)
	sent = publisher.on(toDevice)[before+2:]
	want = []string{
		`{"nodeId":"mRD00","appId":"app","eventType":"presentation","action":"stop"}`,
		`{"nodeId":"mRD00","label":"width","appId":"app","eventType":"attribution","action":"start","value":"25%"}`,
	}
	if len(sent) != 2 || sent[0] != want[0] || sent[1] != want[1] {
		t.Fatalf("kept actions sent on resumption = %v, want %v", sent, want)
	}
}

// 100.0: the capabilities are asked in the session of the application,
// and a device whose session ends leaves the lists of the application.
func TestSessionOfTheApplicationIn100(t *testing.T) {
	m, publisher, store := newManager()
	listTopic := topics.DocDevices(service, app, class)
	available(m, store, apiVersionV100, "h1", "d1", "image/png")
	toDevice := topics.RemoteDeviceToDevice(class, "h1")
	if len(publisher.on(toDevice)) != 0 {
		t.Fatal("capability request in 100.0 with no application")
	}
	started(m, store)
	if got := publisher.on(toDevice); len(got) != 1 || got[0] != capabilityRequestPayload {
		t.Fatalf("capability request in the session of the application: %v", got)
	}
	if got := publisher.last(t, listTopic); got != `[{"id":"d1","supportedTypes":["image/png"]}]` {
		t.Fatalf("list with the deviceId = %s", got)
	}
	inventory(m, `[{"id":"b","type":"body"},{"id":"m","type":"media","mime":"image/png","device":"vr"}]`)
	if len(publisher.on(toDevice)) != 1 {
		t.Fatal("capabilities asked again in the same session")
	}
	fromDevice(m, "h1", `{"event":"sessionEnded","reason":"closedByDevice"}`)
	if got := publisher.last(t, listTopic); got != `[]` {
		t.Fatalf("list after the end of the session = %s, want empty", got)
	}
}

// The devices of the sensory-effect class are left to
// aop-sensory-effect-manager.
func TestTheSensoryEffectClassIsLeftOut(t *testing.T) {
	m, publisher, store := newManager()
	started(m, store)
	m.handle(context.Background(), "aop/remote-devices/sensory-effect/events",
		mustJSON(wireAvailability{EventType: eventAvailable, ClassID: "sensory-effect", DeviceID: "x", Handle: "x", APIVersion: apiVersionV2}))
	if len(publisher.published) != 0 {
		t.Fatalf("published for the sensory-effect class: %v", publisher.published)
	}
}

// The registrations already stored at the start leave out the
// sensory-effect class too.
func TestTheStoredSensoryEffectRegistrationsAreLeftOut(t *testing.T) {
	m, publisher, store := newManager()
	for _, apiVersion := range []string{apiVersionV2, apiVersionV100} {
		store.devices[apiVersion+" x"] = storage.RemoteDevice{Handle: "x", DeviceID: "x",
			DeviceClass: "sensory-effect", SupportedTypes: []string{"WindType"}, State: stateConnected}
	}
	m.loadDevices(context.Background())
	started(m, store)
	if len(publisher.published) != 0 {
		t.Fatalf("published for the sensory-effect class: %v", publisher.published)
	}
}
