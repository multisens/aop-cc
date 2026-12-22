package privatebase

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/cache"
	"github.com/multisens/aop-cc/internal/proxy"
	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type fakePublisher struct {
	messages []string
}

type fakeStore struct {
	bases     map[string]map[string]storage.PrivateBase
	persisted []string
	running   *storage.App
	documents map[string]storage.BaseDocument
}

type fakeCache struct {
	states map[string]cache.State
}

type fakeReader map[string]string

var testOrigins = proxy.Origins{AppsDomain: "apps.localhost", PublicPort: 8080}

type fixture struct {
	files     fakeReader
	manager   *Manager
	publisher *fakePublisher
	store     *fakeStore
	cache     *fakeCache
	clock     time.Time
}

const (
	serviceID = 1002
	otherID   = 1003
	scid      = "urn:tv30:service:1002"
	otherScid = "urn:tv30:service:1003"
	appA      = "urn:tv30:app:a"
	appB      = "urn:tv30:app:b"
	contextA  = "urn:tv30:ctx:a"
	contextB  = "urn:tv30:ctx:b"
)

var t0 = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func (p *fakePublisher) PublishEvent(ctx context.Context, topic string, payload []byte) error {
	if topic != topics.PrivateBases() {
		p.messages = append(p.messages, topic+" "+string(payload))
	}
	return nil
}

func (s *fakeStore) PrivateBasesWrite(ctx context.Context, contextID string,
	bases map[string]storage.PrivateBase) error {
	s.bases[contextID] = bases
	return nil
}

func (s *fakeStore) PrivateBases(ctx context.Context, contextID string) (map[string]storage.PrivateBase, error) {
	return s.bases[contextID], nil
}

func (s *fakeStore) PrivateBaseContexts(ctx context.Context) ([]string, error) {
	contexts := []string{}
	for contextID := range s.bases {
		contexts = append(contexts, contextID)
	}
	return contexts, nil
}

func (s *fakeStore) PrivateBasePersist(ctx context.Context, appContextID string) error {
	s.persisted = append(s.persisted, appContextID)
	return nil
}

func (s *fakeStore) PersistedContexts(ctx context.Context) ([]string, error) {
	return s.persisted, nil
}

func (s *fakeStore) PrivateBaseDocumentsRemove(ctx context.Context, appContextID string) error {
	for key := range s.documents {
		if strings.HasPrefix(key, appContextID+" ") {
			delete(s.documents, key)
		}
	}
	return nil
}

func (s *fakeStore) PrivateBaseDocumentRemove(ctx context.Context, appContextID string, name string) error {
	delete(s.documents, appContextID+" "+name)
	return nil
}

func (s *fakeStore) PrivateBaseDocuments(ctx context.Context, appContextID string) (map[string]storage.BaseDocument,
	error) {
	documents := map[string]storage.BaseDocument{}
	for key, document := range s.documents {
		if name, found := strings.CutPrefix(key, appContextID+" "); found {
			documents[name] = document
		}
	}
	return documents, nil
}

func (s *fakeStore) PrivateBaseDocumentWrite(ctx context.Context, appContextID string, appID string,
	document storage.BaseDocument, now time.Time, quota storage.Quota) (bool, storage.Evicted, error) {
	s.documents[appContextID+" "+appID] = document
	return true, storage.Evicted{}, nil
}

func (s *fakeStore) PrivateBaseDocument(ctx context.Context, appContextID string, appID string) (storage.BaseDocument,
	bool, error) {
	document, found := s.documents[appContextID+" "+appID]
	return document, found, nil
}

func (s *fakeStore) CurrentAppRead(ctx context.Context) (storage.App, bool, error) {
	if s.running == nil {
		return storage.App{}, false, nil
	}
	return *s.running, true, nil
}

func (c *fakeCache) State(ctx context.Context, appContextID string) (cache.State, error) {
	return c.states[appContextID], nil
}

// Two services, the first one tuned, with the applications A and B.
func newTuned(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		files:     fakeReader{},
		publisher: &fakePublisher{},
		store:     &fakeStore{bases: map[string]map[string]storage.PrivateBase{}, documents: map[string]storage.BaseDocument{}},
		cache:     &fakeCache{states: map[string]cache.State{}},
		clock:     t0,
	}
	f.manager = New(f.publisher, f.store, f.cache, f.files, testOrigins, storage.Quota{}, func() time.Time { return f.clock })
	slt := fmt.Sprintf(`{"Service":[{"serviceId":%d,"globalServiceId":"%s"},{"serviceId":%d,"globalServiceId":"%s"}]}`,
		serviceID, scid, otherID, otherScid)
	f.manager.Receive(topics.LLS(10, topics.SLT), []byte(slt))
	f.bald(serviceID, entry(appA, contextA, "AUTOSTART"), entry(appB, contextB, "PRESENT"))
	f.tune(serviceID)
	return f
}

func entry(appID string, contextID string, code string) string {
	return fmt.Sprintf(`{"appId":"%s","appContextId":"%s","appName":"N","controlCode":"%s","bcastEntryPointUrl":"main.ncl"}`,
		appID, contextID, code)
}

func (f *fixture) step() {
	f.manager.mu.Lock()
	defer f.manager.mu.Unlock()
	f.manager.apply(context.Background())
}

func (f *fixture) tune(id int) {
	f.manager.Receive(topics.Tuned(), []byte(fmt.Sprintf(`{"serviceId":%d}`, id)))
	f.step()
}

func (f *fixture) bald(id int, entries ...string) {
	topic, _ := topics.SLS(id, topics.BALD)
	f.manager.Receive(topic, []byte(`{"EntryPackage":[`+strings.Join(entries, ",")+`]}`))
	f.step()
}

// A command due now; gives what it published.
func (f *fixture) command(text string) []string {
	return f.commandAt(text, 10, 10)
}

func (f *fixture) commandAt(text string, eventTime float64, currentTime float64) []string {
	f.publisher.messages = nil
	payload, _ := json.Marshal(map[string]any{"eventTime": eventTime, "currentTime": currentTime, "data": text})
	f.manager.Receive(topics.EditingEvent(), payload)
	f.step()
	return f.publisher.messages
}

func (f *fixture) run(appID string) {
	f.store.running = &storage.App{ServiceContextID: scid, AppID: appID, AppType: "TV30-Ginga-NCL"}
}

func (f *fixture) state(baseID string) string {
	return f.store.bases[scid][baseID].State
}

func (f *fixture) apps(contextID string, baseID string) []string {
	ids := []string{}
	for _, app := range f.store.bases[contextID][baseID].Applications {
		ids = append(ids, app.AppID)
	}
	return ids
}

func request(topic string, appID string) string {
	return fmt.Sprintf(`%s {"serviceContextId":"%s","appId":"%s"}`, topic, scid, appID)
}

func TestParse(t *testing.T) {
	command, err := Parse(` addNode (b, d, null, <context id="c"><media id="m" src="a,b(1).png"/></context>, "x.png, y.png") `)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"baseId": "b", "documentId": "d", "compositeId": "",
		"xmlNode": `<context id="c"><media id="m" src="a,b(1).png"/></context>`, "URIList": "x.png, y.png"}
	if fmt.Sprint(command.Arguments) != fmt.Sprint(want) {
		t.Fatalf("arguments %v", command.Arguments)
	}
	command, err = Parse("setPropertyValue(b, d, n, color, rgb(1, 2, 3))")
	if err != nil || command.Arguments["value"] != "rgb(1, 2, 3)" {
		t.Fatalf("%v %v", command, err)
	}
	for _, text := range []string{"", "openBase", "openBase b)", "openBase ()", "other (b)", "activateBase (b, c)",
		`addDocument (b, "x)`, "addLink (b, d, c, <link>)", `addDocument (b, "x" y)`} {
		if _, err := Parse(text); err == nil {
			t.Errorf("%q accepted", text)
		}
	}
}

// A.3.22.2, Table A.38, and A.3.5: a document outside the BALD is content for
// the application that runs, or for the next one.
func TestAddedDocumentIsAFileOfTheApplication(t *testing.T) {
	const uri = "result.ncl"
	files := func(f *fixture, baseID string) []storage.PrivateFile {
		apps := f.store.bases[scid][baseID].Applications
		if len(apps) != 1 {
			t.Fatalf("base %s has %d applications", baseID, len(apps))
		}
		return apps[0].Files
	}
	want := []storage.PrivateFile{{URI: uri}}
	for _, baseID := range []string{scid, contextA} {
		f := newTuned(t)
		f.run(appA)
		if sent := f.command(fmt.Sprintf(`addDocument (%s, "%s")`, baseID, uri)); slices.ContainsFunc(sent, isRequest) {
			t.Errorf("addDocument asked for %v", sent)
		}
		if got := files(f, contextA); !slices.Equal(got, want) {
			t.Errorf("%s: files %v", baseID, got)
		}
		if got := files(f, contextB); len(got) != 0 {
			t.Errorf("%s: the application that does not run has %v", baseID, got)
		}
		f.store.running = nil
		if sent := f.command(fmt.Sprintf(`startDocument (%s, result, null, 0)`, baseID)); slices.ContainsFunc(sent, isRequest) {
			t.Errorf("startDocument of the added document asked for %v", sent)
		}
		f.command(fmt.Sprintf("removeApplication (%s, %s)", baseID, appA))
		f.command(fmt.Sprintf(`addApplication (%s, "main.ncl", %s, null, null)`, baseID, appA))
		if got := files(f, contextA); len(got) != 0 {
			t.Errorf("%s: files %v after the application was removed", baseID, got)
		}
	}
	f := newTuned(t)
	f.command(fmt.Sprintf(`addDocument (%s, "%s")`, contextB, uri))
	f.run(appA)
	f.step()
	if len(files(f, contextA)) != 0 || len(files(f, contextB)) != 0 {
		t.Error("the document of base B is a file before its application runs")
	}
	f.run(appB)
	f.step()
	if got := files(f, contextB); !slices.Equal(got, want) {
		t.Errorf("files %v once the application runs", got)
	}
}

func (f fakeReader) Read(ctx context.Context, url string) ([]byte, error) {
	body, found := f[url]
	if !found {
		return nil, fmt.Errorf("GET %s: 404", url)
	}
	return []byte(body), nil
}

// A.3.22.2, Table A.38: removeDocument removes the document it names, and
// the application only by its entry point.
func TestDocumentIsKnownByTheIdOfItsNcl(t *testing.T) {
	const comment = `<?xml version="1.0" encoding="UTF-8"?><!-- c -->`
	broadcast := func(f *fixture) {
		origin := testOrigins.ContextOrigin(contextA)
		f.files[origin+"/main.ncl"] = comment + `<ncl id="poll"><body id="b"/></ncl>`
		f.files[origin+"/result.ncl"] = comment + `<ncl id="result"/>`
	}
	broadband := func(f *fixture) {
		f.bald(serviceID, fmt.Sprintf(`{"appId":"%s","appContextId":"%s","bbandEntryPointUrl":"https://tv.example/a/main.ncl"}`,
			appA, contextA))
		origin := testOrigins.BroadbandOrigin(contextA)
		f.files[origin+"/a/main.ncl"] = `<ncl id="poll"/>`
		f.files[origin+"/a/result.ncl"] = `<ncl id="result"/>`
	}
	end := request(topics.EndRequest(), appA)
	for name, deliver := range map[string]func(*fixture){"broadcast": broadcast, "broadband": broadband} {
		for _, baseID := range []string{scid, contextA} {
			f := newTuned(t)
			deliver(f)
			f.run(appA)
			f.command(fmt.Sprintf(`addDocument (%s, "result.ncl")`, baseID))
			files := func() int { return len(f.store.bases[scid][contextA].Applications[0].Files) }
			for _, text := range []string{"removeDocument (%s, other)", "stopDocument (%s, other)", "stopDocument (%s, result)",
				"saveDocument (%s, other, null)"} {
				if got := f.command(fmt.Sprintf(text, baseID)); len(got) != 0 || files() != 1 {
					t.Errorf("%s: "+text+" published %v, %d files", name, baseID, got, files())
				}
			}
			f.command(fmt.Sprintf("removeDocument (%s, result)", baseID))
			if files() != 0 {
				t.Errorf("%s: the document is in base %s after its removal", name, baseID)
			}
			if got := f.command(fmt.Sprintf("stopDocument (%s, poll)", baseID)); !slices.Equal(got, []string{end}) {
				t.Errorf("%s: stopDocument published %v", name, got)
			}
			f.command(fmt.Sprintf("removeDocument (%s, poll)", baseID))
			if apps := f.apps(scid, contextA); len(apps) != 0 {
				t.Errorf("%s: applications %v after the removal of the entry point", name, apps)
			}
		}
	}
}

// A.3.22.2, Table A.38: saveDocument stops the document and keeps it alone,
// with files of the application missing.
func TestSavedDocumentStaysWhenTheBaseCloses(t *testing.T) {
	f := newTuned(t)
	origin := testOrigins.ContextOrigin(contextA)
	f.files[origin+"/main.ncl"] = `<ncl id="poll"/>`
	f.files[origin+"/result.ncl"] = `<ncl id="result"/>`
	f.files[origin+"/other.ncl"] = `<ncl id="other"/>`
	f.run(appA)
	f.command(fmt.Sprintf(`addDocument (%s, "result.ncl, other.ncl")`, scid))
	if got := f.command(fmt.Sprintf("saveDocument (%s, result)", scid)); len(got) != 0 {
		t.Fatalf("saving a content published %v", got)
	}
	edited := `{"command":"addNode","outcome":"applied","document":"<ncl id=\"poll\"><body/></ncl>"}`
	f.manager.Receive("aop/"+scid+"/"+appA+"/doc/edit/result", []byte(edited))
	end := request(topics.EndRequest(), appA)
	if got := f.command(fmt.Sprintf("saveDocument (%s, poll)", scid)); !slices.Equal(got, []string{end}) {
		t.Fatalf("saveDocument published %v", got)
	}
	if len(f.store.persisted) != 0 {
		t.Fatalf("applications persisted: %v", f.store.persisted)
	}
	f.tune(otherID)
	main, content := f.store.documents[contextA+" "+appA], f.store.documents[contextA+" result.ncl"]
	if len(f.store.documents) != 2 || main.Document != `<ncl id="poll"><body/></ncl>` || !content.Content {
		t.Fatalf("documents after closing: %v", f.store.documents)
	}
	f.tune(serviceID)
	f.run(appA)
	f.step()
	uris := []string{}
	for _, app := range f.store.bases[scid][contextA].Applications {
		for _, file := range app.Files {
			uris = append(uris, file.URI)
		}
	}
	if !slices.Equal(uris, []string{"result.ncl"}) {
		t.Fatalf("files after reopening: %v", uris)
	}
	f.command(fmt.Sprintf("removeDocument (%s, result)", scid))
	if _, isKept := f.store.documents[contextA+" result.ncl"]; isKept {
		t.Fatal("saved document kept after its removal")
	}
}

func isRequest(message string) bool {
	return strings.HasPrefix(message, topics.StartRequest()) || strings.HasPrefix(message, topics.EndRequest())
}

// A file that only an added document needs does not hold the start of a
// stored application.
func TestAddedDocumentIsNoMinimumResource(t *testing.T) {
	f := newTuned(t)
	f.cache.states[contextA] = cache.State{Complete: true, Files: []string{"main.ncl"}}
	f.bald(serviceID, entry(appA, contextA, "STORED_AUTOSTART"))
	f.run(appA)
	f.command(fmt.Sprintf(`addDocument (%s, "result.ncl")`, contextA))
	app := f.store.bases[scid][contextA].Applications[0]
	if len(app.Files) != 2 || !slices.Equal(app.MinResources, []string{"main.ncl"}) || !app.Completion {
		t.Errorf("%+v", app)
	}
}

func TestTuningOpensTheBasesAndLeavingClosesThem(t *testing.T) {
	f := newTuned(t)
	f.cache.states[contextA] = cache.State{Files: []string{"main.ncl"}, Missing: []string{"a.png"}}
	f.manager.CacheChanged()
	f.step()
	if f.state(scid) != stateActive || f.state(contextA) != stateOpen || f.state(contextB) != stateOpen {
		t.Fatalf("bases %+v", f.store.bases[scid])
	}
	want := []storage.PrivateFile{{URI: "a.png"}, {URI: "main.ncl", Completion: 1}}
	app := f.store.bases[scid][contextA].Applications[0]
	if !slices.Equal(app.Files, want) || app.Completion || app.Persistent || app.EntryPoint != "main.ncl" {
		t.Fatalf("application %+v", app)
	}
	f.store.documents[contextA+" "+appA] = storage.BaseDocument{Document: "<ncl/>"}
	f.tune(otherID)
	if f.state(scid) != stateClosed || f.state(contextA) != stateClosed || len(f.apps(scid, contextA)) != 0 {
		t.Fatalf("bases %+v", f.store.bases[scid])
	}
	if f.store.bases[otherScid][otherScid].State != stateActive {
		t.Fatalf("bases %+v", f.store.bases[otherScid])
	}
	if len(f.store.documents) != 0 {
		t.Fatalf("edited documents kept: %v", f.store.documents)
	}
}

func TestStoredApplicationIsPersistedWhenComplete(t *testing.T) {
	f := newTuned(t)
	f.cache.states[contextA] = cache.State{Files: []string{"main.ncl"}, Missing: []string{"a.png"}}
	f.bald(serviceID, entry(appA, contextA, "STORED_PRESENT"))
	if len(f.store.persisted) != 0 {
		t.Fatalf("persisted incomplete: %v", f.store.persisted)
	}
	f.cache.states[contextA] = cache.State{Complete: true, Files: []string{"a.png", "main.ncl"}}
	f.step()
	base := f.store.bases[scid][contextA]
	if !base.Persistent || !base.Applications[0].Persistent || len(base.Applications[0].MinResources) != 2 {
		t.Fatalf("base %+v", base)
	}
	f.tune(otherID)
	if !slices.Equal(f.apps(scid, contextA), []string{appA}) || f.state(contextA) != stateClosed {
		t.Fatalf("persisted application not kept: %+v", f.store.bases[scid])
	}
	f.store.persisted = nil
	f.step()
	if len(f.apps(scid, contextA)) != 0 {
		t.Fatalf("evicted application kept: %+v", f.store.bases[scid])
	}
}

func TestBasesOfAPreviousRunAreClosed(t *testing.T) {
	store := &fakeStore{bases: map[string]map[string]storage.PrivateBase{scid: {
		scid:     {State: stateActive, Applications: []storage.PrivateApplication{}},
		contextA: {State: stateOpen, Applications: []storage.PrivateApplication{{AppID: appA, EntryPoint: "x", Persistent: true}}},
		contextB: {State: stateOpen, Applications: []storage.PrivateApplication{{AppID: appB, EntryPoint: "x"}}},
	}}, persisted: []string{contextA}}
	f := &fixture{publisher: &fakePublisher{}, store: store, cache: &fakeCache{}, clock: t0}
	f.manager = New(f.publisher, store, f.cache, f.files, testOrigins, storage.Quota{}, func() time.Time { return f.clock })
	f.manager.load(context.Background())
	f.step()
	if f.state(scid) != stateClosed || f.state(contextA) != stateClosed || f.state(contextB) != "" {
		t.Fatalf("bases %+v", store.bases[scid])
	}
}

func TestBaseCommands(t *testing.T) {
	f := newTuned(t)
	expect := func(text string, defaultState string, nestedState string) {
		t.Helper()
		f.command(text)
		if f.state(scid) != defaultState || f.state(contextA) != nestedState {
			t.Fatalf("%s: default %q, nested %q", text, f.state(scid), f.state(contextA))
		}
	}
	expect("activateBase ("+contextA+")", stateInactive, stateActive)
	expect("closeBase ("+contextA+")", stateInactive, stateActive)
	expect("deactivateBase ("+contextA+")", stateInactive, stateInactive)
	expect("removeBase ("+contextA+")", stateInactive, stateInactive)
	expect("closeBase ("+contextA+")", stateInactive, stateClosed)
	if len(f.apps(scid, contextA)) != 0 {
		t.Fatalf("applications of a closed base %v", f.apps(scid, contextA))
	}
	expect("activateBase ("+contextA+")", stateInactive, stateClosed)
	expect("openBase ("+contextA+", extMem)", stateInactive, stateClosed)
	expect("openBase ("+contextA+", null)", stateInactive, stateOpen)
	expect("activateBase ("+scid+")", stateActive, stateOpen)
	expect("deactivateBase ("+contextA+")", stateActive, stateInactive)
	expect("closeBase ("+contextA+")", stateActive, stateClosed)
	expect("removeBase ("+contextA+")", stateActive, "")
	expect("openBase ("+contextA+", null)", stateActive, stateOpen)
}

func TestCommandDoesNotReachTheBaseOfAnotherService(t *testing.T) {
	f := newTuned(t)
	f.bald(otherID, entry("urn:tv30:app:z", "urn:tv30:ctx:z", "STORED_PRESENT"))
	f.run(appA)
	before := fmt.Sprint(f.store.bases)
	for _, text := range []string{"activateBase (" + otherScid + ")", "openBase (urn:tv30:ctx:z)",
		"stopDocument (" + otherScid + ", " + appA + ")", "removeApplication (" + scid + ", urn:tv30:app:z)",
		"setPropertyValue (urn:tv30:ctx:z, d, n, p, v)"} {
		if got := f.command(text); len(got) != 0 {
			t.Errorf("%s published %v", text, got)
		}
	}
	if fmt.Sprint(f.store.bases) != before {
		t.Fatalf("bases changed: %v", f.store.bases)
	}
}

func TestApplicationCommands(t *testing.T) {
	f := newTuned(t)
	expect := func(text string, want ...string) {
		t.Helper()
		if got := f.command(text); !slices.Equal(got, want) {
			t.Fatalf("%s published %v", text, got)
		}
	}
	change := func(kind string, stored bool) string {
		return fmt.Sprintf(`%s {"serviceContextId":"%s","appId":"%s","change":"%s","stored":%t}`,
			topics.PrivateBaseApplication(), scid, appA, kind, stored)
	}
	expect("startDocument ("+scid+", "+appA+", null, 0)", request(topics.StartRequest(), appA))
	expect("stopDocument (" + scid + ", " + appA + ")")
	f.run(appA)
	expect("stopDocument ("+contextA+", "+appA+")", request(topics.EndRequest(), appA))
	expect("stopDocument (" + contextB + ", " + appA + ")")
	expect("removeApplication ("+scid+", "+appA+")", change("removed", false))
	if len(f.apps(scid, contextA)) != 0 {
		t.Fatalf("application not removed: %v", f.apps(scid, contextA))
	}
	expect(`addApplication (`+contextA+`, "app.pkg", `+appA+`, "all", "all")`, change("added", true))
	expect("saveApplication (" + scid + ", " + appA + ", null)")
	if len(f.store.persisted) != 0 {
		t.Fatalf("persisted incomplete: %v", f.store.persisted)
	}
	f.cache.states[contextB] = cache.State{Complete: true, Files: []string{"main.ncl"}}
	f.step()
	expect("saveApplication (" + scid + ", " + appB + ", null)")
	if !slices.Equal(f.store.persisted, []string{contextB}) {
		t.Fatalf("persisted %v", f.store.persisted)
	}
}

func TestEditingOfTheRunningDocument(t *testing.T) {
	f := newTuned(t)
	set := "setPropertyValue (" + scid + ", doc, caption, fontColor, white)"
	if got := f.command(set); len(got) != 0 {
		t.Fatalf("published without application: %v", got)
	}
	f.run(appA)
	want := topics.DocEdit(scid, appA) +
		` {"command":"setPropertyValue","documentId":"doc","nodeId":"caption","propertyId":"fontColor","value":"white"}`
	if got := f.command(set); !slices.Equal(got, []string{want}) {
		t.Fatalf("published %v", got)
	}
	f.command("deactivateBase (" + scid + ")")
	if got := f.command("pauseDocument (" + scid + ", doc)"); len(got) != 0 {
		t.Fatalf("published in an inactive base: %v", got)
	}
}

func TestCommandWaitsForItsInstantAndIsDroppedWithTheService(t *testing.T) {
	f := newTuned(t)
	start := "startDocument (" + scid + ", " + appA + ", null, 0)"
	if got := f.commandAt(start, 12.5, 10); len(got) != 0 {
		t.Fatalf("executed early: %v", got)
	}
	f.clock = t0.Add(2 * time.Second)
	f.step()
	if len(f.publisher.messages) != 0 {
		t.Fatalf("executed early: %v", f.publisher.messages)
	}
	f.clock = t0.Add(2500 * time.Millisecond)
	f.step()
	if len(f.publisher.messages) != 1 {
		t.Fatalf("not executed: %v", f.publisher.messages)
	}
	f.commandAt(start, 20, 10)
	f.tune(otherID)
	f.clock = t0.Add(time.Hour)
	f.step()
	if len(f.publisher.messages) != 0 {
		t.Fatalf("executed after the service was left: %v", f.publisher.messages)
	}
}

func TestStartTimeAndInterface(t *testing.T) {
	f := newTuned(t)
	at := t0.Add(5 * time.Second).Format(time.RFC3339)
	text := "startDocument (" + scid + ", " + appA + ", p1, " + at + "[America/Sao_Paulo])"
	if got := f.command(text); len(got) != 0 {
		t.Fatalf("started early: %v", got)
	}
	f.clock = t0.Add(5 * time.Second)
	f.step()
	if !slices.Equal(f.publisher.messages, []string{request(topics.StartRequest(), appA)}) {
		t.Fatalf("published %v", f.publisher.messages)
	}
	f.publisher.messages = nil
	nodes := "aop/" + scid + "/" + appA + "/doc/nodes"
	f.manager.Receive(nodes, []byte(`[]`))
	f.manager.Receive(nodes, []byte(`[]`))
	edit := topics.DocEdit(scid, appA)
	want := []string{edit + ` {"command":"stopDocument"}`,
		edit + ` {"command":"startDocument","interfaceId":"p1"}`}
	if !slices.Equal(f.publisher.messages, want) {
		t.Fatalf("published %v", f.publisher.messages)
	}
}

func TestPastStartTimeReachesTheFormatter(t *testing.T) {
	past := t0.Add(-30 * time.Second).Format(time.RFC3339)
	restart := func(parameters string) []string {
		edit := topics.DocEdit(scid, appA)
		return []string{edit + ` {"command":"stopDocument"}`,
			edit + ` {"command":"startDocument",` + parameters + `}`}
	}
	cases := []struct {
		name, arguments string
		want            []string
	}{
		{"past", ", , " + past, restart(`"startTime":"` + past + `"`)},
		{"past and interface", ", p1, " + past, restart(`"interfaceId":"p1","startTime":"` + past + `"`)},
		{"zero", ", , 0", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newTuned(t)
			got := f.command("startDocument (" + scid + ", " + appA + c.arguments + ")")
			if !slices.Equal(got, []string{request(topics.StartRequest(), appA)}) {
				t.Fatalf("published %v", got)
			}
			f.publisher.messages = nil
			f.manager.Receive("aop/"+scid+"/"+appA+"/doc/nodes", []byte(`[]`))
			if !slices.Equal(f.publisher.messages, c.want) {
				t.Fatalf("published %v, want %v", f.publisher.messages, c.want)
			}
		})
	}
}

func TestEditedDocumentIsKeptUntilTheOriginalChanges(t *testing.T) {
	f := newTuned(t)
	available := func(location string, version string) {
		event := fmt.Sprintf(`{"contentLocation":"%s","lastModified":"%s"}`, location, version)
		f.manager.Receive(topics.Object(serviceID, topics.ObjectAvailable), []byte(event))
	}
	answer := func(service string, document string) {
		result := fmt.Sprintf(`{"command":"addNode","outcome":"applied","document":"%s"}`, document)
		f.manager.Receive("aop/"+service+"/"+appA+"/doc/edit/result", []byte(result))
	}
	key := contextA + " " + appA
	available("main.ncl", "2026-01-01T00:00:00Z")
	answer(scid, "<ncl/>")
	answer(scid, "")
	answer(otherScid, "<other/>")
	if f.store.documents[key].Document != "<ncl/>" || len(f.store.documents) != 1 {
		t.Fatalf("documents %v", f.store.documents)
	}
	available("main.ncl", "2026-01-01T00:00:00Z")
	available("a.png", "2026-02-01T00:00:00Z")
	if len(f.store.documents) != 1 {
		t.Fatalf("documents %v", f.store.documents)
	}
	available("main.ncl", "2026-02-01T00:00:00Z")
	if len(f.store.documents) != 0 {
		t.Fatalf("documents %v", f.store.documents)
	}
	answer(scid, "<ncl/>")
	f.command("removeApplication (" + scid + ", " + appA + ")")
	if len(f.store.documents) != 0 {
		t.Fatalf("documents %v", f.store.documents)
	}
}

func TestNewBaldUndoesWhatTheCommandsAskedToStore(t *testing.T) {
	f := newTuned(t)
	f.command(`addApplication (` + contextA + `, "app.pkg", ` + appA + `, "main.ncl", "all")`)
	minResources := func() []string {
		return f.store.bases[scid][contextA].Applications[0].MinResources
	}
	if got := minResources(); !slices.Equal(got, []string{"main.ncl"}) {
		t.Fatalf("minResources %v", got)
	}
	f.bald(serviceID, entry(appA, contextA, "AUTOSTART"))
	f.step()
	if got := minResources(); len(got) != 0 {
		t.Fatalf("minResources after a new BALD: %v", got)
	}
}

func TestActivatingTheDefaultBaseMakesTheNestedOnesEligible(t *testing.T) {
	f := newTuned(t)
	start := "startDocument (" + scid + ", " + appA + ", null, 0)"
	expect := func(text string, defaultState string, nestedState string) {
		t.Helper()
		f.command(text)
		if f.state(scid) != defaultState || f.state(contextA) != nestedState {
			t.Fatalf("%s: default %q, nested %q", text, f.state(scid), f.state(contextA))
		}
	}
	expect("activateBase ("+contextA+")", stateInactive, stateActive)
	expect("activateBase ("+scid+")", stateActive, stateOpen)
	if got := f.command(start); !slices.Equal(got, []string{request(topics.StartRequest(), appA)}) {
		t.Fatalf("published %v", got)
	}
	expect("deactivateBase ("+contextA+")", stateActive, stateInactive)
	if got := f.command(start); len(got) != 0 {
		t.Fatalf("started in an inactive base: %v", got)
	}
	expect("activateBase ("+scid+")", stateActive, stateOpen)
	expect("closeBase ("+contextA+")", stateActive, stateOpen)
	expect("deactivateBase ("+contextA+")", stateActive, stateInactive)
	expect("closeBase ("+contextA+")", stateActive, stateClosed)
	expect("activateBase ("+scid+")", stateActive, stateClosed)
}

func TestTheDefaultBaseClosesWithTheNestedOnesOnceDeactivated(t *testing.T) {
	f := newTuned(t)
	f.command("closeBase (" + scid + ")")
	if f.state(scid) != stateActive || f.state(contextA) != stateOpen {
		t.Fatalf("closed active: %+v", f.store.bases[scid])
	}
	f.command("deactivateBase (" + scid + ")")
	f.command("closeBase (" + scid + ")")
	if f.state(scid) != stateClosed || f.state(contextA) != stateClosed {
		t.Fatalf("not closed: %+v", f.store.bases[scid])
	}
}
