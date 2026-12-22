package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/origin"
	"github.com/multisens/aop-cc/internal/storage"
)

// The emission side served by an httptest server that counts requests, a
// clock set by the test and a publisher of events that records.

type fakeOrigin struct {
	mu       sync.Mutex
	status   int
	requests map[string]int
}

type fakeEvents struct {
	mu       sync.Mutex
	messages []recordedEvent
}

type recordedEvent struct {
	topic   string
	payload map[string]any
}

type fixture struct {
	origin *fakeOrigin
	events *fakeEvents
	url    string
	proxy  *Proxy
	cache  *fakeCache
	// Edited documents by appContextId + " " + appId.
	documents fakeDocuments
	instant   time.Time
}

type fakeDocuments map[string]string

// Files by appContextId + " " + location.
type fakeCache struct {
	files map[string]storage.CachedFile
}

const (
	slsType     = `multipart/related; type="application/json"; boundary=sls`
	slsBody     = "--sls\r\nContent-Type: application/json\r\nContent-Location: envelope\r\n\r\n{\"item\":[]}\r\n--sls--\r\n"
	packageType = `multipart/related; type="text/html"; boundary=pkg`
	packageBody = "--pkg\r\nContent-Type: text/html\r\nContent-Location: index.html\r\n\r\n<p>pacote</p>\r\n" +
		"--pkg\r\nContent-Type: text/javascript\r\nContent-Location: app.js\r\n\r\nrun();\r\n" +
		"--pkg\r\nContent-Type: text/plain\r\nContent-Location: /absolute.txt\r\n\r\nx\r\n--pkg--\r\n"
	signalingMs = 3000
	serviceID   = 1002
	contextA    = "urn:sbtvd:app:1002:a"
	contextB    = "urn:sbtvd:app:1002:b"
	appsDomain  = "apps.localhost"
	publicPort  = 8081
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// tsi 10: app.pkg and aviso.txt of context A, 10 s, 120 s to expire;
// tsi 13: marca.txt of context B and nota.txt of A and B, 20 s, 15 s to
// expire; tsi 12: segments by template, init.mp4 enumerated.
const stsid = `{"RS":[{"LS":[` +
	`{"tsi":10,"SrcFlow":{"EFDT":{"FDT-Instance":{"maxExpiresDelta":120,"appContextIdList":["` + contextA + `"],` +
	`"File":[{"Content-Location":"app.pkg","Content-Type":"multipart/related"},` +
	`{"Content-Location":"aviso.txt","Content-Type":"text/plain"}]}}}},` +
	`{"tsi":12,"SrcFlow":{"EFDT":{"FDT-Instance":{"fileTemplate":"live/video/seg/$TOI$.m4s",` +
	`"File":[{"Content-Location":"live/video/init.mp4","Content-Type":"video/mp4"}]}}}},` +
	`{"tsi":13,"SrcFlow":{"EFDT":{"FDT-Instance":{"maxExpiresDelta":15,"appContextIdList":["` + contextB + `"],` +
	`"File":[{"Content-Location":"marca.txt","Content-Type":"text/plain"},` +
	`{"Content-Location":"nota.txt","Content-Type":"text/plain","appContextIdList":["` + contextA + `"]}]}}}}` +
	`]}]}`

func (o *fakeOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.requests[r.URL.Path]++
	if o.status != http.StatusOK {
		w.WriteHeader(o.status)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	path := r.URL.Path
	switch {
	case strings.HasSuffix(path, "/sls/1002"):
		w.Header().Set("Content-Type", slsType)
		_, _ = io.WriteString(w, slsBody)
	case strings.HasSuffix(path, "/app.pkg"):
		w.Header().Set("Content-Type", packageType)
		_, _ = io.WriteString(w, packageBody)
	case strings.HasSuffix(path, "/seg/7.m4s"):
		w.Header().Set("Content-Type", "video/iso.segment")
		_, _ = io.WriteString(w, "segment 7")
	case strings.Contains(path, "/seg/"):
		w.WriteHeader(http.StatusNotFound)
	case strings.HasSuffix(path, "/web/index.html"):
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("ETag", `"pagina"`)
		_, _ = fmt.Fprintf(w, "<html><HEAD><title>%s</title></HEAD><body></body></html>", r.URL.RawQuery)
	case strings.HasSuffix(path, "/web/echo"):
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprintf(w, "%s %s %s", r.Method, r.Header.Get("X-Request"), body)
	case strings.HasSuffix(path, "/web/old.html"):
		http.Redirect(w, r, "/web/index.html", http.StatusFound)
	case strings.HasSuffix(path, "/web/cached.js"):
		w.Header().Set("ETag", `"v1"`)
		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "text/javascript")
		_, _ = io.WriteString(w, "run();")
	case strings.HasSuffix(path, "/web/gzip.html"):
		w.Header().Set("Content-Type", "text/html")
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			_, _ = io.WriteString(w, "<html><head></head></html>")
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		compressed := gzip.NewWriter(w)
		_, _ = io.WriteString(compressed, "<html><head></head></html>")
		_ = compressed.Close()
	case strings.HasSuffix(path, "/web/missing.html"):
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "<html><head></head></html>")
	default:
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = io.WriteString(w, "content of "+path)
	}
}

func (d fakeDocuments) PrivateBaseDocument(ctx context.Context, appContextID string, appID string) (
	storage.BaseDocument, bool, error) {
	document, found := d[appContextID+" "+appID]
	original, body, _ := strings.Cut(document, " ")
	return storage.BaseDocument{Original: original, Document: body}, found, nil
}

func (o *fakeOrigin) count(path string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.requests[path]
}

func (o *fakeOrigin) total() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	sum := 0
	for _, requests := range o.requests {
		sum += requests
	}
	return sum
}

func (e *fakeEvents) PublishEvent(_ context.Context, topic string, payload []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	decoded := map[string]any{}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return err
	}
	e.messages = append(e.messages, recordedEvent{topic: topic, payload: decoded})
	return nil
}

func (e *fakeEvents) of(topic string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	locations := []string{}
	for _, message := range e.messages {
		if message.topic == topic {
			locations = append(locations, message.payload["contentLocation"].(string))
		}
	}
	return locations
}

func setup(t *testing.T) *fixture {
	t.Helper()
	side := &fakeOrigin{status: http.StatusOK, requests: map[string]int{}}
	server := httptest.NewServer(side)
	t.Cleanup(server.Close)
	f := &fixture{origin: side, events: &fakeEvents{}, url: server.URL, instant: epoch.Add(7500 * time.Millisecond)}
	origins := Origins{AppsDomain: appsDomain, PublicPort: publicPort}
	f.documents = fakeDocuments{}
	f.cache = &fakeCache{files: map[string]storage.CachedFile{}}
	player := &url.URL{Scheme: "http", Host: strings.TrimPrefix(server.URL, "http://"), Path: "/web/"}
	f.proxy = New(origin.New(), func() time.Time { return f.instant }, f.events, origins, f.cache, f.documents, player)
	return f
}

// The descriptor of the service, with the objects of stsid in order.
func (f *fixture) receiveDescriptor() {
	payload := fmt.Sprintf(`{"serviceId":%d,"emissionBaseUrl":"%s/services/%d/","cycleEpoch":"%s",`+
		`"signaling":{"url":"%s/signaling/sls/%d","cyclePeriod":%d},"flows":[`+
		`{"tsi":10,"cyclePeriod":10000,"objects":[`+
		`{"contentLocation":"app.pkg","order":0,"lastModified":"2026-01-01T00:00:00Z"},`+
		`{"contentLocation":"aviso.txt","order":1,"lastModified":"2026-01-01T00:00:00Z"}]},`+
		`{"tsi":12,"cyclePeriod":4000,"objects":[`+
		`{"contentLocation":"live/video/init.mp4","order":0,"lastModified":"2026-01-01T00:00:00Z"}]},`+
		`{"tsi":13,"cyclePeriod":20000,"objects":[`+
		`{"contentLocation":"marca.txt","order":0,"lastModified":"2026-01-01T00:00:00Z"},`+
		`{"contentLocation":"nota.txt","order":1,"lastModified":"2026-01-01T00:00:00Z"}]}]}`,
		serviceID, f.url, serviceID, epoch.Format(time.RFC3339), f.url, serviceID, signalingMs)
	f.proxy.Receive(fmt.Sprintf("tlm/emission/%d", serviceID), []byte(payload))
}

func (c *fakeCache) File(ctx context.Context, appContextID string, location string) (storage.CachedFile, bool, error) {
	file, found := c.files[appContextID+" "+location]
	return file, found, nil
}

// Descriptor, S-TSID and the tuning at tunedAt.
func (f *fixture) arm(tunedAt time.Time) {
	f.receiveDescriptor()
	f.proxy.Receive(fmt.Sprintf("tlm/sls/%d/stsid", serviceID), []byte(stsid))
	f.tune(tunedAt)
}

func (f *fixture) tune(tunedAt time.Time) {
	tuning := fmt.Sprintf(`{"serviceId":%d,"rfChannelId":10,"tunedAt":"%s"}`, serviceID, tunedAt.Format(time.RFC3339))
	f.proxy.Receive("tlm/tuned", []byte(tuning))
}

func (f *fixture) request(method string, host string, path string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(method, path, nil)
	request.Host = host
	f.proxy.Handler().ServeHTTP(recorder, request)
	return recorder
}

func (f *fixture) get(path string) *httptest.ResponseRecorder {
	return f.request(http.MethodGet, "localhost:8081", path)
}

func (f *fixture) getApp(appContextID string, path string) *httptest.ResponseRecorder {
	host := fmt.Sprintf("%s.%s:%d", ContextLabel(appContextID), appsDomain, publicPort)
	return f.request(http.MethodGet, host, path)
}

func at(offset time.Duration) time.Time {
	return epoch.Add(offset)
}

func TestSignalingChannelServesThePackageUnchanged(t *testing.T) {
	f := setup(t)
	f.receiveDescriptor()
	response := f.get("/svc/1002/sls")
	if response.Code != http.StatusOK || response.Body.String() != slsBody {
		t.Fatalf("answered %d with %q", response.Code, response.Body.String())
	}
	header := response.Header()
	if header.Get("Content-Type") != slsType || header.Get("Last-Modified") != "Thu, 01 Jan 2026 00:00:06 GMT" {
		t.Fatalf("Content-Type %q, Last-Modified %q", header.Get("Content-Type"), header.Get("Last-Modified"))
	}
	if header.Get("Cache-Control") != "" {
		t.Fatalf("header of the origin passed on: Cache-Control %q", header.Get("Cache-Control"))
	}
}

func TestHeadAnswersTheHeadersWithoutBody(t *testing.T) {
	f := setup(t)
	f.receiveDescriptor()
	response := f.request(http.MethodHead, "localhost:8081", "/svc/1002/sls")
	if response.Code != http.StatusOK || response.Body.Len() != 0 ||
		response.Header().Get("Content-Length") != fmt.Sprint(len(slsBody)) {
		t.Fatalf("answered %d with %d bytes, Content-Length %q", response.Code, response.Body.Len(),
			response.Header().Get("Content-Length"))
	}
}

func TestSignalingChannelBeforeTheFirstPassIs404WithoutTheOrigin(t *testing.T) {
	f := setup(t)
	f.instant = at(2999 * time.Millisecond)
	f.receiveDescriptor()
	if response := f.get("/svc/1002/sls"); response.Code != http.StatusNotFound || f.origin.total() != 0 {
		t.Fatalf("answered %d after %d requests to the origin", response.Code, f.origin.total())
	}
}

func TestServiceWithoutDescriptorIs404(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.proxy.Receive("tlm/emission/1002", nil)
	for _, path := range []string{"/svc/1002/sls", "/svc/1002/aviso.txt", "/svc/not-a-number/sls"} {
		if response := f.get(path); response.Code != http.StatusNotFound {
			t.Fatalf("%s answered %d", path, response.Code)
		}
	}
}

func TestObjectsAre503UntilTheStsid(t *testing.T) {
	f := setup(t)
	f.receiveDescriptor()
	if response := f.get("/svc/1002/aviso.txt"); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("answered %d", response.Code)
	}
}

func TestMethodOtherThanGetAndHeadIs405(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	if response := f.request(http.MethodPost, "localhost:8081", "/svc/1002/sls"); response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("service family answered %d", response.Code)
	}
	host := ContextLabel(contextA) + "." + appsDomain
	if response := f.request(http.MethodPut, host, "/aviso.txt"); response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("application family answered %d", response.Code)
	}
}

func TestPreflightOfABroadcastObjectAllowsTheHeadersRequested(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodOptions, "/aviso.txt", nil)
	request.Host = ContextLabel(contextA) + "." + appsDomain
	request.Header.Set("Origin", "http://other.localhost")
	request.Header.Set("Access-Control-Request-Method", http.MethodGet)
	request.Header.Set("Access-Control-Request-Headers", "x-request")
	f.proxy.Handler().ServeHTTP(recorder, request)
	header := recorder.Header()
	if recorder.Code != http.StatusNoContent || header.Get("Access-Control-Allow-Origin") != "*" ||
		header.Get("Access-Control-Allow-Methods") != "GET, HEAD" ||
		header.Get("Access-Control-Allow-Headers") != "x-request" {
		t.Fatalf("preflight: %d %v", recorder.Code, header)
	}
	if f.origin.total() != 0 {
		t.Fatalf("preflight reached the origin: %d requests", f.origin.total())
	}
}

func TestOriginFailureIs502(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusInternalServerError} {
		f := setup(t)
		f.arm(epoch)
		f.instant = at(30 * time.Second)
		f.origin.status = status
		for _, path := range []string{"/svc/1002/sls", "/svc/1002/aviso.txt"} {
			if response := f.get(path); response.Code != http.StatusBadGateway {
				t.Fatalf("origin %d, %s: answered %d", status, path, response.Code)
			}
		}
	}
}

// M7: after the tuning, each file is 404 until its first pass and 200
// after, without going to the origin before.
func TestFileIs404UntilItsFirstPassAfterTheTuning(t *testing.T) {
	f := setup(t)
	f.arm(at(21 * time.Second))
	f.instant = at(29 * time.Second)
	if response := f.getApp(contextA, "/aviso.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("before the pass: %d", response.Code)
	}
	if f.origin.total() != 0 {
		t.Fatalf("origin requested before the pass")
	}
	f.instant = at(30 * time.Second)
	response := f.getApp(contextA, "/aviso.txt")
	if response.Code != http.StatusOK || response.Body.String() != "content of /services/1002/aviso.txt" {
		t.Fatalf("after the pass: %d %q", response.Code, response.Body.String())
	}
	header := response.Header()
	expected := map[string]string{
		"Content-Type":                "text/plain",
		"Last-Modified":               "Thu, 01 Jan 2026 00:00:00 GMT",
		"Expires":                     "Thu, 01 Jan 2026 00:02:25 GMT",
		"Access-Control-Allow-Origin": "*",
		"Cache-Control":               "",
	}
	for name, value := range expected {
		if header.Get(name) != value {
			t.Fatalf("%s %q, expected %q", name, header.Get(name), value)
		}
	}
}

// M7: with maxExpiresDelta shorter than cyclePeriod, the file alternates.
// marca.txt: slice of 10 s in a lap of 20 s, 15 s to expire.
func TestFileExpiringBeforeTheNextPassAlternates(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	cases := []struct {
		offset time.Duration
		status int
	}{
		{offset: 9 * time.Second, status: http.StatusNotFound},
		{offset: 10 * time.Second, status: http.StatusOK},
		{offset: 14 * time.Second, status: http.StatusOK},
		{offset: 15 * time.Second, status: http.StatusNotFound},
		{offset: 29 * time.Second, status: http.StatusNotFound},
		{offset: 30 * time.Second, status: http.StatusOK},
	}
	for _, entry := range cases {
		f.instant = at(entry.offset)
		if response := f.getApp(contextB, "/marca.txt"); response.Code != entry.status {
			t.Fatalf("at %v: %d, expected %d", entry.offset, response.Code, entry.status)
		}
	}
}

// M7: a path outside the carousel is 404 without a request to the origin.
func TestPathOutsideTheCarouselIs404WithoutTheOrigin(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.instant = at(time.Minute)
	if response := f.get("/svc/1002/secret.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("service family: %d", response.Code)
	}
	if response := f.getApp(contextA, "/secret.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("application family: %d", response.Code)
	}
	if requests := f.origin.count("/services/1002/secret.txt"); requests != 0 {
		t.Fatalf("origin requested %d times", requests)
	}
}

// M7: applications of the same appContextId see the same file; of distinct
// ones, distinct origins, and a file of one context is not under the other.
func TestOriginsByApplicationContext(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.instant = at(time.Minute)
	if ContextLabel(contextA) == ContextLabel(contextB) {
		t.Fatalf("same label for distinct contexts")
	}
	if response := f.getApp(contextA, "/nota.txt"); response.Code != http.StatusOK {
		t.Fatalf("nota.txt under A: %d", response.Code)
	}
	if response := f.getApp(contextB, "/nota.txt"); response.Code != http.StatusOK {
		t.Fatalf("nota.txt under B: %d", response.Code)
	}
	if response := f.getApp(contextB, "/aviso.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("aviso.txt of A under B: %d", response.Code)
	}
	unknown := f.request(http.MethodGet, "ctx-0000000000000000."+appsDomain, "/aviso.txt")
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown origin: %d", unknown.Code)
	}
}

func TestEntryPackagePartsAreServedAsObjects(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.instant = at(time.Minute)
	response := f.getApp(contextA, "/app.js")
	if response.Code != http.StatusOK || response.Body.String() != "run();" ||
		response.Header().Get("Content-Type") != "text/javascript" {
		t.Fatalf("app.js: %d %q %q", response.Code, response.Body.String(), response.Header().Get("Content-Type"))
	}
	pkg := f.getApp(contextA, "/app.pkg")
	mediaType, params, err := mime.ParseMediaType(pkg.Header().Get("Content-Type"))
	if pkg.Code != http.StatusOK || err != nil || mediaType != "multipart/related" || params["boundary"] != "pkg" ||
		params["type"] != "text/html" {
		t.Fatalf("app.pkg: %d %q", pkg.Code, pkg.Header().Get("Content-Type"))
	}
	if response := f.getApp(contextA, "/absolute.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("part with absolute Content-Location: %d", response.Code)
	}
	f.instant = at(4 * time.Second)
	f.tune(at(time.Second))
	if response := f.getApp(contextA, "/index.html"); response.Code != http.StatusNotFound {
		t.Fatalf("part before the pass of its package: %d", response.Code)
	}
}

func TestSegmentByTemplateIsPassedOnAndTheOriginDecides(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.instant = at(time.Minute)
	response := f.get("/svc/1002/live/video/seg/7.m4s")
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "video/iso.segment" {
		t.Fatalf("segment 7: %d %q", response.Code, response.Header().Get("Content-Type"))
	}
	if response := f.get("/svc/1002/live/video/seg/8.m4s"); response.Code != http.StatusNotFound {
		t.Fatalf("segment out of the window: %d", response.Code)
	}
	if response := f.get("/svc/1002/live/video/seg/0.m4s"); response.Code != http.StatusNotFound ||
		f.origin.count("/services/1002/live/video/seg/0.m4s") != 0 {
		t.Fatalf("TOI 0 went to the origin, or answered %d", response.Code)
	}
}

func TestServiceNotTunedIs404(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.proxy.Receive("tlm/tuned", nil)
	f.instant = at(time.Minute)
	if response := f.get("/svc/1002/aviso.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("service family: %d", response.Code)
	}
	if response := f.getApp(contextA, "/aviso.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("application family: %d", response.Code)
	}
}

func TestIfModifiedSinceGives304(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.instant = at(time.Minute)
	host := ContextLabel(contextA) + "." + appsDomain
	request := httptest.NewRequest(http.MethodGet, "/aviso.txt", nil)
	request.Host = host
	request.Header.Set("If-Modified-Since", "Thu, 01 Jan 2026 00:00:00 GMT")
	recorder := httptest.NewRecorder()
	f.proxy.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNotModified || recorder.Body.Len() != 0 {
		t.Fatalf("answered %d with %d bytes", recorder.Code, recorder.Body.Len())
	}
}

func TestBroadbandBasePatternIsPassedOnWithTheHeadersOfTheOrigin(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	usbd := `{"UserServiceDescription":{"serviceId":1002,"DeliveryMethod":[{` +
		`"BroadcastAppService":[{"BasePattern":["/svc/1002/"]}],` +
		`"UnicastAppService":[{"BasePattern":["/svc/1002/extra/"]}]}]}}`
	f.proxy.Receive("tlm/sls/1002/usbd", []byte(usbd))
	f.proxy.Receive("tlm/tuned", nil)
	response := f.get("/svc/1002/extra/data.json")
	if response.Code != http.StatusOK || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("answered %d, Cache-Control %q", response.Code, response.Header().Get("Cache-Control"))
	}
}

func TestEventsOfTheTunedService(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	tuned, tuning, ok := f.proxy.tunedCarousel()
	if !ok {
		t.Fatal("no tuned carousel")
	}
	seen := map[string]objectState{}
	ctx := context.Background()

	f.instant = at(3 * time.Second)
	next := f.proxy.emitChanges(ctx, tuned, tuning, seen)
	if !next.Equal(at(4*time.Second)) || len(f.events.of("tlm/object/1002/available")) != 0 {
		t.Fatalf("next change %v, available %v", next, f.events.of("tlm/object/1002/available"))
	}
	f.instant = next
	for f.instant.Before(at(16 * time.Second)) {
		f.instant = f.proxy.emitChanges(ctx, tuned, tuning, seen)
	}
	available := strings.Join(f.events.of("tlm/object/1002/available"), " ")
	if available != "live/video/init.mp4 app.pkg index.html app.js aviso.txt marca.txt" {
		t.Fatalf("available until 16 s: %q", available)
	}
	if expired := f.events.of("tlm/object/1002/expired"); strings.Join(expired, " ") != "marca.txt" {
		t.Fatalf("expired until 16 s: %v", expired)
	}
}

func TestApplicationFamilyServesTheCacheWhenTheCarouselDoesNot(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	stored := storage.CachedFile{ContentType: "text/plain", LastModified: at(-time.Hour), Body: []byte("guardado")}
	f.cache.files[contextA+" aviso.txt"] = stored
	f.cache.files[contextA+" extra.txt"] = stored
	// Before the first pass of aviso.txt, and a path outside the carousel.
	f.instant = at(time.Second)
	for _, path := range []string{"/aviso.txt", "/extra.txt"} {
		response := f.getApp(contextA, path)
		if response.Code != http.StatusOK || response.Body.String() != "guardado" ||
			response.Header().Get("Last-Modified") != stored.LastModified.UTC().Format(http.TimeFormat) {
			t.Fatalf("%s: %d %q", path, response.Code, response.Body.String())
		}
	}
	if response := f.getApp(contextA, "/nada.txt"); response.Code != http.StatusNotFound {
		t.Fatalf("not in the carousel nor in the cache: %d", response.Code)
	}
}

// The broadband application of context A on the fake origin, in the BALD of
// the tuned service.
func (f *fixture) receiveBroadbandBald() {
	bald := fmt.Sprintf(`{"EntryPackage":[{"appId":"urn:sbtvd:app:1002:web","appContextId":"%s",`+
		`"bbandEntryPointUrl":"%s/web/index.html"}]}`, contextA, f.url)
	f.proxy.Receive(fmt.Sprintf("tlm/sls/%d/bald", serviceID), []byte(bald))
}

func (f *fixture) getBroadband(appContextID string, path string) *httptest.ResponseRecorder {
	return f.sendBroadband(http.MethodGet, appContextID, path, "", http.Header{})
}

func (f *fixture) sendBroadband(method string, appContextID string, path string, body string,
	header http.Header) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	request.Host = fmt.Sprintf("%s.%s:%d", BroadbandLabel(appContextID), appsDomain, publicPort)
	request.Header = header
	f.proxy.Handler().ServeHTTP(recorder, request)
	return recorder
}

func TestBridgeIsInsertedInHtmlDocuments(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"before </head>", "<html><Head></HEAD><body></body></html>",
			"<html><Head>" + bridgeElement + "</HEAD><body></body></html>"},
		{"before <body", "<p>a</p><BODY>b", "<p>a</p>" + bridgeElement + "<BODY>b"},
		{"at the end", "<p>pacote</p>", "<p>pacote</p>" + bridgeElement},
	}
	for _, c := range cases {
		if got := string(withBridge("text/html; charset=utf-8", []byte(c.in))); got != c.want {
			t.Fatalf("%s: %q", c.name, got)
		}
	}
	if got := string(withBridge("text/plain", []byte("<head></head>"))); got != "<head></head>" {
		t.Fatalf("text/plain changed: %q", got)
	}
}

func TestApplicationOriginsServeTheBridgeAndCarryItInHtml(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.receiveBroadbandBald()
	f.instant = at(time.Minute)
	for _, response := range []*httptest.ResponseRecorder{
		f.getApp(contextA, bridgePath), f.getBroadband(contextA, bridgePath),
	} {
		if response.Code != http.StatusOK || response.Body.String() != string(bridgeScript) ||
			response.Header().Get("Content-Type") != bridgeContentType {
			t.Fatalf("bridge: %d %q", response.Code, response.Header().Get("Content-Type"))
		}
	}
	part := f.getApp(contextA, "/index.html")
	if part.Body.String() != "<p>pacote</p>"+bridgeElement ||
		part.Header().Get("Content-Length") != fmt.Sprint(part.Body.Len()) {
		t.Fatalf("HTML part: %q %q", part.Body.String(), part.Header().Get("Content-Length"))
	}
	if script := f.getApp(contextA, "/app.js"); script.Body.String() != "run();" {
		t.Fatalf("script changed: %q", script.Body.String())
	}
	stored := storage.CachedFile{ContentType: "text/html", LastModified: at(-time.Hour), Body: []byte("<p>c</p>")}
	f.cache.files[contextA+" guardado.html"] = stored
	if cached := f.getApp(contextA, "/guardado.html"); cached.Body.String() != "<p>c</p>"+bridgeElement {
		t.Fatalf("cached HTML: %q", cached.Body.String())
	}
}

func TestApplicationOriginsServeTheNclPlayerWithTheBridge(t *testing.T) {
	f := setup(t)
	broadbandHost := fmt.Sprintf("%s.%s:%d", BroadbandLabel(contextA), appsDomain, publicPort)
	for _, page := range []*httptest.ResponseRecorder{
		f.getApp(contextA, NCLPlayerPath+"index.html?lang=pt"),
		f.request(http.MethodGet, broadbandHost, NCLPlayerPath+"index.html?lang=pt"),
	} {
		want := "<html><HEAD><title>lang=pt</title>" + bridgeElement + "</HEAD><body></body></html>"
		if page.Code != http.StatusOK || page.Body.String() != want || page.Header().Get("ETag") != "" ||
			page.Header().Get("Cache-Control") != "no-cache" {
			t.Fatalf("Player page: %d %q %q", page.Code, page.Body.String(), page.Header().Get("Cache-Control"))
		}
	}
	if script := f.getApp(contextA, NCLPlayerPath+"style.css"); script.Body.String() != "content of /web/style.css" {
		t.Fatalf("Player file: %d %q", script.Code, script.Body.String())
	}
}

func TestBroadbandOriginPassesOnToTheServerOfTheApplication(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.receiveBroadbandBald()
	page := f.getBroadband(contextA, "/web/index.html?lang=pt")
	want := "<html><HEAD><title>lang=pt</title>" + bridgeElement + "</HEAD><body></body></html>"
	if page.Code != http.StatusOK || page.Body.String() != want ||
		page.Header().Get("Content-Type") != "text/html; charset=utf-8" {
		t.Fatalf("entry point: %d %q", page.Code, page.Body.String())
	}
	if page.Header().Get("ETag") != "" {
		t.Fatalf("ETag of the server on the changed body: %q", page.Header().Get("ETag"))
	}
	other := f.getBroadband(contextA, "/web/style.css")
	if other.Code != http.StatusOK || other.Body.String() != "content of /web/style.css" ||
		other.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("other file: %d %q", other.Code, other.Body.String())
	}
	missing := f.getBroadband(contextA, "/web/missing.html")
	if missing.Code != http.StatusNotFound || strings.Contains(missing.Body.String(), bridgeElement) {
		t.Fatalf("error of the server: %d %q", missing.Code, missing.Body.String())
	}
	if unknown := f.getBroadband(contextB, "/web/index.html"); unknown.Code != http.StatusNotFound {
		t.Fatalf("context without broadband application: %d", unknown.Code)
	}
	f.proxy.Receive("tlm/tuned", []byte(`{"serviceId":1003,"rfChannelId":10,"tunedAt":"2026-01-01T00:00:00Z"}`))
	if untuned := f.getBroadband(contextA, "/web/index.html"); untuned.Code != http.StatusNotFound {
		t.Fatalf("BALD of a service not tuned: %d", untuned.Code)
	}
}

func TestBroadbandOriginPassesOnTheMethodTheHeadersAndTheBody(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.receiveBroadbandBald()
	header := http.Header{}
	header.Set("X-Request", "form")
	header.Set("Content-Type", "application/json")
	posted := f.sendBroadband(http.MethodPost, contextA, "/web/echo", `{"a":1}`, header)
	if posted.Code != http.StatusOK || posted.Body.String() != `POST form {"a":1}` {
		t.Fatalf("POST: %d %q", posted.Code, posted.Body.String())
	}
	deleted := f.sendBroadband(http.MethodDelete, contextA, "/web/echo", "", http.Header{})
	if deleted.Code != http.StatusOK || deleted.Body.String() != "DELETE  " {
		t.Fatalf("DELETE: %d %q", deleted.Code, deleted.Body.String())
	}
}

func TestBroadbandOriginPassesOnTheRedirectAndTheConditionalRequest(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.receiveBroadbandBald()
	redirected := f.getBroadband(contextA, "/web/old.html")
	if redirected.Code != http.StatusFound || redirected.Header().Get("Location") != "/web/index.html" {
		t.Fatalf("redirect: %d %q", redirected.Code, redirected.Header().Get("Location"))
	}
	first := f.getBroadband(contextA, "/web/cached.js")
	if first.Code != http.StatusOK || first.Header().Get("ETag") != `"v1"` {
		t.Fatalf("first: %d ETag %q", first.Code, first.Header().Get("ETag"))
	}
	header := http.Header{}
	header.Set("If-None-Match", `"v1"`)
	revalidated := f.sendBroadband(http.MethodGet, contextA, "/web/cached.js", "", header)
	if revalidated.Code != http.StatusNotModified || revalidated.Body.Len() != 0 {
		t.Fatalf("revalidation: %d %q", revalidated.Code, revalidated.Body.String())
	}
}

func TestBroadbandOriginAddsTheBridgeToACompressedDocument(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.receiveBroadbandBald()
	header := http.Header{}
	header.Set("Accept-Encoding", "gzip, br")
	page := f.sendBroadband(http.MethodGet, contextA, "/web/gzip.html", "", header)
	want := "<html><head>" + bridgeElement + "</head></html>"
	if page.Code != http.StatusOK || page.Body.String() != want || page.Header().Get("Content-Encoding") != "" {
		t.Fatalf("compressed document: %d %q, Content-Encoding %q", page.Code, page.Body.String(),
			page.Header().Get("Content-Encoding"))
	}
}

func TestBroadbandHeadCountsTheBridge(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	f.receiveBroadbandBald()
	page := f.getBroadband(contextA, "/web/index.html")
	head := f.sendBroadband(http.MethodHead, contextA, "/web/index.html", "", http.Header{})
	if head.Code != http.StatusOK || head.Body.Len() != 0 ||
		head.Header().Get("Content-Length") != strconv.Itoa(page.Body.Len()) {
		t.Fatalf("HEAD: %d, Content-Length %q, body of GET %d", head.Code, head.Header().Get("Content-Length"),
			page.Body.Len())
	}
}

func TestEntryPointOfAnEditedNclApplicationIsTheDocumentOfItsBase(t *testing.T) {
	f := setup(t)
	f.arm(epoch)
	bald := fmt.Sprintf(`{"EntryPackage":[{"appId":"n","appContextId":"%s","appType":"TV30-Ginga-NCL",`+
		`"bcastEntryPointUrl":"aviso.txt","bbandEntryPointUrl":"%s/web/main.ncl"},`+
		`{"appId":"h","appContextId":"%s","appType":"TV30-Ginga-HTML5","bcastEntryPointUrl":"nota.txt"}]}`,
		contextA, f.url, contextA)
	f.proxy.Receive("tlm/sls/1002/bald", []byte(bald))
	original := f.getApp(contextA, "/aviso.txt").Body.String()
	digestOf := func(page *httptest.ResponseRecorder) string { return storage.DigestOf(page.Body.Bytes()) }
	broadband := digestOf(f.getBroadband(contextA, "/web/main.ncl"))
	f.documents[contextA+" n"] = digestOf(f.getApp(contextA, "/aviso.txt")) + " <ncl/>"
	f.documents[contextA+" h"] = " <html/>"
	pages := []*httptest.ResponseRecorder{f.getApp(contextA, "/aviso.txt")}
	if stale := f.getBroadband(contextA, "/web/main.ncl"); stale.Body.String() == "<ncl/>" {
		t.Fatal("document of another original served")
	}
	f.documents[contextA+" n"] = broadband + " <ncl/>"
	pages = append(pages, f.getBroadband(contextA, "/web/main.ncl"))
	for _, page := range pages {
		if page.Code != http.StatusOK || page.Body.String() != "<ncl/>" ||
			page.Header().Get("Content-Type") != "application/x-ncl+xml" {
			t.Fatalf("edited document: %d %q %q", page.Code, page.Body.String(), page.Header().Get("Content-Type"))
		}
	}
	if missing := f.getApp(contextA, "/result.ncl"); missing.Code != http.StatusNotFound {
		t.Fatalf("document that is not in the base: %d", missing.Code)
	}
	f.documents[contextA+" result.ncl"] = `digest <ncl id="result"/>`
	if saved := f.getApp(contextA, "/result.ncl"); saved.Body.String() != `<ncl id="result"/>` {
		t.Fatalf("saved document out of the carousel: %d %q", saved.Code, saved.Body.String())
	}
	if other := f.getApp(contextA, "/nota.txt"); other.Body.String() == "<html/>" {
		t.Fatal("document of an HTML5 application served")
	}
	delete(f.documents, contextA+" n")
	if again := f.getApp(contextA, "/aviso.txt"); again.Body.String() != original {
		t.Fatalf("original: %q", again.Body.String())
	}
}
