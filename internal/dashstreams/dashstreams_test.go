package dashstreams

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/proxy"
	"github.com/multisens/aop-cc/internal/topics"
)

type fakePublisher struct {
	mu        sync.Mutex
	published []string
}

const (
	serviceID  = 1001
	bsid       = 10
	gsid       = "urn:tv30:service:1001"
	live       = "http://localhost:8082/live/"
	hls        = live + "video/master.m3u8"
	waitPeriod = 10 * time.Millisecond
	waitTries  = 200
)

var origins = proxy.Origins{AppsDomain: "apps.localhost", PublicPort: 8081}

func (p *fakePublisher) Publish(ctx context.Context, topic string, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if topic == topics.Media() {
		p.published = append(p.published, string(payload))
	}
	return nil
}

func (p *fakePublisher) last() (string, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.published) == 0 {
		return "", 0
	}
	return p.published[len(p.published)-1], len(p.published)
}

func mpdOf(base string, adaptationBase string) string {
	return `<?xml version="1.0"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="dynamic" minimumUpdatePeriod="PT4S">
  <BaseURL>` + base + `</BaseURL>
  <Period id="1">
    <AdaptationSet id="1"><BaseURL>` + adaptationBase + `</BaseURL></AdaptationSet>
  </Period>
</MPD>`
}

func media(url string) string {
	encoded, _ := json.Marshal(Media{ServiceID: serviceID, URL: url})
	return string(encoded)
}

func start(t *testing.T) (*Streams, *fakePublisher) {
	t.Helper()
	publisher := &fakePublisher{}
	streams := New(publisher, origins)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go streams.Run(ctx)
	return streams, publisher
}

func waitFor(t *testing.T, publisher *fakePublisher, want string) {
	t.Helper()
	for range waitTries {
		if got, count := publisher.last(); count > 0 && got == want {
			return
		}
		time.Sleep(waitPeriod)
	}
	got, _ := publisher.last()
	t.Fatalf("published %q, want %q", got, want)
}

func signal(streams *Streams, configuration string, fallbacks ...string) {
	slt := fmt.Sprintf(`{"Service":[{"serviceId":%d,"globalServiceId":%q,"configuration":%q}]}`,
		serviceID, gsid, configuration)
	list, _ := json.Marshal(fallbacks)
	bamt := fmt.Sprintf(`{"BAM":[{"globalServiceId":%q,"fallbackMediaURLs":%s}]}`, gsid, list)
	streams.Receive(topics.LLS(bsid, topics.SLT), []byte(slt))
	streams.Receive(topics.LLS(bsid, topics.BAMT), []byte(bamt))
}

func tune(streams *Streams) {
	streams.Receive(topics.Tuned(), []byte(fmt.Sprintf(`{"serviceId":%d,"rfChannelId":%d,"tunedAt":"2026-01-01T00:00:00Z"}`,
		serviceID, bsid)))
}

func mpdTopic() string {
	topic, _ := topics.SLS(serviceID, topics.MPD)
	return topic
}

func get(streams *Streams, id int) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.Handle(RoutePattern, streams)
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/dash/%d/mpd", id), nil))
	return recorder
}

func TestBootClearsThePreviousMedia(t *testing.T) {
	_, publisher := start(t)
	waitFor(t, publisher, "")
}

// BpAFR-10: the first fallbackMediaURLs until the MPD arrives.
func TestFallbackUntilTheMpdArrives(t *testing.T) {
	streams, publisher := start(t)
	signal(streams, "Broadcast", "http://x.test/a.mpd", "http://x.test/b.mpd")
	tune(streams)
	waitFor(t, publisher, media("http://x.test/a.mpd"))
	streams.Receive(mpdTopic(), []byte(mpdOf("/live/", "video")))
	waitFor(t, publisher, media("http://apps.localhost:8081/dash/1001/mpd"))
	streams.Receive(topics.Tuned(), nil)
	waitFor(t, publisher, "")
}

// ABNT NBR 25602, Annex C.
func TestHlsOnlyInTheBroadbandConfiguration(t *testing.T) {
	streams, publisher := start(t)
	signal(streams, "Broadcast", hls)
	tune(streams)
	waitFor(t, publisher, "")
	signal(streams, "Broadband", hls)
	waitFor(t, publisher, media(hls))
}

func TestRelativeBaseGoesAfterTheServiceBase(t *testing.T) {
	streams, _ := start(t)
	tune(streams)
	streams.Receive(mpdTopic(), []byte(mpdOf("/live/", "video")))
	body := get(streams, serviceID).Body.String()
	if !strings.Contains(body, "<BaseURL>http://apps.localhost:8081/svc/1001/live/</BaseURL>") ||
		!strings.Contains(body, "<BaseURL>video/</BaseURL>") {
		t.Fatalf("MPD %s", body)
	}
}

func TestAbsoluteBaseIsKeptWithTheFinalSlash(t *testing.T) {
	streams, _ := start(t)
	tune(streams)
	streams.Receive(mpdTopic(), []byte(mpdOf("http://localhost:8082/live", "video")))
	recorder := get(streams, serviceID)
	body := recorder.Body.String()
	if !strings.Contains(body, "<BaseURL>http://localhost:8082/live/</BaseURL>") {
		t.Fatalf("MPD %s", body)
	}
	header := recorder.Header()
	if header.Get("Content-Type") != mpdType || header.Get("Cache-Control") != "no-cache" ||
		header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("headers %v", header)
	}
}

func TestMpdWithoutBaseIsRefused(t *testing.T) {
	streams, publisher := start(t)
	signal(streams, "Broadcast")
	tune(streams)
	streams.Receive(mpdTopic(), []byte("<MPD><Period/></MPD>"))
	waitFor(t, publisher, "")
	if code := get(streams, serviceID).Code; code != http.StatusNotFound {
		t.Fatalf("status %d", code)
	}
}

func TestOnlyTheMpdOfTheTunedService(t *testing.T) {
	streams, _ := start(t)
	streams.Receive(mpdTopic(), []byte(mpdOf(live, "video")))
	if code := get(streams, serviceID).Code; code != http.StatusNotFound {
		t.Fatalf("not tuned: status %d", code)
	}
	tune(streams)
	if code := get(streams, serviceID).Code; code != http.StatusOK {
		t.Fatalf("tuned: status %d", code)
	}
	if code := get(streams, 2001).Code; code != http.StatusNotFound {
		t.Fatalf("another service: status %d", code)
	}
	streams.Receive(mpdTopic(), nil)
	if code := get(streams, serviceID).Code; code != http.StatusNotFound {
		t.Fatalf("MPD removed: status %d", code)
	}
}
