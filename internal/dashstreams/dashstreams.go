// Package dashstreams is aop-dash-streams (ABNT NBR 25608, 7.3) and the
// media of the tuned service: it serves the MPD of the tuned service, with
// the base of the segment URLs resolved, on the origin of the object proxy,
// and publishes on the retained topic <tl>/media the URL the Persistent
// Media Player plays: the MPD when there is one; without it, the first of
// the fallbackMediaURLs of the BAM (Table 6), replaced by the MPD when it
// arrives. An HLS playlist is published only for a service in the
// Broadband configuration (ABNT NBR 25602, Annex C).
package dashstreams

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/multisens/aop-cc/internal/broker"
	"github.com/multisens/aop-cc/internal/proxy"
	"github.com/multisens/aop-cc/internal/topics"
)

// Streams keeps the signaling of the services and the tuning; the
// publications run in Run.
type Streams struct {
	publisher broker.Publisher
	origins   proxy.Origins
	mu        sync.Mutex
	// The SLT entries of each RF channel, by serviceId.
	services map[int]map[int]sltService
	// The fallbackMediaURLs of each BAM of each RF channel, by
	// globalServiceId.
	fallbacks map[int]map[string][]string
	// The MPD of each service, with the bases resolved.
	mpds    map[int][]byte
	tuned   *tuning
	changed chan struct{}
}

// Media is the content of <tl>/media.
type Media struct {
	ServiceID int    `json:"serviceId"`
	URL       string `json:"url"`
}

type tuning struct {
	serviceID int
	bsid      int
}

type sltService struct {
	globalServiceID string
	configuration   string
}

type wireSlt struct {
	Service []struct {
		ServiceID       *int   `json:"serviceId"`
		GlobalServiceID string `json:"globalServiceId"`
		Configuration   string `json:"configuration"`
	} `json:"Service"`
}

type wireBamt struct {
	BAM []struct {
		GlobalServiceID   string   `json:"globalServiceId"`
		FallbackMediaURLs []string `json:"fallbackMediaURLs"`
	} `json:"BAM"`
}

type wireTuning struct {
	ServiceID   *int `json:"serviceId"`
	RFChannelID *int `json:"rfChannelId"`
}

// RoutePattern is the route of the MPD of the tuned service, on the origin
// of the object proxy.
const RoutePattern = "GET " + routePrefix + "{serviceId}/mpd"

const (
	routePrefix = "/dash/"
	mpdType     = "application/dash+xml"
	broadband   = "Broadband"
	hlsSuffix   = ".m3u8"
	periodStart = "<Period"
)

// Each BaseURL element, and the first one, which before the first Period is
// MPD.BaseURL.
var (
	baseURLElement = regexp.MustCompile(`(<BaseURL(?:\s[^>]*)?>)([^<]*)(</BaseURL>)`)
	absoluteURL    = regexp.MustCompile(`(?i)^https?://`)
)

// New gives Streams without anything received; origins are those of the
// object proxy, as the browser reaches it.
func New(publisher broker.Publisher, origins proxy.Origins) *Streams {
	return &Streams{
		publisher: publisher,
		origins:   origins,
		services:  map[int]map[int]sltService{},
		fallbacks: map[int]map[string][]string{},
		mpds:      map[int][]byte{},
		changed:   make(chan struct{}, 1),
	}
}

// Filters are the topics the streams subscribe to.
func Filters() []string {
	return []string{
		topics.Tuned(),
		topics.LLSTableFilter(topics.SLT),
		topics.LLSTableFilter(topics.BAMT),
		topics.SLSFragmentFilter(topics.MPD),
	}
}

// Receive takes a message of one of the Filters; an empty payload removes
// what the topic held, and one that does not decode, logged, too.
func (s *Streams) Receive(topic string, payload []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.signalChange()
	if topic == topics.Tuned() {
		s.tuned = decodeTuning(payload)
		return
	}
	if bsid, table, isLls := topics.LLSTable(topic); isLls {
		switch table {
		case topics.SLT:
			s.services[bsid] = decodeSlt(bsid, payload)
		case topics.BAMT:
			s.fallbacks[bsid] = decodeBamt(bsid, payload)
		default:
		}
		return
	}
	if serviceID, fragment, isSls := topics.SLSFragment(topic); isSls && fragment == topics.MPD {
		s.receiveMpd(serviceID, payload)
	}
}

// Run publishes the media of the tuned service on boot, which clears that
// of a previous run, and at each change, until the context ends; the same
// media is not published again.
func (s *Streams) Run(ctx context.Context) {
	published := ""
	hasPublished := false
	for {
		payload := s.mediaPayload()
		if !hasPublished || payload != published {
			if err := s.publisher.Publish(ctx, topics.Media(), []byte(payload)); err != nil {
				slog.Error("media of the tuned service not published", "error", err)
			} else {
				published = payload
				hasPublished = true
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-s.changed:
		}
	}
}

// ServeHTTP serves the MPD of the tuned service, never cached, to any
// origin; 404 for another service or without an MPD.
func (s *Streams) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	serviceID, err := strconv.Atoi(r.PathValue("serviceId"))
	if err != nil {
		http.Error(w, "unknown service", http.StatusNotFound)
		return
	}
	s.mu.Lock()
	mpd, found := s.mpds[serviceID]
	isTuned := s.tuned != nil && s.tuned.serviceID == serviceID
	s.mu.Unlock()
	if !found || !isTuned {
		http.Error(w, "no MPD of the tuned service", http.StatusNotFound)
		return
	}
	header := w.Header()
	header.Set("Content-Type", mpdType)
	header.Set("Cache-Control", "no-cache")
	header.Set("Access-Control-Allow-Origin", "*")
	header.Set("Content-Length", strconv.Itoa(len(mpd)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(mpd)
	}
}

// Called with the lock held.
func (s *Streams) receiveMpd(serviceID int, payload []byte) {
	if len(payload) == 0 {
		delete(s.mpds, serviceID)
		return
	}
	resolved, err := resolveBases(payload, s.origins.ServiceBase(serviceID))
	if err != nil {
		delete(s.mpds, serviceID)
		slog.Error("MPD refused", "serviceId", serviceID, "error", err)
		return
	}
	s.mpds[serviceID] = resolved
}

// The JSON of the media of the tuned service, or empty when there is none.
func (s *Streams) mediaPayload() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tuned == nil {
		return ""
	}
	mediaURL := s.mediaURL(*s.tuned)
	if mediaURL == "" {
		return ""
	}
	encoded, err := json.Marshal(Media{ServiceID: s.tuned.serviceID, URL: mediaURL})
	if err != nil {
		slog.Error("media not encoded", "error", err)
		return ""
	}
	return string(encoded)
}

// The MPD of the service; without it, the first fallbackMediaURLs of its
// BAM, unless it is an HLS playlist outside the Broadband configuration.
// Called with the lock held.
func (s *Streams) mediaURL(current tuning) string {
	if _, hasMpd := s.mpds[current.serviceID]; hasMpd {
		return s.origins.Base() + routePrefix + strconv.Itoa(current.serviceID) + "/mpd"
	}
	service, listed := s.services[current.bsid][current.serviceID]
	if !listed {
		return ""
	}
	fallbacks := s.fallbacks[current.bsid][service.globalServiceID]
	if len(fallbacks) == 0 {
		return ""
	}
	first := fallbacks[0]
	if isHlsPlaylist(first) && service.configuration != broadband {
		slog.Error("HLS refused outside the Broadband configuration", "serviceId", current.serviceID,
			"configuration", service.configuration, "url", first)
		return ""
	}
	return first
}

func (s *Streams) signalChange() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// The MPD with every BaseURL ending in '/', each being a prefix of the
// segment URLs; a relative MPD.BaseURL goes after serviceBase, without its
// final '/', by concatenation. An MPD without MPD.BaseURL is refused.
func resolveBases(mpd []byte, serviceBase string) ([]byte, error) {
	text := string(mpd)
	head, _, _ := strings.Cut(text, periodStart)
	first := baseURLElement.FindStringSubmatch(head)
	if first == nil {
		return nil, fmt.Errorf("no MPD.BaseURL")
	}
	mpdBase := strings.TrimSpace(first[2])
	isFirst := true
	resolved := baseURLElement.ReplaceAllStringFunc(text, func(element string) string {
		parts := baseURLElement.FindStringSubmatch(element)
		base := directory(strings.TrimSpace(parts[2]))
		if isFirst && !absoluteURL.MatchString(mpdBase) {
			base = strings.TrimSuffix(serviceBase, "/") + base
		}
		isFirst = false
		return parts[1] + base + parts[3]
	})
	return []byte(resolved), nil
}

func directory(base string) string {
	if strings.HasSuffix(base, "/") {
		return base
	}
	return base + "/"
}

func isHlsPlaylist(mediaURL string) bool {
	parsed, err := url.Parse(mediaURL)
	return err == nil && strings.HasSuffix(parsed.Path, hlsSuffix)
}

func decodeTuning(payload []byte) *tuning {
	if len(payload) == 0 {
		return nil
	}
	var wire wireTuning
	if err := json.Unmarshal(payload, &wire); err != nil || wire.ServiceID == nil || wire.RFChannelID == nil {
		slog.Error("tuning does not decode; no service tuned", "error", err)
		return nil
	}
	return &tuning{serviceID: *wire.ServiceID, bsid: *wire.RFChannelID}
}

func decodeSlt(bsid int, payload []byte) map[int]sltService {
	services := map[int]sltService{}
	if len(payload) == 0 {
		return services
	}
	var wire wireSlt
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("SLT does not decode", "bsid", bsid, "error", err)
		return services
	}
	for _, entry := range wire.Service {
		if entry.ServiceID != nil {
			services[*entry.ServiceID] = sltService{globalServiceID: entry.GlobalServiceID,
				configuration: entry.Configuration}
		}
	}
	return services
}

func decodeBamt(bsid int, payload []byte) map[string][]string {
	fallbacks := map[string][]string{}
	if len(payload) == 0 {
		return fallbacks
	}
	var wire wireBamt
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("BAMT does not decode", "bsid", bsid, "error", err)
		return fallbacks
	}
	for _, bam := range wire.BAM {
		fallbacks[bam.GlobalServiceID] = bam.FallbackMediaURLs
	}
	return fallbacks
}
