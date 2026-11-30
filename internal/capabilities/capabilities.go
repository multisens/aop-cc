// Package capabilities is aop-platform-capabilities (ABNT NBR 25608, 7.7):
// it writes in platform:capabilities the configured attributes of Table 2
// and Table 3 and, of Table 3, the available non-volatile memory of the
// current DTV service context, from the quota and the use of the
// Application Context Cache (10.3.3).
package capabilities

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"strconv"
	"sync"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Store writes the capabilities and reads the use of the cache.
type Store interface {
	PlatformCapabilities(ctx context.Context, attributes map[string]string) error
	CacheUsage(ctx context.Context) (storage.CacheUsage, error)
}

// Writer keeps the current service; the writes run in Run.
type Writer struct {
	store      Store
	configured map[string]string
	quota      storage.Quota
	mu         sync.Mutex
	// globalServiceId of each serviceId, by the SLT of each RF channel.
	services map[int]map[int]string
	tuned    *int
	changed  chan struct{}
}

type wireSlt struct {
	Service []struct {
		ServiceID       *int   `json:"serviceId"`
		GlobalServiceID string `json:"globalServiceId"`
	} `json:"Service"`
}

type wireTuning struct {
	ServiceID *int `json:"serviceId"`
}

// Table 3, availableNonVolatileMemory, in MB.
const (
	memoryAttribute = "availableNonVolatileMemory"
	bytesPerMB      = 1_000_000
)

// New gives a Writer of the configured attributes, by name, with the quota
// of the cache.
func New(store Store, configured map[string]string, quota storage.Quota) *Writer {
	return &Writer{
		store:      store,
		configured: configured,
		quota:      quota,
		services:   map[int]map[int]string{},
		changed:    make(chan struct{}, 1),
	}
}

// Filters are the topics the writer subscribes to: the tuned service is the
// current DTV service context.
func Filters() []string {
	return []string{
		topics.Tuned(),
		topics.LLSTableFilter(topics.SLT),
	}
}

// Receive takes a message of one of the Filters; an empty payload removes
// what the topic held, and one that does not decode counts as empty.
func (w *Writer) Receive(topic string, payload []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	defer w.CacheChanged()
	if topic == topics.Tuned() {
		w.receiveTuning(payload)
		return
	}
	if bsid, table, isLls := topics.LLSTable(topic); isLls && table == topics.SLT {
		w.receiveSlt(bsid, payload)
	}
}

// CacheChanged asks for the memory to be computed again.
func (w *Writer) CacheChanged() {
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// Run writes the capabilities on boot and at each change, until the
// context ends. A failed write is logged; the next change rewrites them.
func (w *Writer) Run(ctx context.Context) {
	for {
		w.write(ctx)
		select {
		case <-ctx.Done():
			return
		case <-w.changed:
		}
	}
}

func (w *Writer) write(ctx context.Context) {
	attributes := maps.Clone(w.configured)
	serviceContextID, current := w.currentService()
	if current {
		usage, err := w.store.CacheUsage(ctx)
		if err != nil {
			slog.Error("use of the cache not read; platform:capabilities not written", "error", err)
			return
		}
		attributes[memoryAttribute] = strconv.FormatInt(availableMB(w.quota, usage, serviceContextID), 10)
	}
	if err := w.store.PlatformCapabilities(ctx, attributes); err != nil {
		slog.Error("platform:capabilities not written", "error", err)
	}
}

func (w *Writer) currentService() (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tuned == nil {
		return "", false
	}
	for _, services := range w.services {
		if serviceContextID, found := services[*w.tuned]; found {
			return serviceContextID, true
		}
	}
	return "", false
}

// Called with the lock held.
func (w *Writer) receiveTuning(payload []byte) {
	w.tuned = nil
	if len(payload) == 0 {
		return
	}
	var wire wireTuning
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("tuning does not decode", "error", err)
		return
	}
	w.tuned = wire.ServiceID
}

// Called with the lock held.
func (w *Writer) receiveSlt(bsid int, payload []byte) {
	delete(w.services, bsid)
	if len(payload) == 0 {
		return
	}
	var wire wireSlt
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("SLT does not decode", "bsid", bsid, "error", err)
		return
	}
	services := map[int]string{}
	for _, service := range wire.Service {
		if service.ServiceID != nil && service.GlobalServiceID != "" {
			services[*service.ServiceID] = service.GlobalServiceID
		}
	}
	w.services[bsid] = services
}

// The smaller of what is left of the quota of the service context and of
// the total, in whole MB; never below zero.
func availableMB(quota storage.Quota, usage storage.CacheUsage, serviceContextID string) int64 {
	left := min(quota.ByService-usage.ByService[serviceContextID], quota.Total-usage.Total)
	return max(left, 0) / bytesPerMB
}
