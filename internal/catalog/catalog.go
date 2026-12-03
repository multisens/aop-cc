// Package catalog is the computation of aop-application-catalog (ABNT NBR
// 25608, 8.2): at each scan marker of the acquisition, it computes the
// Application Catalog from the SLT and the BAMT of the RF channels
// detected, writes it in services:announced and publishes the listed
// globalServiceIds, in the order of presentation, on the retained topic
// aop/services.
package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"

	"github.com/multisens/aop-cc/internal/broker"
	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Store writes and reads services:announced.
type Store interface {
	AnnouncedServices(ctx context.Context, services []storage.AnnouncedService) error
	AnnouncedServicesRead(ctx context.Context) ([]storage.AnnouncedService, error)
}

// Calculator keeps the LLS tables of each RF channel; the computation runs
// in Run, one scan at a time.
type Calculator struct {
	store     Store
	publisher broker.Publisher
	mu        sync.Mutex
	slts      map[int]SLT
	bamts     map[int]BAMT
	// The RF channels of the last scan marker not computed yet.
	pending  []int
	hasScan  bool
	failures int
	changed  chan struct{}
}

type wireScan struct {
	RfChannels []int `json:"rfChannels"`
}

type listedService struct {
	ServiceContextID string `json:"serviceContextId"`
}

// New gives a Calculator without anything received.
func New(store Store, publisher broker.Publisher) *Calculator {
	return &Calculator{
		store:     store,
		publisher: publisher,
		slts:      map[int]SLT{},
		bamts:     map[int]BAMT{},
		changed:   make(chan struct{}, 1),
	}
}

// Filters are the topics the calculator subscribes to.
func Filters() []string {
	return []string{
		topics.LLSTableFilter(topics.SLT),
		topics.LLSTableFilter(topics.BAMT),
		topics.Scan(),
	}
}

// Receive takes a message of one of the Filters; an empty payload removes
// the table, and one that does not decode is logged and removes it too.
func (c *Calculator) Receive(topic string, payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if topic == topics.Scan() {
		c.receiveScan(payload)
		return
	}
	bsid, table, isLls := topics.LLSTable(topic)
	if !isLls {
		return
	}
	switch table {
	case topics.SLT:
		var slt SLT
		if decodeTable(bsid, table, payload, &slt) {
			c.slts[bsid] = slt
		} else {
			delete(c.slts, bsid)
		}
	case topics.BAMT:
		var bamt BAMT
		if decodeTable(bsid, table, payload, &bamt) {
			c.bamts[bsid] = bamt
		} else {
			delete(c.bamts, bsid)
		}
	default:
	}
}

// Run publishes the stored catalog, then computes each scan, until the
// context ends.
func (c *Calculator) Run(ctx context.Context) {
	stored, err := c.store.AnnouncedServicesRead(ctx)
	if err != nil {
		slog.Error("services:announced not read at boot", "error", err)
	} else {
		c.publishList(ctx, stored)
	}
	for {
		if channels, ready := c.takeScan(); ready {
			c.compute(ctx, channels)
		}
		select {
		case <-ctx.Done():
			return
		case <-c.changed:
		}
	}
}

// Called with the lock held.
func (c *Calculator) receiveScan(payload []byte) {
	if len(payload) == 0 {
		return
	}
	var marker wireScan
	if err := json.Unmarshal(payload, &marker); err != nil {
		slog.Error("scan marker ignored", "error", err)
		return
	}
	c.pending = marker.RfChannels
	c.hasScan = true
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

// The detected RF channels of the last scan marker; false when there is
// none, or when an RF channel has no SLT yet: the next marker comes in a
// cycle of the acquisition.
func (c *Calculator) takeScan() ([]Channel, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasScan {
		return nil, false
	}
	c.hasScan = false
	channels := []Channel{}
	for _, bsid := range c.pending {
		slt, received := c.slts[bsid]
		if !received {
			slog.Debug("scan skipped: no SLT of the RF channel yet", "bsid", bsid)
			return nil, false
		}
		channel := Channel{Bsid: bsid, SLT: slt}
		if bamt, hasBamt := c.bamts[bsid]; hasBamt {
			channel.BAMT = &bamt
		}
		channels = append(channels, channel)
	}
	return channels, true
}

// Writes and publishes the catalog when it changed. A failure is logged
// the first time and on a refusal by the schema; the next scan tries again.
func (c *Calculator) compute(ctx context.Context, channels []Channel) {
	previous, err := c.store.AnnouncedServicesRead(ctx)
	if err != nil {
		c.fail(err)
		return
	}
	next := Compute(channels, previous)
	if sameCatalog(previous, next) {
		return
	}
	if err := c.store.AnnouncedServices(ctx, next); err != nil {
		c.fail(err)
		return
	}
	if c.failures > 0 {
		slog.Info("services:announced written after failures", "failures", c.failures)
	}
	c.failures = 0
	c.publishList(ctx, next)
}

func (c *Calculator) fail(err error) {
	c.failures++
	if c.failures == 1 || storage.IsSchemaRefusal(err) {
		slog.Error("services:announced not written", "error", err)
	}
}

func (c *Calculator) publishList(ctx context.Context, services []storage.AnnouncedService) {
	list := []listedService{}
	for _, service := range services {
		list = append(list, listedService{ServiceContextID: service.GlobalServiceID})
	}
	payload, err := json.Marshal(list)
	if err != nil {
		slog.Error("aop/services not encoded", "error", err)
		return
	}
	if err := c.publisher.Publish(ctx, topics.Services(), payload); err != nil {
		slog.Error("aop/services not published", "error", err)
	}
}

// Whether the two catalogs have the same records in the same order.
func sameCatalog(one []storage.AnnouncedService, other []storage.AnnouncedService) bool {
	return slices.EqualFunc(one, other, func(a storage.AnnouncedService, b storage.AnnouncedService) bool {
		encodedA, errA := json.Marshal(a)
		encodedB, errB := json.Marshal(b)
		return errA == nil && errB == nil && a.GlobalServiceID == b.GlobalServiceID && bytes.Equal(encodedA, encodedB)
	})
}

// Decodes a table; false, logged, when it does not decode, and false for
// an empty payload.
func decodeTable(bsid int, table string, payload []byte, target any) bool {
	if len(payload) == 0 {
		return false
	}
	if err := json.Unmarshal(payload, target); err != nil {
		slog.Error("LLS table does not decode", "bsid", bsid, "table", table, "error", err)
		return false
	}
	return true
}
