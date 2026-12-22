// Package cache is aop-application-context-cache: it keeps the files of the
// broadcaster applications stored in a persistent way (ABNT NBR 25608,
// 10.1, STORED_AUTOSTART and STORED_PRESENT), removes them by STORED_REMOVE
// and @clearAppContextCacheDate, applies the quota and the eviction of
// ABNT NBR 25608, 10.3.3, and serves what it keeps over HTTP.
package cache

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/multisens/aop-cc/internal/carousel"
	"github.com/multisens/aop-cc/internal/emission"
	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Store keeps the files in Redis.
type Store interface {
	CachePut(ctx context.Context, appContextID string, serviceContextID string, path string,
		file storage.CachedFile, now time.Time, quota storage.Quota) (bool, storage.Evicted, error)
	CacheTouch(ctx context.Context, appContextID string, now time.Time) error
	CacheRemove(ctx context.Context, appContextID string) error
	CacheClearBefore(ctx context.Context, appContextID string, before time.Time) (int64, error)
	CacheFile(ctx context.Context, appContextID string, path string) (storage.CachedFile, bool, error)
	CachePaths(ctx context.Context, appContextID string) ([]string, error)
}

// Fetcher gets an object from the object proxy, by the URL of its event.
type Fetcher interface {
	Fetch(ctx context.Context, url string) (storage.CachedFile, error)
}

// Cache keeps what it subscribes to; the writes run in Run, in order.
type Cache struct {
	store   Store
	fetcher Fetcher
	quota   storage.Quota
	now     func() time.Time
	mu      sync.Mutex
	// globalServiceId of each serviceId, by the SLT of each RF channel.
	contexts    map[int]map[int]string
	balds       map[int][]entry
	descriptors map[int]emission.Descriptor
	stsids      map[int][]byte
	carousels   map[int]carousel.Carousel
	tuned       *int
	// By contentLocation, the objects of the tuned service on offer.
	available map[string]wireObjectEvent
	// By appId, the applications of the tuned service that editing commands
	// added to be stored and removed, until its next BALD.
	added   map[string]bool
	removed map[string]bool
	jobs    chan func(context.Context)
	// Called after each write and each change of the S-TSID, which may change
	// the use of the cache and what is missing from it.
	onChange func()
}

// An EntryPackage of the BALD, as far as the cache reads it.
type entry struct {
	AppID                    string     `json:"appId"`
	AppContextID             string     `json:"appContextId"`
	ControlCode              string     `json:"controlCode"`
	ClearAppContextCacheDate *time.Time `json:"clearAppContextCacheDate"`
}

type wireBald struct {
	EntryPackage []entry `json:"EntryPackage"`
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

type wireApplicationChange struct {
	ServiceContextID string `json:"serviceContextId"`
	AppID            string `json:"appId"`
	Change           string `json:"change"`
	Stored           bool   `json:"stored"`
}

type wireObjectEvent struct {
	ServiceID        int      `json:"serviceId"`
	ContentLocation  string   `json:"contentLocation"`
	URL              string   `json:"url"`
	AppContextIDList []string `json:"appContextIdList"`
}

const (
	storedAutostart = "STORED_AUTOSTART"
	storedPresent   = "STORED_PRESENT"
	storedRemove    = "STORED_REMOVE"
	changeRemoved   = "removed"
	queueLength     = 256
)

// New gives a Cache without anything received.
func New(store Store, fetcher Fetcher, quota storage.Quota, now func() time.Time) *Cache {
	return &Cache{
		store:       store,
		fetcher:     fetcher,
		quota:       quota,
		now:         now,
		contexts:    map[int]map[int]string{},
		balds:       map[int][]entry{},
		descriptors: map[int]emission.Descriptor{},
		stsids:      map[int][]byte{},
		carousels:   map[int]carousel.Carousel{},
		available:   map[string]wireObjectEvent{},
		added:       map[string]bool{},
		removed:     map[string]bool{},
		jobs:        make(chan func(context.Context), queueLength),
	}
}

// Filters are the topics the cache subscribes to.
func Filters() []string {
	return []string{
		topics.Tuned(),
		topics.LLSTableFilter(topics.SLT),
		topics.SLSFragmentFilter(topics.BALD),
		topics.SLSFragmentFilter(topics.STSID),
		topics.EmissionFilter(),
		topics.ObjectFilter(topics.ObjectAvailable),
		topics.ObjectFilter(topics.ObjectExpired),
		topics.PrivateBaseApplication(),
	}
}

// Receive takes a message of one of the Filters; an empty payload removes
// what the topic held.
func (c *Cache) Receive(topic string, payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if topic == topics.Tuned() {
		c.receiveTuning(payload)
		return
	}
	if topic == topics.PrivateBaseApplication() {
		c.receiveApplicationChange(payload)
		return
	}
	if bsid, table, isLls := topics.LLSTable(topic); isLls && table == topics.SLT {
		c.receiveSlt(bsid, payload)
		return
	}
	if serviceID, isEmission := topics.EmissionServiceID(topic); isEmission {
		c.receiveDescriptor(serviceID, payload)
		return
	}
	if serviceID, fragment, isSls := topics.SLSFragment(topic); isSls {
		c.receiveFragment(serviceID, fragment, payload)
		return
	}
	if serviceID, event, isObject := topics.ObjectEvent(topic); isObject {
		c.receiveObject(serviceID, event, payload)
		return
	}
	slog.Error("message ignored: not a topic of the cache", "topic", topic)
}

// Run does the writes in the order they were received, until ctx ends.
func (c *Cache) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-c.jobs:
			job(ctx)
			if c.onChange != nil {
				c.onChange()
			}
		}
	}
}

// OnChange registers the function called after each write of the cache and
// each change of the S-TSID; called before Run. It must not block nor call
// the cache.
func (c *Cache) OnChange(listener func()) {
	c.onChange = listener
}

// Complete is true when every object of the Application Context ID in the
// S-TSID of the tuned service, the parts of its entry packages included,
// is in the cache; files are the paths in the cache.
func (c *Cache) Complete(ctx context.Context, appContextID string) (bool, []string, error) {
	state, err := c.State(ctx, appContextID)
	return state.Complete, state.Files, err
}

// State is Complete with the paths of the S-TSID and of the entry packages
// in the cache that are missing from it.
func (c *Cache) State(ctx context.Context, appContextID string) (State, error) {
	paths, err := c.store.CachePaths(ctx, appContextID)
	if err != nil {
		return State{}, err
	}
	state := State{Files: paths, Missing: []string{}}
	objects := c.objectsOf(appContextID)
	for _, object := range objects {
		if !slices.Contains(paths, object.ContentLocation) {
			state.Missing = append(state.Missing, object.ContentLocation)
			continue
		}
		if object.ContentType != carousel.PackageType {
			continue
		}
		missing, err := c.missingParts(ctx, appContextID, object.ContentLocation, paths)
		if err != nil {
			return state, err
		}
		state.Missing = append(state.Missing, missing...)
	}
	state.Complete = len(objects) > 0 && len(state.Missing) == 0
	return state, nil
}

// File is a file of the cache, its read recorded as an access.
func (c *Cache) File(ctx context.Context, appContextID string, path string) (storage.CachedFile, bool, error) {
	file, found, err := c.store.CacheFile(ctx, appContextID, path)
	if err != nil || !found {
		return file, found, err
	}
	if err := c.store.CacheTouch(ctx, appContextID, c.now()); err != nil {
		slog.Error("last access of the cache not recorded", "appContextId", appContextID, "error", err)
	}
	return file, true, nil
}

func (c *Cache) receiveTuning(payload []byte) {
	c.tuned = nil
	c.available = map[string]wireObjectEvent{}
	c.forgetChanges()
	if len(payload) == 0 {
		return
	}
	var wire wireTuning
	if err := json.Unmarshal(payload, &wire); err != nil || wire.ServiceID == nil {
		slog.Error("tuning does not decode; no service tuned", "error", err)
		return
	}
	c.tuned = wire.ServiceID
	c.applyBald(*wire.ServiceID)
}

func (c *Cache) receiveSlt(bsid int, payload []byte) {
	delete(c.contexts, bsid)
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
	c.contexts[bsid] = services
}

func (c *Cache) receiveDescriptor(serviceID int, payload []byte) {
	delete(c.descriptors, serviceID)
	if len(payload) > 0 {
		descriptor, err := emission.Decode(payload)
		if err != nil {
			slog.Error("emission descriptor does not decode", "serviceId", serviceID, "error", err)
		} else {
			c.descriptors[serviceID] = descriptor
		}
	}
	c.rebuild(serviceID)
}

func (c *Cache) receiveFragment(serviceID int, fragment string, payload []byte) {
	switch fragment {
	case topics.STSID:
		delete(c.stsids, serviceID)
		if len(payload) > 0 {
			c.stsids[serviceID] = payload
		}
		c.rebuild(serviceID)
	case topics.BALD:
		c.receiveBald(serviceID, payload)
	default:
	}
}

func (c *Cache) receiveBald(serviceID int, payload []byte) {
	delete(c.balds, serviceID)
	if len(payload) == 0 {
		return
	}
	var wire wireBald
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("BALD does not decode", "serviceId", serviceID, "error", err)
		return
	}
	c.balds[serviceID] = wire.EntryPackage
	if c.tuned != nil && *c.tuned == serviceID {
		c.forgetChanges()
		c.applyBald(serviceID)
		c.admitAvailable(serviceID)
	}
}

// An application removed from its private base leaves the cache, unless
// another one of the BALD has its Application Context ID; one added to be
// stored is kept as those signaled as stored.
func (c *Cache) receiveApplicationChange(payload []byte) {
	var change wireApplicationChange
	if err := json.Unmarshal(payload, &change); err != nil {
		slog.Error("change of a private base does not decode", "error", err)
		return
	}
	if c.tuned == nil {
		return
	}
	serviceContextID, known := c.serviceContext(*c.tuned)
	if !known || serviceContextID != change.ServiceContextID {
		return
	}
	if change.Change != changeRemoved {
		delete(c.removed, change.AppID)
		c.added[change.AppID] = change.Stored
		c.admitAvailable(*c.tuned)
		return
	}
	c.removed[change.AppID] = true
	left, kept := map[string]bool{}, map[string]bool{}
	for _, item := range c.balds[*c.tuned] {
		if item.AppID == change.AppID {
			left[item.AppContextID] = true
		} else if !c.removed[item.AppID] {
			kept[item.AppContextID] = true
		}
	}
	for appContextID := range left {
		if !kept[appContextID] {
			c.remove(appContextID)
		}
	}
}

func (c *Cache) forgetChanges() {
	c.added = map[string]bool{}
	c.removed = map[string]bool{}
}

func (c *Cache) remove(appContextID string) {
	c.enqueue(func(ctx context.Context) {
		if err := c.store.CacheRemove(ctx, appContextID); err != nil {
			slog.Error("application context not removed from the cache", "appContextId", appContextID, "error", err)
		}
	})
}

func (c *Cache) receiveObject(serviceID int, name string, payload []byte) {
	if c.tuned == nil || *c.tuned != serviceID {
		return
	}
	var event wireObjectEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		slog.Error("object event does not decode", "serviceId", serviceID, "error", err)
		return
	}
	switch name {
	case topics.ObjectAvailable:
		c.available[event.ContentLocation] = event
		c.admitStored(serviceID, event)
	case topics.ObjectExpired:
		delete(c.available, event.ContentLocation)
	default:
	}
}

// The objects already on offer when an application starts to be stored,
// which have no other event until they expire and pass again.
func (c *Cache) admitAvailable(serviceID int) {
	for _, event := range c.available {
		c.admitStored(serviceID, event)
	}
}

// The admission: an object of the tuned service whose appContextIdList has
// the appContextId of an application of its BALD with STORED_AUTOSTART or
// STORED_PRESENT (ABNT NBR 25608, 10.1), or added to be stored, is fetched
// and kept, within the quota, unless its Last-Modified is before the
// @clearAppContextCacheDate of that application.
func (c *Cache) admitStored(serviceID int, event wireObjectEvent) {
	serviceContextID, known := c.serviceContext(serviceID)
	if !known {
		return
	}
	stored := map[string]*time.Time{}
	for _, item := range c.balds[serviceID] {
		storedCode := item.ControlCode == storedAutostart || item.ControlCode == storedPresent
		isKept := (storedCode || c.added[item.AppID]) && !c.removed[item.AppID]
		if isKept && slices.Contains(event.AppContextIDList, item.AppContextID) {
			stored[item.AppContextID] = item.ClearAppContextCacheDate
		}
	}
	if len(stored) == 0 {
		return
	}
	c.enqueue(func(ctx context.Context) {
		c.admit(ctx, event, serviceContextID, stored)
	})
}

// clearDates holds the @clearAppContextCacheDate of each Application
// Context ID, nil without one.
func (c *Cache) admit(ctx context.Context, event wireObjectEvent, serviceContextID string,
	clearDates map[string]*time.Time) {
	file, err := c.fetcher.Fetch(ctx, event.URL)
	if err != nil {
		slog.Error("object not fetched for the cache", "contentLocation", event.ContentLocation, "error", err)
		return
	}
	for appContextID, clearDate := range clearDates {
		if clearDate != nil && file.LastModified.Before(*clearDate) {
			continue
		}
		stored, evicted, err := c.store.CachePut(ctx, appContextID, serviceContextID, event.ContentLocation, file,
			c.now(), c.quota)
		switch {
		case err != nil:
			slog.Error("object not stored in the cache", "appContextId", appContextID,
				"contentLocation", event.ContentLocation, "error", err)
		case !stored:
			slog.Info("object refused by the quota of the cache", "appContextId", appContextID,
				"contentLocation", event.ContentLocation)
		default:
			slog.Debug("object stored in the cache", "appContextId", appContextID,
				"contentLocation", event.ContentLocation)
		}
		for _, gone := range evicted.AppContextIDs {
			slog.Info("application context evicted from the memory: oldest last access", "appContextId", gone)
		}
		if evicted.PrivateData > 0 {
			slog.Info("private data evicted from the memory: oldest last access", "count", evicted.PrivateData)
		}
	}
}

// STORED_REMOVE empties the context; @clearAppContextCacheDate removes the
// files of Last-Modified before it (ABNT NBR 25608, 10.1.2).
func (c *Cache) applyBald(serviceID int) {
	for _, item := range c.balds[serviceID] {
		appContextID := item.AppContextID
		if item.ControlCode == storedRemove {
			c.remove(appContextID)
			continue
		}
		if item.ClearAppContextCacheDate != nil {
			before := *item.ClearAppContextCacheDate
			c.enqueue(func(ctx context.Context) {
				removed, err := c.store.CacheClearBefore(ctx, appContextID, before)
				if err != nil {
					slog.Error("cache not cleared by date", "appContextId", appContextID, "error", err)
					return
				}
				if removed > 0 {
					slog.Info("cache cleared by @clearAppContextCacheDate", "appContextId", appContextID,
						"files", removed)
				}
			})
		}
	}
}

// The enumerated objects of the tuned service with the Application Context
// ID.
func (c *Cache) objectsOf(appContextID string) []carousel.Object {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tuned == nil {
		return nil
	}
	objects := []carousel.Object{}
	for _, object := range c.carousels[*c.tuned].Objects {
		if slices.Contains(object.AppContextIDs, appContextID) {
			objects = append(objects, object)
		}
	}
	return objects
}

// The parts of a cached entry package that are not in the cache; the
// package itself when it left it.
func (c *Cache) missingParts(ctx context.Context, appContextID string, location string, paths []string) ([]string,
	error) {
	file, found, err := c.store.CacheFile(ctx, appContextID, location)
	if err != nil {
		return nil, err
	}
	if !found {
		return []string{location}, nil
	}
	parts, err := carousel.Parts(file.ContentType, file.Body)
	if err != nil {
		return nil, err
	}
	missing := []string{}
	for _, part := range parts {
		if !slices.Contains(paths, part.ContentLocation) {
			missing = append(missing, part.ContentLocation)
		}
	}
	return missing, nil
}

// With the descriptor and the S-TSID, the carousel of the service. Called
// with the lock held.
func (c *Cache) rebuild(serviceID int) {
	delete(c.carousels, serviceID)
	if c.onChange != nil {
		defer c.onChange()
	}
	descriptor, hasDescriptor := c.descriptors[serviceID]
	stsid, hasStsid := c.stsids[serviceID]
	if !hasDescriptor || !hasStsid {
		return
	}
	built, err := carousel.Build(descriptor, stsid)
	if err != nil {
		slog.Error("carousel not built for the cache", "serviceId", serviceID, "error", err)
		return
	}
	c.carousels[serviceID] = built
}

// The globalServiceId of a serviceId, by any SLT. Called with the lock
// held.
func (c *Cache) serviceContext(serviceID int) (string, bool) {
	for _, services := range c.contexts {
		if serviceContextID, found := services[serviceID]; found {
			return serviceContextID, true
		}
	}
	return "", false
}

// A full queue drops the write, logged.
func (c *Cache) enqueue(job func(context.Context)) {
	select {
	case c.jobs <- job:
	default:
		slog.Error("cache write dropped: queue full")
	}
}
