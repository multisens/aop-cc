package capabilities

import (
	"context"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

type fakeStore struct {
	mu      sync.Mutex
	written map[string]string
	usage   storage.CacheUsage
}

const (
	scid       = "urn:tv30:service:1001"
	waitPeriod = 10 * time.Millisecond
	waitTries  = 200
)

const slt = `{"Service":[{"serviceId":1001,"globalServiceId":"urn:tv30:service:1001"}]}`

var configured = map[string]string{"manufacturer": "Marca", "model": "M1", "friendlyName": "Sala"}

var quota = storage.Quota{ByService: 112_000_000, Total: 500_000_000}

func (s *fakeStore) PlatformCapabilities(ctx context.Context, attributes map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.written = maps.Clone(attributes)
	return nil
}

func (s *fakeStore) CacheUsage(ctx context.Context) (storage.CacheUsage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.usage, nil
}

func (s *fakeStore) attribute(name string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, found := s.written[name]
	return value, found
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	for i := 0; i < waitTries; i++ {
		if condition() {
			return
		}
		time.Sleep(waitPeriod)
	}
	t.Fatal("condition not reached in time")
}

func TestBootWritesTheConfiguredWithoutMemory(t *testing.T) {
	store := &fakeStore{usage: storage.CacheUsage{ByService: map[string]int64{}}}
	writer := New(store, configured, quota)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go writer.Run(ctx)
	waitFor(t, func() bool {
		value, _ := store.attribute("friendlyName")
		return value == "Sala"
	})
	if _, found := store.attribute(memoryAttribute); found {
		t.Fatal("memory written without a current service")
	}
}

func TestMemoryOfTheCurrentServiceFollowsTheCache(t *testing.T) {
	store := &fakeStore{usage: storage.CacheUsage{ByService: map[string]int64{scid: 12_000_000}, Total: 12_000_000}}
	writer := New(store, configured, quota)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go writer.Run(ctx)
	writer.Receive(topics.LLS(10, topics.SLT), []byte(slt))
	writer.Receive(topics.Tuned(), []byte(`{"serviceId":1001,"rfChannelId":10,"tunedAt":"2026-11-30T12:00:00Z"}`))
	waitFor(t, func() bool {
		value, _ := store.attribute(memoryAttribute)
		return value == "100"
	})

	store.mu.Lock()
	store.usage = storage.CacheUsage{ByService: map[string]int64{scid: 1_000_000}, Total: 499_500_000}
	store.mu.Unlock()
	writer.CacheChanged()
	waitFor(t, func() bool {
		value, _ := store.attribute(memoryAttribute)
		return value == "0"
	})

	writer.Receive(topics.Tuned(), []byte{})
	waitFor(t, func() bool {
		_, found := store.attribute(memoryAttribute)
		return !found
	})
}

func TestAvailableIsTheSmallerAndNeverNegative(t *testing.T) {
	cases := []struct {
		usage storage.CacheUsage
		want  int64
	}{
		{storage.CacheUsage{ByService: map[string]int64{}}, 112},
		{storage.CacheUsage{ByService: map[string]int64{scid: 111_999_999}, Total: 111_999_999}, 0},
		{storage.CacheUsage{ByService: map[string]int64{}, Total: 450_000_000}, 50},
		{storage.CacheUsage{ByService: map[string]int64{scid: 200_000_000}, Total: 200_000_000}, 0},
	}
	for _, c := range cases {
		if got := availableMB(quota, c.usage, scid); got != c.want {
			t.Errorf("%+v: %d, expected %d", c.usage, got, c.want)
		}
	}
}
