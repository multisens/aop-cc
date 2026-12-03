package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// services:announced as the function would leave it.
type fakeStore struct {
	mu       sync.Mutex
	services []storage.AnnouncedService
	writes   int
	failWith error
}

type fakePublisher struct {
	mu        sync.Mutex
	published [][]byte
}

const (
	waitPeriod = 10 * time.Millisecond
	waitTries  = 200
)

func (s *fakeStore) AnnouncedServices(ctx context.Context, services []storage.AnnouncedService) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failWith != nil {
		return s.failWith
	}
	s.writes++
	s.services = roundTrip(services)
	return nil
}

func (s *fakeStore) AnnouncedServicesRead(ctx context.Context) ([]storage.AnnouncedService, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failWith != nil {
		return nil, s.failWith
	}
	return roundTrip(s.services), nil
}

func (s *fakeStore) state() ([]storage.AnnouncedService, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.services, s.writes
}

func (s *fakeStore) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failWith = err
}

func (p *fakePublisher) Publish(ctx context.Context, topic string, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if topic == topics.Services() {
		p.published = append(p.published, payload)
	}
	return nil
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.published)
}

func (p *fakePublisher) last() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.published) == 0 {
		return ""
	}
	return string(p.published[len(p.published)-1])
}

// The records as Redis gives them back: through JSON.
func roundTrip(services []storage.AnnouncedService) []storage.AnnouncedService {
	copied := []storage.AnnouncedService{}
	for _, service := range services {
		encoded, _ := json.Marshal(service)
		var decoded storage.AnnouncedService
		_ = json.Unmarshal(encoded, &decoded)
		decoded.GlobalServiceID = service.GlobalServiceID
		copied = append(copied, decoded)
	}
	return copied
}

func list(numbers ...int) string {
	entries := []listedService{}
	for _, n := range numbers {
		entries = append(entries, listedService{ServiceContextID: gsidOf(n)})
	}
	encoded, _ := json.Marshal(entries)
	return string(encoded)
}

func receiveChannel(calculator *Calculator, c Channel) {
	slt, _ := json.Marshal(c.SLT)
	bamt, _ := json.Marshal(c.BAMT)
	calculator.Receive(topics.LLS(c.Bsid, topics.SLT), slt)
	calculator.Receive(topics.LLS(c.Bsid, topics.BAMT), bamt)
}

func scan(calculator *Calculator, bsids ...int) {
	marker, _ := json.Marshal(map[string]any{"completedAt": "2026-01-01T00:00:00Z", "rfChannels": bsids})
	calculator.Receive(topics.Scan(), marker)
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for range waitTries {
		if done() {
			return
		}
		time.Sleep(waitPeriod)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func start(t *testing.T, store *fakeStore) (*Calculator, *fakePublisher) {
	t.Helper()
	publisher := &fakePublisher{}
	calculator := New(store, publisher)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go calculator.Run(ctx)
	return calculator, publisher
}

func TestBootPublishesTheStoredCatalog(t *testing.T) {
	store := &fakeStore{services: Compute([]Channel{channel(70, []SLTService{svc(7, nil)}, nil)}, nil)}
	_, publisher := start(t, store)
	waitFor(t, "the list", func() bool {
		return publisher.last() == list(7)
	})
}

func TestScanWritesTheCatalogAndPublishesTheList(t *testing.T) {
	store := &fakeStore{}
	calculator, publisher := start(t, store)
	waitFor(t, "the boot list", func() bool {
		return publisher.last() == "[]"
	})
	receiveChannel(calculator, channel(10, []SLTService{svc(2, nil), svc(1, nil)}, nil))
	scan(calculator, 10)
	waitFor(t, "the list after the scan", func() bool {
		return publisher.last() == list(1, 2)
	})
	services, writes := store.state()
	if services[0].Bsid != 10 || services[0].Configuration != "Broadcast" || services[0].Position != 1 {
		t.Fatalf("record %+v", services[0])
	}
	published := publisher.count()
	scan(calculator, 10)
	scan(calculator, 10, 99)
	time.Sleep(5 * waitPeriod)
	if _, again := store.state(); again != writes || publisher.count() != published {
		t.Fatal("the same catalog, or a scan without the SLT of a channel, was written again")
	}
}

func TestFailureIsRetriedAtTheNextScan(t *testing.T) {
	store := &fakeStore{}
	calculator, publisher := start(t, store)
	waitFor(t, "the boot list", func() bool {
		return publisher.count() == 1
	})
	store.fail(errors.New("TV30SCHEMA tv30_announced_services: refused"))
	receiveChannel(calculator, channel(11, []SLTService{svc(3, onMajor(11))}, nil))
	scan(calculator, 11)
	time.Sleep(5 * waitPeriod)
	if publisher.count() != 1 {
		t.Fatal("published after a failure")
	}
	store.fail(nil)
	scan(calculator, 11)
	waitFor(t, "the list after the failure", func() bool {
		return publisher.last() == list(3)
	})
	services, _ := store.state()
	if !reflect.DeepEqual(ids(services), gsids(3)) {
		t.Fatalf("catalog %v", ids(services))
	}
}
