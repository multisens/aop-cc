package appsignaling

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

// The state of each family as the functions would leave it, by
// globalServiceId.
type fakeStore struct {
	mu       sync.Mutex
	contexts map[string]map[string]string
	files    map[string]map[string][]storage.AppFile
	cleared  int
	refuse   bool
}

const (
	serviceID  = 1001
	bsid       = 10
	scid       = "urn:tv30:service:1001"
	waitPeriod = 10 * time.Millisecond
	waitTries  = 200
)

const slt = `{"Service":[{"serviceId":1001,"globalServiceId":"urn:tv30:service:1001"}]}`

const bald = `{"EntryPackage":[
	{"appId":"urn:tv30:app:a","appContextId":"urn:tv30:ctx:a"},
	{"appId":"urn:tv30:app:b","appContextId":"urn:tv30:ctx:b"},
	{"appId":"urn:tv30:app:a","appContextId":"urn:tv30:ctx:outro"}]}`

const stsid = `{"RS":[{"LS":[{"SrcFlow":{"EFDT":{"FDT-Instance":{
	"appContextIdList":["urn:tv30:ctx:a"],
	"File":[
		{"Content-Location":"index.html","Content-Type":"text/html","Transfer-Length":120},
		{"Content-Location":"shared.js","Content-Type":"text/javascript","Transfer-Length":40,
		 "appContextIdList":["urn:tv30:ctx:a","urn:tv30:ctx:b"]}]}}}}]}]}`

func newFakeStore() *fakeStore {
	return &fakeStore{
		contexts: map[string]map[string]string{},
		files:    map[string]map[string][]storage.AppFile{},
	}
}

func (s *fakeStore) AppContexts(ctx context.Context, serviceContextID string, contexts map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuse {
		return errors.New("TV30SCHEMA refused")
	}
	if len(contexts) == 0 {
		delete(s.contexts, serviceContextID)
		return nil
	}
	s.contexts[serviceContextID] = contexts
	return nil
}

func (s *fakeStore) AppFiles(ctx context.Context, serviceContextID string, files map[string][]storage.AppFile) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuse {
		return errors.New("TV30SCHEMA refused")
	}
	if len(files) == 0 {
		delete(s.files, serviceContextID)
		return nil
	}
	s.files[serviceContextID] = files
	return nil
}

func (s *fakeStore) AppSignalingClear(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleared++
	s.contexts = map[string]map[string]string{}
	s.files = map[string]map[string][]storage.AppFile{}
	return nil
}

func (s *fakeStore) snapshot() (map[string]map[string]string, map[string]map[string][]storage.AppFile) {
	s.mu.Lock()
	defer s.mu.Unlock()
	contexts, _ := json.Marshal(s.contexts)
	files, _ := json.Marshal(s.files)
	var contextsCopy map[string]map[string]string
	var filesCopy map[string]map[string][]storage.AppFile
	_ = json.Unmarshal(contexts, &contextsCopy)
	_ = json.Unmarshal(files, &filesCopy)
	return contextsCopy, filesCopy
}

func start(t *testing.T) (*Deriver, *fakeStore) {
	t.Helper()
	store := newFakeStore()
	deriver := New(store)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go deriver.Run(ctx)
	return deriver, store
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

func slsTopic(t *testing.T, fragment string) string {
	t.Helper()
	topic, known := topics.SLS(serviceID, fragment)
	if !known {
		t.Fatalf("no topic for %s", fragment)
	}
	return topic
}

func TestDerivedByGlobalServiceID(t *testing.T) {
	deriver, store := start(t)
	deriver.Receive(slsTopic(t, topics.BALD), []byte(bald))
	deriver.Receive(slsTopic(t, topics.STSID), []byte(stsid))
	// Without the SLT the globalServiceId is unknown: nothing is written.
	time.Sleep(5 * waitPeriod)
	if contexts, _ := store.snapshot(); len(contexts) != 0 {
		t.Fatalf("written before the SLT: %v", contexts)
	}

	deriver.Receive(topics.LLS(bsid, topics.SLT), []byte(slt))
	waitFor(t, func() bool {
		contexts, files := store.snapshot()
		return contexts[scid] != nil && files[scid] != nil
	})
	contexts, files := store.snapshot()
	wantContexts := map[string]string{"urn:tv30:app:a": "urn:tv30:ctx:a", "urn:tv30:app:b": "urn:tv30:ctx:b"}
	if !reflect.DeepEqual(contexts[scid], wantContexts) {
		t.Fatalf("contexts: %v", contexts[scid])
	}
	index := storage.AppFile{Location: "index.html", ContentType: "text/html", TransferLength: 120}
	shared := storage.AppFile{Location: "shared.js", ContentType: "text/javascript", TransferLength: 40}
	wantFiles := map[string][]storage.AppFile{
		"urn:tv30:ctx:a": {index, shared},
		"urn:tv30:ctx:b": {shared},
	}
	if !reflect.DeepEqual(files[scid], wantFiles) {
		t.Fatalf("files: %v", files[scid])
	}
	store.mu.Lock()
	cleared := store.cleared
	store.mu.Unlock()
	if cleared != 1 {
		t.Fatalf("boot cleanup: %d", cleared)
	}
}

func TestEmptyOrInvalidFragmentDeletes(t *testing.T) {
	deriver, store := start(t)
	deriver.Receive(topics.LLS(bsid, topics.SLT), []byte(slt))
	deriver.Receive(slsTopic(t, topics.BALD), []byte(bald))
	deriver.Receive(slsTopic(t, topics.STSID), []byte(stsid))
	waitFor(t, func() bool {
		contexts, files := store.snapshot()
		return contexts[scid] != nil && files[scid] != nil
	})

	deriver.Receive(slsTopic(t, topics.BALD), []byte{})
	deriver.Receive(slsTopic(t, topics.STSID), []byte("not json"))
	waitFor(t, func() bool {
		contexts, files := store.snapshot()
		return contexts[scid] == nil && files[scid] == nil
	})
}

func TestServiceLeavingTheSltIsDeleted(t *testing.T) {
	deriver, store := start(t)
	deriver.Receive(topics.LLS(bsid, topics.SLT), []byte(slt))
	deriver.Receive(slsTopic(t, topics.BALD), []byte(bald))
	waitFor(t, func() bool {
		contexts, _ := store.snapshot()
		return contexts[scid] != nil
	})

	renamed := `{"Service":[{"serviceId":1001,"globalServiceId":"urn:tv30:service:novo"}]}`
	deriver.Receive(topics.LLS(bsid, topics.SLT), []byte(renamed))
	waitFor(t, func() bool {
		contexts, _ := store.snapshot()
		return contexts[scid] == nil && contexts["urn:tv30:service:novo"] != nil
	})

	deriver.Receive(topics.LLS(bsid, topics.SLT), []byte{})
	waitFor(t, func() bool {
		contexts, _ := store.snapshot()
		return len(contexts) == 0
	})
}

func TestRefusedWriteIsRetriedByTheNextChange(t *testing.T) {
	deriver, store := start(t)
	store.mu.Lock()
	store.refuse = true
	store.mu.Unlock()
	deriver.Receive(topics.LLS(bsid, topics.SLT), []byte(slt))
	deriver.Receive(slsTopic(t, topics.BALD), []byte(bald))
	time.Sleep(5 * waitPeriod)

	store.mu.Lock()
	store.refuse = false
	store.mu.Unlock()
	deriver.Receive(slsTopic(t, topics.STSID), []byte(stsid))
	waitFor(t, func() bool {
		contexts, files := store.snapshot()
		return contexts[scid] != nil && files[scid] != nil
	})
}
