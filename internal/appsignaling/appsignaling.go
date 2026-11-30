// Package appsignaling is the part of aop-transport-layer-metadata-sls that
// derives, from the SLS of each service, what the access to the files of a
// Broadcaster Application consults (ABNT NBR 25608, C.6.4.7): the
// appContextId of each appId of the BALD and the files of each appContextId
// in the S-TSID. It writes them by globalServiceId, through the storage, in
// app:contexts:{serviceContextId} and app:files:{serviceContextId}.
package appsignaling

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"github.com/multisens/aop-cc/internal/storage"
	"github.com/multisens/aop-cc/internal/topics"
)

// Store writes what derives from the SLS.
type Store interface {
	AppContexts(ctx context.Context, serviceContextID string, contexts map[string]string) error
	AppFiles(ctx context.Context, serviceContextID string, files map[string][]storage.AppFile) error
	AppSignalingClear(ctx context.Context) error
}

// Deriver keeps what it subscribes to; the writes run in Run, in order.
type Deriver struct {
	store Store
	mu    sync.Mutex
	// globalServiceId of each serviceId, by the SLT of each RF channel.
	services map[int]map[int]string
	contexts map[int]map[string]string
	files    map[int]map[string][]storage.AppFile
	// The services whose state changed since the last write.
	dirty map[int]bool
	// The globalServiceId under which each service was last written.
	written map[int]string
	changed chan struct{}
}

// One write of the state of a service: the keys of a previous
// globalServiceId to delete and the state under the current one.
type write struct {
	serviceID        int
	previous         string
	serviceContextID string
	contexts         map[string]string
	files            map[string][]storage.AppFile
}

// ABNT NBR 25608, 10.1.2, Table 10: only the members read here.
type wireBald struct {
	EntryPackage []struct {
		AppID        string `json:"appId"`
		AppContextID string `json:"appContextId"`
	} `json:"EntryPackage"`
}

// ATSC A/331, A.3.3.2: only the members read here.
type wireStsid struct {
	RS []struct {
		LS []struct {
			SrcFlow struct {
				EFDT struct {
					Instance struct {
						AppContextIDList []string   `json:"appContextIdList"`
						File             []wireFile `json:"File"`
					} `json:"FDT-Instance"`
				} `json:"EFDT"`
			} `json:"SrcFlow"`
		} `json:"LS"`
	} `json:"RS"`
}

type wireFile struct {
	ContentLocation  string   `json:"Content-Location"`
	ContentType      string   `json:"Content-Type"`
	TransferLength   int64    `json:"Transfer-Length"`
	AppContextIDList []string `json:"appContextIdList"`
}

type wireSlt struct {
	Service []struct {
		ServiceID       *int   `json:"serviceId"`
		GlobalServiceID string `json:"globalServiceId"`
	} `json:"Service"`
}

// New gives a Deriver without anything received.
func New(store Store) *Deriver {
	return &Deriver{
		store:    store,
		services: map[int]map[int]string{},
		contexts: map[int]map[string]string{},
		files:    map[int]map[string][]storage.AppFile{},
		dirty:    map[int]bool{},
		written:  map[int]string{},
		changed:  make(chan struct{}, 1),
	}
}

// Filters are the topics the deriver subscribes to.
func Filters() []string {
	return []string{
		topics.LLSTableFilter(topics.SLT),
		topics.SLSFragmentFilter(topics.BALD),
		topics.SLSFragmentFilter(topics.STSID),
	}
}

// Receive takes a message of one of the Filters; an empty payload removes
// what the topic held, and one that does not decode counts as empty.
func (d *Deriver) Receive(topic string, payload []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if bsid, table, isLls := topics.LLSTable(topic); isLls && table == topics.SLT {
		d.receiveSlt(bsid, payload)
	} else if serviceID, fragment, isSls := topics.SLSFragment(topic); isSls && fragment == topics.BALD {
		d.contexts[serviceID] = contextsOf(serviceID, payload)
		d.dirty[serviceID] = true
	} else if isSls && fragment == topics.STSID {
		d.files[serviceID] = filesOf(serviceID, payload)
		d.dirty[serviceID] = true
	}
	d.signalChange()
}

// Run clears what a previous run wrote, then writes each change, until the
// context ends. A failed write is logged; the next change of the service
// rewrites its whole state.
func (d *Deriver) Run(ctx context.Context) {
	if err := d.store.AppSignalingClear(ctx); err != nil {
		slog.Error("app:contexts and app:files not cleared at boot", "error", err)
	}
	for {
		for _, pending := range d.takeWrites() {
			d.apply(ctx, pending)
		}
		select {
		case <-ctx.Done():
			return
		case <-d.changed:
		}
	}
}

// Called with the lock held.
func (d *Deriver) receiveSlt(bsid int, payload []byte) {
	for serviceID := range d.services[bsid] {
		d.dirty[serviceID] = true
	}
	delete(d.services, bsid)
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
			d.dirty[*service.ServiceID] = true
		}
	}
	d.services[bsid] = services
}

// The writes of the services that changed, in the order of the serviceId.
func (d *Deriver) takeWrites() []write {
	d.mu.Lock()
	defer d.mu.Unlock()
	writes := []write{}
	for _, serviceID := range slices.Sorted(maps.Keys(d.dirty)) {
		serviceContextID, known := d.serviceContext(serviceID)
		pending := write{serviceID: serviceID, serviceContextID: serviceContextID}
		if previous, wasWritten := d.written[serviceID]; wasWritten && previous != serviceContextID {
			pending.previous = previous
		}
		if known {
			pending.contexts = d.contexts[serviceID]
			pending.files = d.files[serviceID]
			d.written[serviceID] = serviceContextID
		} else {
			delete(d.written, serviceID)
		}
		writes = append(writes, pending)
	}
	d.dirty = map[int]bool{}
	return writes
}

func (d *Deriver) apply(ctx context.Context, pending write) {
	if pending.previous != "" {
		d.writeService(ctx, pending.serviceID, pending.previous, nil, nil)
	}
	if pending.serviceContextID != "" {
		d.writeService(ctx, pending.serviceID, pending.serviceContextID, pending.contexts, pending.files)
	}
}

func (d *Deriver) writeService(ctx context.Context, serviceID int, serviceContextID string,
	contexts map[string]string, files map[string][]storage.AppFile) {
	if err := d.store.AppContexts(ctx, serviceContextID, contexts); err != nil {
		slog.Error("app:contexts not written", "serviceId", serviceID, "serviceContextId", serviceContextID,
			"error", err)
	}
	if err := d.store.AppFiles(ctx, serviceContextID, files); err != nil {
		slog.Error("app:files not written", "serviceId", serviceID, "serviceContextId", serviceContextID,
			"error", err)
	}
}

// The globalServiceId of a serviceId, by any SLT. Called with the lock
// held.
func (d *Deriver) serviceContext(serviceID int) (string, bool) {
	for _, services := range d.services {
		if serviceContextID, found := services[serviceID]; found {
			return serviceContextID, true
		}
	}
	return "", false
}

func (d *Deriver) signalChange() {
	select {
	case d.changed <- struct{}{}:
	default:
	}
}

// The appContextId of the first EntryPackage of each appId; none when the
// BALD is absent or does not decode.
func contextsOf(serviceID int, payload []byte) map[string]string {
	contexts := map[string]string{}
	if len(payload) == 0 {
		return contexts
	}
	var wire wireBald
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("BALD does not decode; the service has no application", "serviceId", serviceID, "error", err)
		return contexts
	}
	for _, entry := range wire.EntryPackage {
		if _, seen := contexts[entry.AppID]; !seen {
			contexts[entry.AppID] = entry.AppContextID
		}
	}
	return contexts
}

// The files of each appContextId: those whose appContextIdList, of the flow
// and of the file together, has it; none when the S-TSID is absent or does
// not decode.
func filesOf(serviceID int, payload []byte) map[string][]storage.AppFile {
	files := map[string][]storage.AppFile{}
	if len(payload) == 0 {
		return files
	}
	var wire wireStsid
	if err := json.Unmarshal(payload, &wire); err != nil {
		slog.Error("S-TSID does not decode; the service has no application files", "serviceId", serviceID,
			"error", err)
		return files
	}
	for _, session := range wire.RS {
		for _, flow := range session.LS {
			instance := flow.SrcFlow.EFDT.Instance
			for _, file := range instance.File {
				contexts := slices.Concat(instance.AppContextIDList, file.AppContextIDList)
				slices.Sort(contexts)
				for _, appContextID := range slices.Compact(contexts) {
					files[appContextID] = append(files[appContextID], storage.AppFile{
						Location:       file.ContentLocation,
						ContentType:    file.ContentType,
						TransferLength: file.TransferLength,
					})
				}
			}
		}
	}
	return files
}
