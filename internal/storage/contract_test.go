package storage

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// Runs against a Redis with the tv30 library loaded, at TV30_REDIS_TEST
// (host:port); infra/redis/test/run.sh contract starts one.
func TestContractFunctions(t *testing.T) {
	address := os.Getenv("TV30_REDIS_TEST")
	if address == "" {
		t.Skip("TV30_REDIS_TEST not set")
	}
	ctx := context.Background()
	store := New(address)
	defer store.Close()

	origins := []string{
		"http://ctx-0123456789abcdef.apps.localhost:8081",
		"http://ctx-fedcba9876543210.tv30.example",
	}
	for _, origin := range origins {
		if err := store.OriginRegister(ctx, origin, "urn:tv30:service:1"); err != nil {
			t.Fatalf("origin %s refused: %v", origin, err)
		}
	}
	err := store.OriginRegister(ctx, "http://Ctx.apps.localhost", "urn:tv30:service:1")
	if err == nil || !strings.Contains(err.Error(), "TV30SCHEMA") {
		t.Fatalf("origin out of the schema accepted: %v", err)
	}
	if err := store.OriginRemove(ctx, origins[0]); err != nil {
		t.Fatal(err)
	}

	app := App{ServiceContextID: "urn:tv30:service:1", AppID: "urn:tv30:app:1", Origin: origins[1],
		AppType: "TV30-Ginga-NCL", EntryPointURL: origins[1] + "/main.ncl"}
	if err := store.CurrentApp(ctx, app); err != nil {
		t.Fatal(err)
	}
	running, found, err := store.CurrentAppRead(ctx)
	if err != nil || !found || running != app {
		t.Fatalf("running application read back: %+v %v %v", running, found, err)
	}
	empty := app
	empty.AppID = ""
	err = store.CurrentApp(ctx, empty)
	if err == nil || !strings.Contains(err.Error(), "TV30SCHEMA") {
		t.Fatalf("empty appId accepted: %v", err)
	}
	other := app
	other.AppType = "TV30-Other"
	err = store.CurrentApp(ctx, other)
	if err == nil || !strings.Contains(err.Error(), "TV30SCHEMA") {
		t.Fatalf("appType out of Table 10 accepted: %v", err)
	}
	if err := store.ClearCurrentApp(ctx); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.CurrentAppRead(ctx); err != nil || found {
		t.Fatalf("running application after the clear: %v %v", found, err)
	}
	if err := store.OriginsClear(ctx); err != nil {
		t.Fatal(err)
	}

	capabilities := map[string]string{"manufacturer": "Marca", "model": "M1", "friendlyName": "Sala",
		"screenSize": `{"width":3840,"height":2160}`, "availableNonVolatileMemory": "112"}
	if err := store.PlatformCapabilities(ctx, capabilities); err != nil {
		t.Fatal(err)
	}
	err = store.PlatformCapabilities(ctx, map[string]string{"manufacturer": "Marca", "model": "M1"})
	if err == nil || !strings.Contains(err.Error(), "TV30SCHEMA") {
		t.Fatalf("capabilities without friendlyName accepted: %v", err)
	}

	contexts := map[string]string{"urn:tv30:app:1": "urn:tv30:ctx:a", "urn:tv30:app:2": "urn:tv30:ctx:b"}
	if err := store.AppContexts(ctx, "urn:tv30:service:1", contexts); err != nil {
		t.Fatal(err)
	}
	files := map[string][]AppFile{"urn:tv30:ctx:a": {{Location: "index.html", ContentType: "text/html", TransferLength: 120}}}
	if err := store.AppFiles(ctx, "urn:tv30:service:1", files); err != nil {
		t.Fatal(err)
	}
	err = store.AppFiles(ctx, "urn:tv30:service:1", map[string][]AppFile{"urn:tv30:ctx:a": {{ContentType: "text/html"}}})
	if err == nil || !strings.Contains(err.Error(), "TV30SCHEMA") {
		t.Fatalf("file without location accepted: %v", err)
	}
	if err := store.AppContexts(ctx, "urn:tv30:service:1", map[string]string{}); err != nil {
		t.Fatal(err)
	}
	if err := store.AppSignalingClear(ctx); err != nil {
		t.Fatal(err)
	}

	const appContextID = "urn:tv30:ctx:contract"
	file := CachedFile{ContentType: "text/html", LastModified: time.UnixMilli(1763000000000), Body: []byte("<p>\x00\xff</p>")}
	now := time.UnixMilli(1763000001000)
	if err := store.MemoryTotal(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	stored, evicted, err := store.CachePut(ctx, appContextID, "urn:tv30:service:1", "index.html", file, now,
		Quota{ByService: 1000, Total: 1000})
	if err != nil || !stored || len(evicted.AppContextIDs) != 0 || evicted.PrivateData != 0 {
		t.Fatalf("put: %v %v %v", stored, evicted, err)
	}
	stored, _, err = store.CachePut(ctx, appContextID, "urn:tv30:service:1", "big.bin", file, now,
		Quota{ByService: 10, Total: 1000})
	if err != nil || stored {
		t.Fatalf("over the quota: %v %v", stored, err)
	}
	read, found, err := store.CacheFile(ctx, appContextID, "index.html")
	if err != nil || !found || string(read.Body) != string(file.Body) || !read.LastModified.Equal(file.LastModified) ||
		read.ContentType != file.ContentType {
		t.Fatalf("read: %+v %v %v", read, found, err)
	}
	if _, found, err := store.CacheFile(ctx, appContextID, "nada"); err != nil || found {
		t.Fatalf("absent file: %v %v", found, err)
	}
	if paths, err := store.CachePaths(ctx, appContextID); err != nil || len(paths) != 1 {
		t.Fatalf("paths: %v %v", paths, err)
	}
	usage, err := store.CacheUsage(ctx)
	if err != nil || usage.ByService["urn:tv30:service:1"] != int64(len(file.Body)) || usage.Total != int64(len(file.Body)) {
		t.Fatalf("usage: %+v %v", usage, err)
	}
	if err := store.CacheTouch(ctx, appContextID, now); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.CacheClearBefore(ctx, appContextID, file.LastModified); err != nil || removed != 0 {
		t.Fatalf("clear before: %d %v", removed, err)
	}
	if err := store.CacheRemove(ctx, appContextID); err != nil {
		t.Fatal(err)
	}
}

// The registry of sensory effect renderers and the read of the
// registrations of C.6.15, as tv3ws projects them.
func TestContractSensoryEffects(t *testing.T) {
	address := os.Getenv("TV30_REDIS_TEST")
	if address == "" {
		t.Skip("TV30_REDIS_TEST not set")
	}
	ctx := context.Background()
	store := New(address)
	defer store.Close()

	const rendererID = "5d2e8f1a-3b4c-4d5e-9f6a-7b8c9d0e1f2a"
	const handle = "2b7f6c1e-4d3a-4f8b-9c2d-1e0f3a4b5c6d"
	renderer := map[string]string{"path": "remote", "handle": handle, "apiVersion": "2.0",
		"supportedTypes": `["SprayingEffect"]`, "capabilities": `[{"effectType":"SprayingEffect","state":"stopped"}]`}
	if err := store.SensoryEffectRendererWrite(ctx, rendererID, renderer); err != nil {
		t.Fatal(err)
	}
	renderer["supportedTypes"] = `["SprayingType"]`
	err := store.SensoryEffectRendererWrite(ctx, rendererID, renderer)
	if err == nil || !strings.Contains(err.Error(), "TV30SCHEMA") {
		t.Fatalf("type of Table A.41 accepted: %v", err)
	}
	if err := store.SensoryEffectRendererRemove(ctx, rendererID); err != nil {
		t.Fatal(err)
	}
	if err := store.SensoryEffectRenderersClear(ctx); err != nil {
		t.Fatal(err)
	}

	if err := store.fcall(ctx, "tv30_remote_device_write", handle, "deviceClass", "sensory-effect",
		"supportedTypes", `["WindType"]`, "url", "ws://localhost:40001", "registeredBy", "dispositivo-1"); err != nil {
		t.Fatal(err)
	}
	device, found, err := store.RemoteDevice(ctx, "2.0", handle)
	if err != nil || !found || device.DeviceClass != "sensory-effect" || len(device.SupportedTypes) != 1 {
		t.Fatalf("registration of 2.0: %+v %v %v", device, found, err)
	}
	handles, err := store.RemoteDeviceHandles(ctx, "2.0")
	if err != nil || len(handles) != 1 || handles[0] != handle {
		t.Fatalf("handles of 2.0: %v %v", handles, err)
	}
	if handles, err := store.RemoteDeviceHandles(ctx, "100.0"); err != nil || len(handles) != 0 {
		t.Fatalf("handles of 100.0: %v %v", handles, err)
	}
	if _, found, err := store.RemoteDevice(ctx, "100.0", handle); err != nil || found {
		t.Fatalf("registration of 100.0: %v %v", found, err)
	}
	if err := store.fcall(ctx, "tv30_remote_devices_clear"); err != nil {
		t.Fatal(err)
	}
}

// The Application Catalog: written whole, read in the order of the
// position, a record outside the schema refused.
func TestContractAnnouncedServices(t *testing.T) {
	address := os.Getenv("TV30_REDIS_TEST")
	if address == "" {
		t.Skip("TV30_REDIS_TEST not set")
	}
	ctx := context.Background()
	store := New(address)
	defer store.Close()

	const svg = `<svg xmlns="http://www.w3.org/2000/svg"/>`
	bam := func(globalServiceID string, appName string) json.RawMessage {
		encoded, _ := json.Marshal(map[string]any{"globalServiceId": globalServiceID, "appVersion": 1,
			"appName": appName, "appIcon": svg, "bannerIcon": svg, "backgroundColor": "#000000",
			"foregroundColor": "#ffffff"})
		return encoded
	}
	major := 10
	minor := 1
	services := []AnnouncedService{
		{GlobalServiceID: "urn:tv30:service:b", Bsid: 10, ServiceID: 2, MajorChannelNo: &major, MinorChannelNo: &minor,
			MainAvOverTheAir: true, ReceptionQuality: 80, GroupingType: "mandatoryGrouping",
			Configuration: "Broadcast", Position: 1, BAM: bam("urn:tv30:service:b", "B")},
		{GlobalServiceID: "urn:tv30:service:a", Bsid: 10, ServiceID: 1, MainAvOverTheAir: false,
			ReceptionQuality: 80, GroupingType: "mandatoryGrouping", Configuration: "Broadband", Position: 2,
			GroupedUnder: "urn:tv30:service:b", BAM: bam("urn:tv30:service:a", "A")},
	}
	if err := store.AnnouncedServices(ctx, services); err != nil {
		t.Fatal(err)
	}
	read, err := store.AnnouncedServicesRead(ctx)
	if err != nil || len(read) != 2 || read[0].GlobalServiceID != "urn:tv30:service:b" ||
		read[1].GroupedUnder != "urn:tv30:service:b" || *read[0].MajorChannelNo != major {
		t.Fatalf("read: %+v %v", read, err)
	}
	refused := services[:1]
	refused[0].Configuration = "Satellite"
	err = store.AnnouncedServices(ctx, refused)
	if !IsSchemaRefusal(err) {
		t.Fatalf("configuration outside the schema accepted: %v", err)
	}
	if err := store.AnnouncedServices(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if read, err := store.AnnouncedServicesRead(ctx); err != nil || len(read) != 0 {
		t.Fatalf("empty catalog: %+v %v", read, err)
	}
}

// The private bases through the functions of the library, read back.
func TestContractPrivateBases(t *testing.T) {
	address := os.Getenv("TV30_REDIS_TEST")
	if address == "" {
		t.Skip("TV30_REDIS_TEST not set")
	}
	ctx := context.Background()
	store := New(address)
	defer store.Close()
	const service, base = "urn:tv30:service:bases", "urn:tv30:ctx:bases"
	bases := map[string]PrivateBase{
		service: {State: "active", Applications: []PrivateApplication{}},
		base: {State: "open", Applications: []PrivateApplication{{AppID: "a", EntryPoint: "main.ncl",
			MinResources: []string{}, Files: []PrivateFile{{URI: "main.ncl"}}}}},
	}
	if err := store.PrivateBasesWrite(ctx, service, bases); err != nil {
		t.Fatal(err)
	}
	read, err := store.PrivateBases(ctx, service)
	if err != nil || !reflect.DeepEqual(read, bases) {
		t.Fatalf("bases read back: %+v %v", read, err)
	}
	contexts, err := store.PrivateBaseContexts(ctx)
	if err != nil || !slices.Contains(contexts, service) {
		t.Fatalf("contexts %v %v", contexts, err)
	}
	err = store.PrivateBasesWrite(ctx, service, map[string]PrivateBase{base: {State: "other",
		Applications: []PrivateApplication{}}})
	if !IsSchemaRefusal(err) {
		t.Fatalf("state out of Table 5 accepted: %v", err)
	}
	if err := store.PrivateBasePersist(ctx, base); err != nil {
		t.Fatal(err)
	}
	persisted, err := store.PersistedContexts(ctx)
	if err != nil || slices.Contains(persisted, base) {
		t.Fatalf("persisted outside the cache: %v %v", persisted, err)
	}
	document := BaseDocument{Original: DigestOf([]byte("a")), Document: `<ncl id="a"/>`, Saved: true}
	stored, _, err := store.PrivateBaseDocumentWrite(ctx, base, "a", document, time.Now(), Quota{ByService: 1000})
	if err != nil || !stored {
		t.Fatalf("document not stored: %v %v", stored, err)
	}
	edited, found, err := store.PrivateBaseDocument(ctx, base, "a")
	if err != nil || !found || edited != document {
		t.Fatalf("document read back: %+v %v %v", edited, found, err)
	}
	all, err := store.PrivateBaseDocuments(ctx, base)
	if err != nil || len(all) != 1 || all["a"] != document {
		t.Fatalf("documents read back: %+v %v", all, err)
	}
	if err := store.PrivateBaseDocumentRemove(ctx, base, "a"); err != nil {
		t.Fatal(err)
	}
	if err := store.PrivateBaseDocumentsRemove(ctx, base); err != nil {
		t.Fatal(err)
	}
	if _, found, err = store.PrivateBaseDocument(ctx, base, "a"); err != nil || found {
		t.Fatalf("document kept: %v %v", found, err)
	}
	if err := store.PrivateBasesWrite(ctx, service, nil); err != nil {
		t.Fatal(err)
	}
}
