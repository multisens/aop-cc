// Package storage writes the platform state of this service to Redis, only
// through the functions of the tv30 library (infra/redis/schema.json), which
// check the schema of each write.
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// App is the record of session:current-app.
type App struct {
	ServiceContextID string
	AppID            string
	Origin           string
	AppType          string
	EntryPointURL    string
}

// AppFile is a file of an Application Context ID in the S-TSID, as
// app:files:{serviceContextId} keeps it.
type AppFile struct {
	Location       string `json:"location"`
	ContentType    string `json:"contentType"`
	TransferLength int64  `json:"transferLength"`
}

// CachedFile is a file of the Application Context Cache.
type CachedFile struct {
	ContentType  string
	LastModified time.Time
	Body         []byte
}

// Quota is the limit of the cache: by DTV service context and in total, in
// bytes.
type Quota struct {
	ByService int64
	Total     int64
}

// CacheUsage is the use of the Application Context Cache, in bytes: by DTV
// service context and in total.
type CacheUsage struct {
	ByService map[string]int64
	Total     int64
}

// RemoteDevice is a registration of C.6.15.2 as tv3ws projects it in
// remote-device:{handle} (API version 2.0) or v100.0:remote-device:{handle}
// (100.0). State and DeviceID are empty in 2.0, which does not keep them.
type RemoteDevice struct {
	Handle         string
	DeviceID       string
	DeviceClass    string
	SupportedTypes []string
	State          string
}

// AnnouncedService is a record of services:announced: a Bootstrap
// Application of the Application Catalog, with its place among the items.
type AnnouncedService struct {
	GlobalServiceID  string          `json:"-"`
	Bsid             int             `json:"bsid"`
	ServiceID        int             `json:"serviceId"`
	MajorChannelNo   *int            `json:"majorChannelNo,omitempty"`
	MinorChannelNo   *int            `json:"minorChannelNo,omitempty"`
	MainAvOverTheAir bool            `json:"mainAvOverTheAir"`
	ReceptionQuality int             `json:"receptionQuality"`
	GroupingType     string          `json:"groupingType,omitempty"`
	Configuration    string          `json:"configuration"`
	Position         int             `json:"position"`
	GroupedUnder     string          `json:"groupedUnder,omitempty"`
	BAM              json.RawMessage `json:"bam"`
}

// Store is the Redis client of the service.
type Store struct {
	client *redis.Client
}

// The metadata of a cached file, as cache:meta:{appContextId} keeps it.
type cachedMeta struct {
	ContentType  string `json:"contentType"`
	LastModified int64  `json:"lastModified"`
	Size         int    `json:"size"`
}

// A command without a connection fails after one retry; one that is not
// answered, after the read timeout.
const (
	dialTimeout  = 2 * time.Second
	readTimeout  = 1500 * time.Millisecond
	writeTimeout = 1500 * time.Millisecond
	maxRetries   = 1
)

// The keys of the Application Catalog and of the running application, and
// the error of a key of another type.
const (
	announcedServicesKey = "services:announced"
	currentAppKey        = "session:current-app"
	wrongTypePrefix      = "WRONGTYPE"
	schemaRefusalPrefix  = "TV30SCHEMA "
)

// The API version whose registrations are prefixed, and the size of each
// SCAN step.
const (
	apiVersionV100 = "100.0"
	scanCount      = 500
)

// New gives a Store for the Redis at address (host:port).
func New(address string) *Store {
	client := redis.NewClient(&redis.Options{
		Addr:         address,
		DialTimeout:  dialTimeout,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		MaxRetries:   maxRetries,
	})
	return &Store{client: client}
}

// OriginRegister maps the origin of an application to the globalServiceId
// of its service in origins:associated.
func (s *Store) OriginRegister(ctx context.Context, origin string, serviceContextID string) error {
	return s.fcall(ctx, "tv30_origin_register", origin, serviceContextID)
}

// OriginRemove removes the origin from origins:associated.
func (s *Store) OriginRemove(ctx context.Context, origin string) error {
	return s.fcall(ctx, "tv30_origin_remove", origin)
}

// OriginsClear deletes origins:associated.
func (s *Store) OriginsClear(ctx context.Context) error {
	return s.fcall(ctx, "tv30_origins_clear")
}

// CurrentApp rewrites session:current-app with the running application.
func (s *Store) CurrentApp(ctx context.Context, app App) error {
	return s.fcall(ctx, "tv30_current_app",
		"serviceContextId", app.ServiceContextID,
		"appId", app.AppID,
		"origin", app.Origin,
		"appType", app.AppType,
		"entryPointUrl", app.EntryPointURL)
}

// ClearCurrentApp deletes session:current-app.
func (s *Store) ClearCurrentApp(ctx context.Context) error {
	return s.fcall(ctx, "tv30_current_app")
}

// CurrentAppRead reads session:current-app; false when no broadcaster
// application is running.
func (s *Store) CurrentAppRead(ctx context.Context) (App, bool, error) {
	fields, err := s.client.HGetAll(ctx, currentAppKey).Result()
	if err != nil {
		return App{}, false, err
	}
	if len(fields) == 0 {
		return App{}, false, nil
	}
	app := App{
		ServiceContextID: fields["serviceContextId"],
		AppID:            fields["appId"],
		Origin:           fields["origin"],
		AppType:          fields["appType"],
		EntryPointURL:    fields["entryPointUrl"],
	}
	return app, true, nil
}

// AppContexts rewrites app:contexts:{serviceContextId} with the
// appContextId of each appId; empty, it deletes the hash.
func (s *Store) AppContexts(ctx context.Context, serviceContextID string, contexts map[string]string) error {
	args := []string{serviceContextID}
	for _, appID := range slices.Sorted(maps.Keys(contexts)) {
		args = append(args, appID, contexts[appID])
	}
	return s.fcall(ctx, "tv30_app_contexts", args...)
}

// AppFiles rewrites app:files:{serviceContextId} with the files of each
// appContextId; empty, it deletes the hash.
func (s *Store) AppFiles(ctx context.Context, serviceContextID string, files map[string][]AppFile) error {
	args := []string{serviceContextID}
	for _, appContextID := range slices.Sorted(maps.Keys(files)) {
		list, err := json.Marshal(files[appContextID])
		if err != nil {
			return err
		}
		args = append(args, appContextID, string(list))
	}
	return s.fcall(ctx, "tv30_app_files", args...)
}

// AppSignalingClear deletes every app:contexts:* and app:files:*.
func (s *Store) AppSignalingClear(ctx context.Context) error {
	return s.fcall(ctx, "tv30_app_signaling_clear")
}

// AnnouncedServices rewrites services:announced with the records; none
// deletes it.
func (s *Store) AnnouncedServices(ctx context.Context, services []AnnouncedService) error {
	args := []string{}
	for _, service := range services {
		record, err := json.Marshal(service)
		if err != nil {
			return err
		}
		args = append(args, service.GlobalServiceID, string(record))
	}
	return s.fcall(ctx, "tv30_announced_services", args...)
}

// AnnouncedServicesRead reads services:announced, in the order of the
// position; a key of another type counts as empty.
func (s *Store) AnnouncedServicesRead(ctx context.Context) ([]AnnouncedService, error) {
	fields, err := s.client.HGetAll(ctx, announcedServicesKey).Result()
	if err != nil && strings.HasPrefix(err.Error(), wrongTypePrefix) {
		return []AnnouncedService{}, nil
	}
	if err != nil {
		return nil, err
	}
	services := []AnnouncedService{}
	for globalServiceID, encoded := range fields {
		var service AnnouncedService
		if err := json.Unmarshal([]byte(encoded), &service); err != nil {
			return nil, fmt.Errorf("%s of %s: %w", announcedServicesKey, globalServiceID, err)
		}
		service.GlobalServiceID = globalServiceID
		services = append(services, service)
	}
	slices.SortFunc(services, func(one AnnouncedService, other AnnouncedService) int {
		return one.Position - other.Position
	})
	return services, nil
}

// CachePut stores a file of an Application Context ID of a DTV service
// context; false when the quota or the total refuses it. evicted are the
// Application Context IDs that left the cache to make room.
func (s *Store) CachePut(ctx context.Context, appContextID string, serviceContextID string, path string,
	file CachedFile, now time.Time, quota Quota) (bool, []string, error) {
	meta, err := json.Marshal(cachedMeta{ContentType: file.ContentType, LastModified: file.LastModified.UnixMilli(),
		Size: len(file.Body)})
	if err != nil {
		return false, nil, err
	}
	values := []interface{}{appContextID, serviceContextID, path, string(meta), millis(now),
		strconv.FormatInt(quota.ByService, 10), strconv.FormatInt(quota.Total, 10), file.Body}
	reply, err := s.client.FCall(ctx, "tv30_cache_put", nil, values...).Slice()
	if err != nil {
		return false, nil, err
	}
	if len(reply) == 0 {
		return false, nil, fmt.Errorf("tv30_cache_put: empty reply")
	}
	stored, isInt := reply[0].(int64)
	if !isInt {
		return false, nil, fmt.Errorf("tv30_cache_put: reply %v", reply)
	}
	evicted := []string{}
	for _, item := range reply[1:] {
		evicted = append(evicted, fmt.Sprint(item))
	}
	return stored == 1, evicted, nil
}

// CacheTouch records a read of the Application Context ID.
func (s *Store) CacheTouch(ctx context.Context, appContextID string, now time.Time) error {
	return s.fcall(ctx, "tv30_cache_touch", appContextID, millis(now))
}

// CacheRemove takes the Application Context ID out of the cache.
func (s *Store) CacheRemove(ctx context.Context, appContextID string) error {
	return s.fcall(ctx, "tv30_cache_remove", appContextID)
}

// CacheClearBefore removes the files of the Application Context ID whose
// Last-Modified is before the instant; gives how many.
func (s *Store) CacheClearBefore(ctx context.Context, appContextID string, before time.Time) (int64, error) {
	return s.client.FCall(ctx, "tv30_cache_clear_before", nil, appContextID, millis(before)).Int64()
}

// CacheFile reads a cached file; false when it is not in the cache.
func (s *Store) CacheFile(ctx context.Context, appContextID string, path string) (CachedFile, bool, error) {
	encoded, err := s.client.HGet(ctx, cacheKey("meta", appContextID), path).Result()
	if errors.Is(err, redis.Nil) {
		return CachedFile{}, false, nil
	}
	if err != nil {
		return CachedFile{}, false, err
	}
	var meta cachedMeta
	if err := json.Unmarshal([]byte(encoded), &meta); err != nil {
		return CachedFile{}, false, err
	}
	body, err := s.client.HGet(ctx, cacheKey("body", appContextID), path).Bytes()
	if errors.Is(err, redis.Nil) {
		return CachedFile{}, false, nil
	}
	if err != nil {
		return CachedFile{}, false, err
	}
	file := CachedFile{ContentType: meta.ContentType, LastModified: time.UnixMilli(meta.LastModified), Body: body}
	return file, true, nil
}

// CachePaths are the paths of the cached files of the Application Context
// ID.
func (s *Store) CachePaths(ctx context.Context, appContextID string) ([]string, error) {
	return s.client.HKeys(ctx, cacheKey("meta", appContextID)).Result()
}

// CacheUsage sums the sizes in cache:meta:{appContextId} of every
// Application Context ID of cache:services, by its DTV service context.
func (s *Store) CacheUsage(ctx context.Context) (CacheUsage, error) {
	usage := CacheUsage{ByService: map[string]int64{}}
	services, err := s.client.HGetAll(ctx, "cache:services").Result()
	if err != nil {
		return CacheUsage{}, err
	}
	for appContextID, serviceContextID := range services {
		metas, err := s.client.HVals(ctx, cacheKey("meta", appContextID)).Result()
		if err != nil {
			return CacheUsage{}, err
		}
		for _, encoded := range metas {
			var meta cachedMeta
			if err := json.Unmarshal([]byte(encoded), &meta); err != nil {
				return CacheUsage{}, err
			}
			usage.ByService[serviceContextID] += int64(meta.Size)
			usage.Total += int64(meta.Size)
		}
	}
	return usage, nil
}

// PlatformCapabilities rewrites platform:capabilities with the attributes,
// by name.
func (s *Store) PlatformCapabilities(ctx context.Context, attributes map[string]string) error {
	args := []string{}
	for _, name := range slices.Sorted(maps.Keys(attributes)) {
		args = append(args, name, attributes[name])
	}
	return s.fcall(ctx, "tv30_platform_capabilities", args...)
}

// SensoryEffectRendererWrite rewrites
// sensory-effect-renderer:{rendererId} with the fields, by name.
func (s *Store) SensoryEffectRendererWrite(ctx context.Context, rendererID string, fields map[string]string) error {
	args := []string{rendererID}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		args = append(args, name, fields[name])
	}
	return s.fcall(ctx, "tv30_sensory_effect_renderer_write", args...)
}

// SensoryEffectRendererRemove deletes sensory-effect-renderer:{rendererId}.
func (s *Store) SensoryEffectRendererRemove(ctx context.Context, rendererID string) error {
	return s.fcall(ctx, "tv30_sensory_effect_renderer_remove", rendererID)
}

// SensoryEffectRenderersClear deletes every sensory-effect-renderer:*.
func (s *Store) SensoryEffectRenderersClear(ctx context.Context) error {
	return s.fcall(ctx, "tv30_sensory_effect_renderers_clear")
}

// RemoteDevice reads the registration of the handle in the API version
// (2.0 or 100.0); false when there is none.
func (s *Store) RemoteDevice(ctx context.Context, apiVersion string, handle string) (RemoteDevice, bool, error) {
	fields, err := s.client.HGetAll(ctx, remoteDeviceKey(apiVersion, handle)).Result()
	if err != nil {
		return RemoteDevice{}, false, err
	}
	if len(fields) == 0 {
		return RemoteDevice{}, false, nil
	}
	device := RemoteDevice{Handle: handle, DeviceID: fields["deviceId"], DeviceClass: fields["deviceClass"], State: fields["state"]}
	if err := json.Unmarshal([]byte(fields["supportedTypes"]), &device.SupportedTypes); err != nil {
		return RemoteDevice{}, false, fmt.Errorf("supportedTypes of %s: %w", handle, err)
	}
	return device, true, nil
}

// RemoteDeviceHandles are the handles of every registration of the API
// version.
func (s *Store) RemoteDeviceHandles(ctx context.Context, apiVersion string) ([]string, error) {
	prefix := remoteDeviceKey(apiVersion, "")
	handles := []string{}
	iterator := s.client.Scan(ctx, 0, prefix+"*", scanCount).Iterator()
	for iterator.Next(ctx) {
		handles = append(handles, strings.TrimPrefix(iterator.Val(), prefix))
	}
	return handles, iterator.Err()
}

// IsSchemaRefusal tells a refusal of the function by the schema, with
// nothing written, from another failure.
func IsSchemaRefusal(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), schemaRefusalPrefix)
}

// Close closes the client.
func (s *Store) Close() error {
	return s.client.Close()
}

func (s *Store) fcall(ctx context.Context, function string, args ...string) error {
	values := make([]interface{}, len(args))
	for i, arg := range args {
		values[i] = arg
	}
	return s.client.FCall(ctx, function, nil, values...).Err()
}

// remote-device:{handle} in 2.0, v100.0:remote-device:{handle} in 100.0.
func remoteDeviceKey(apiVersion string, handle string) string {
	if apiVersion == apiVersionV100 {
		return "v100.0:remote-device:" + handle
	}
	return "remote-device:" + handle
}

// cache:{kind}:{appContextId}, kind being meta or body.
func cacheKey(kind string, appContextID string) string {
	return "cache:" + kind + ":" + appContextID
}

func millis(instant time.Time) string {
	return strconv.FormatInt(instant.UnixMilli(), 10)
}
