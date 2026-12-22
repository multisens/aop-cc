// Package topics builds the names of the topics this service publishes and
// subscribes: the transport layer ones and the ones of
// aop-application-lifecycle-manager, aop-sensory-effect-manager and
// ginga-ncl-remote-device-manager.
package topics

import (
	"fmt"
	"strconv"
	"strings"
)

// LLS table names, the last level of <lls>/{bsid}/{table}.
const (
	SLT  = "slt"
	BAMT = "bamt"
)

// SLS fragment names this service subscribes to.
const (
	STSID = "stsid"
	USBD  = "usbd"
	BALD  = "bald"
	MPD   = "mpd"
)

// Object events of 5.6.
const (
	ObjectAvailable = "available"
	ObjectExpired   = "expired"
)

const (
	llsBase           = "tlm/lls"
	slsBase           = "tlm/sls"
	tlBase            = "tlm"
	servicesTopic     = "aop/services"
	lifecycleBase     = "aop/application-lifecycle-manager"
	remoteDevicesBase = "aop/remote-devices"
	remoteEffectsBase = remoteDevicesBase + "/sensory-effect"
	effectsBase       = "aop/sensory-effect-manager/renderers"
	localEffectsBase  = "aop/sensory-effect-renderers"
	privateBaseBase   = "aop/private-base-manager"
	editingEventTopic = "video/event"
	docLevel          = "doc"
	docNodesLeaf      = "nodes"
	docDevicesLevel   = "devices"
	docEffectsLeaf    = "effects"
	docEditLeaf       = "edit"
	docEditResultLeaf = "result"
	docEditStoredLeaf = "stored"
	actionLeaf        = "actionNotification"
	valueLeaf         = "value"
	reportLeaf        = "eventNotification"
	attributionEvent  = "attributionEvent"
	// The deepest topic below {doc} the Ginga-NCL engine hears, leaf
	// included.
	docDepth = 16
	// The shallowest action on a media node: body, node, event and leaf.
	shallowestAction = 4
	// The shallowest value of a property of a media node: body, node,
	// property, event and leaf.
	shallowestValue = 5
)

// DocTopic is a topic of the document of an NCL application, below
// aop/{service}/{app}/doc; Levels are the levels below it.
type DocTopic struct {
	Service string
	App     string
	Levels  []string
}

// slsFragments are the metadataURI values that have a topic.
var slsFragments = map[string]bool{
	"usbd":  true,
	"stsid": true,
	"mpd":   true,
	"bald":  true,
	"prrd":  true,
}

// LLS is <lls>/{bsid}/{table}.
func LLS(bsid int, table string) string {
	return fmt.Sprintf("%s/%d/%s", llsBase, bsid, table)
}

// LLSPrefix is the prefix of every LLS topic.
func LLSPrefix() string {
	return llsBase + "/"
}

// SLS is <sls>/{serviceId}/{fragment}; false for a fragment without topic.
func SLS(serviceID int, fragment string) (string, bool) {
	if !slsFragments[fragment] {
		return "", false
	}
	return fmt.Sprintf("%s/%d/%s", slsBase, serviceID, fragment), true
}

// LLSFilter is the subscription filter of every LLS topic.
func LLSFilter() string {
	return llsBase + "/#"
}

// LLSTableFilter is the subscription filter of a table of every RF
// channel: <lls>/+/{table}.
func LLSTableFilter(table string) string {
	return fmt.Sprintf("%s/+/%s", llsBase, table)
}

// LLSTable is the bsid and the table of an <lls> topic; false for any
// other topic.
func LLSTable(topic string) (int, string, bool) {
	suffix, found := strings.CutPrefix(topic, LLSPrefix())
	if !found {
		return 0, "", false
	}
	bsidSegment, table, found := strings.Cut(suffix, "/")
	if !found {
		return 0, "", false
	}
	bsid, err := strconv.Atoi(bsidSegment)
	if err != nil {
		return 0, "", false
	}
	return bsid, table, true
}

// SLSFilter is the subscription filter of every SLS topic.
func SLSFilter() string {
	return slsBase + "/#"
}

// AnySLSPrefix is the prefix of every SLS topic of every service.
func AnySLSPrefix() string {
	return slsBase + "/"
}

// SLSServiceID is the serviceId of an <sls> topic; false for any other
// topic.
func SLSServiceID(topic string) (int, bool) {
	suffix, found := strings.CutPrefix(topic, AnySLSPrefix())
	if !found {
		return 0, false
	}
	serviceSegment, _, _ := strings.Cut(suffix, "/")
	serviceID, err := strconv.Atoi(serviceSegment)
	if err != nil {
		return 0, false
	}
	return serviceID, true
}

// SLSFragmentFilter is the subscription filter of a fragment of every
// service: <sls>/+/{fragment}.
func SLSFragmentFilter(fragment string) string {
	return fmt.Sprintf("%s/+/%s", slsBase, fragment)
}

// SLSFragment is the serviceId and the fragment of an <sls> topic; false
// for any other topic.
func SLSFragment(topic string) (int, string, bool) {
	serviceID, found := SLSServiceID(topic)
	if !found {
		return 0, "", false
	}
	return serviceID, topic[strings.LastIndex(topic, "/")+1:], true
}

// SLSPrefix is the prefix of every SLS topic of a service.
func SLSPrefix(serviceID int) string {
	return fmt.Sprintf("%s/%d/", slsBase, serviceID)
}

// EmissionPrefix is the prefix of every <tl>/emission topic.
func EmissionPrefix() string {
	return tlBase + "/emission/"
}

// Emission is <tl>/emission/{serviceId}.
func Emission(serviceID int) string {
	return fmt.Sprintf("%s%d", EmissionPrefix(), serviceID)
}

// EmissionFilter is the subscription filter of every <tl>/emission topic.
func EmissionFilter() string {
	return EmissionPrefix() + "+"
}

// EmissionServiceID is the serviceId of an <tl>/emission topic; false for
// any other topic.
func EmissionServiceID(topic string) (int, bool) {
	suffix, found := strings.CutPrefix(topic, EmissionPrefix())
	if !found {
		return 0, false
	}
	serviceID, err := strconv.Atoi(suffix)
	if err != nil {
		return 0, false
	}
	return serviceID, true
}

// Media is <tl>/media: the media of the tuned service for the Persistent
// Media Player, retained.
func Media() string {
	return tlBase + "/media"
}

// Tuned is <tl>/tuned.
func Tuned() string {
	return tlBase + "/tuned"
}

// Object is <tl>/object/{serviceId}/{event}.
func Object(serviceID int, event string) string {
	return fmt.Sprintf("%s/object/%d/%s", tlBase, serviceID, event)
}

// ObjectFilter is the subscription filter of an object event of every
// service: <tl>/object/+/{event}.
func ObjectFilter(event string) string {
	return fmt.Sprintf("%s/object/+/%s", tlBase, event)
}

// ObjectEvent is the serviceId and the event of an object event topic;
// false for any other topic.
func ObjectEvent(topic string) (int, string, bool) {
	suffix, found := strings.CutPrefix(topic, tlBase+"/object/")
	if !found {
		return 0, "", false
	}
	serviceSegment, event, found := strings.Cut(suffix, "/")
	if !found {
		return 0, "", false
	}
	serviceID, err := strconv.Atoi(serviceSegment)
	if err != nil {
		return 0, "", false
	}
	return serviceID, event, true
}

// ApplicationState is the change of state of an application, not
// retained.
func ApplicationState() string {
	return lifecycleBase + "/application-state"
}

// GraphicsApplication is the broadcaster application of the graphics
// layer, retained; empty is the Bootstrap Application.
func GraphicsApplication() string {
	return lifecycleBase + "/graphics-application"
}

// PresentApplications is the list of the PRESENT and STORED_PRESENT
// applications of the tuned service, retained.
func PresentApplications() string {
	return lifecycleBase + "/present-applications"
}

// EndRequest is the request of the viewer to end the running application.
func EndRequest() string {
	return lifecycleBase + "/end-request"
}

// StartRequest is the request to start an application of the tuned service.
func StartRequest() string {
	return lifecycleBase + "/start-request"
}

// PrivateBases is the notice that the private bases of a DTV service context
// changed in storage.
func PrivateBases() string {
	return privateBaseBase + "/bases"
}

// PrivateBaseApplication is the notice that an editing command added an
// application to a private base or removed it.
func PrivateBaseApplication() string {
	return privateBaseBase + "/application"
}

// EditingEvent is an editing command of the DASH stream of the tuned
// service (ABNT NBR 25608, A.3.22.2), as the player received it.
func EditingEvent() string {
	return editingEventTopic
}

// Scan is <tl>/scan.
func Scan() string {
	return tlBase + "/scan"
}

// Services is the list of the Bootstrap Applications of the Application
// Catalog, in the order of presentation, retained.
func Services() string {
	return servicesTopic
}

// RemoteDevicesCleared is the notice of tv3ws that it started with no
// registration of an API version.
func RemoteDevicesCleared() string {
	return remoteDevicesBase + "/cleared"
}

// RemoteEffectRegistry is the change of a registration of the
// sensory-effect class, published by tv3ws.
func RemoteEffectRegistry() string {
	return remoteEffectsBase + "/registry"
}

// RemoteEffectFromDeviceFilter is the subscription filter of what every
// device of the sensory-effect class sends, relayed by tv3ws.
func RemoteEffectFromDeviceFilter() string {
	return remoteEffectsBase + "/+/from-device"
}

// RemoteEffectFromDevice is the handle of a from-device topic; false for
// any other topic.
func RemoteEffectFromDevice(topic string) (string, bool) {
	return middleLevel(topic, remoteEffectsBase+"/", "/from-device")
}

// RemoteEffectToDevice is what tv3ws sends to the device of the handle.
func RemoteEffectToDevice(handle string) string {
	return remoteEffectsBase + "/" + handle + "/to-device"
}

// EffectRenderers is the change of the registry of renderers.
func EffectRenderers() string {
	return effectsBase
}

// EffectCommandFilter is the subscription filter of the requests of
// C.6.16.3, published by tv3ws.
func EffectCommandFilter() string {
	return effectsBase + "/+/command"
}

// EffectCommand is the rendererId of a command topic; false for any other
// topic.
func EffectCommand(topic string) (string, bool) {
	return middleLevel(topic, effectsBase+"/", "/command")
}

// EffectResult is the answer to a command of the renderer.
func EffectResult(rendererID string) string {
	return effectsBase + "/" + rendererID + "/result"
}

// LocalEffectRegistrationFilter is the subscription filter of the
// registration of every local renderer, retained.
func LocalEffectRegistrationFilter() string {
	return localEffectsBase + "/+/registration"
}

// LocalEffectRegistration is the registration of the local renderer.
func LocalEffectRegistration(driverID string) string {
	return localEffectsBase + "/" + driverID + "/registration"
}

// LocalEffectRegistrationDriver is the driverId of a registration topic;
// false for any other topic.
func LocalEffectRegistrationDriver(topic string) (string, bool) {
	return middleLevel(topic, localEffectsBase+"/", "/registration")
}

// LocalEffectEventsFilter is the subscription filter of the notifications
// of every local renderer.
func LocalEffectEventsFilter() string {
	return localEffectsBase + "/+/events"
}

// LocalEffectEvents are the notifications of the local renderer.
func LocalEffectEvents(driverID string) string {
	return localEffectsBase + "/" + driverID + "/events"
}

// LocalEffectEventsDriver is the driverId of an events topic; false for any
// other topic.
func LocalEffectEventsDriver(topic string) (string, bool) {
	return middleLevel(topic, localEffectsBase+"/", "/events")
}

// LocalEffectCommand is the command to the local renderer.
func LocalEffectCommand(driverID string) string {
	return localEffectsBase + "/" + driverID + "/command"
}

// RemoteDeviceEventsFilter is the subscription filter of the events of
// the remote-device event class (C.6.15.6) of every class, relayed by
// tv3ws.
func RemoteDeviceEventsFilter() string {
	return remoteDevicesBase + "/+/events"
}

// RemoteDeviceEventsClass is the class of an events topic; false for any
// other topic.
func RemoteDeviceEventsClass(topic string) (string, bool) {
	return middleLevel(topic, remoteDevicesBase+"/", "/events")
}

// RemoteDeviceRegistryFilter is the subscription filter of the changes of
// the registrations of every class, published by tv3ws.
func RemoteDeviceRegistryFilter() string {
	return remoteDevicesBase + "/+/registry"
}

// RemoteDeviceRegistryClass is the class of a registry topic; false for
// any other topic.
func RemoteDeviceRegistryClass(topic string) (string, bool) {
	return middleLevel(topic, remoteDevicesBase+"/", "/registry")
}

// RemoteDeviceFromDeviceFilter is the subscription filter of what every
// device of every class sends, relayed by tv3ws.
func RemoteDeviceFromDeviceFilter() string {
	return remoteDevicesBase + "/+/+/from-device"
}

// RemoteDeviceFromDevice is the class and the handle of a from-device
// topic; false for any other topic.
func RemoteDeviceFromDevice(topic string) (string, string, bool) {
	rest, found := strings.CutPrefix(topic, remoteDevicesBase+"/")
	if !found {
		return "", "", false
	}
	levels := strings.Split(rest, "/")
	if len(levels) != 3 || levels[0] == "" || levels[1] == "" || levels[2] != "from-device" {
		return "", "", false
	}
	return levels[0], levels[1], true
}

// RemoteDeviceToDevice is what tv3ws sends to the device of the handle, of
// the class.
func RemoteDeviceToDevice(deviceClass string, handle string) string {
	return remoteDevicesBase + "/" + deviceClass + "/" + handle + "/to-device"
}

// DocNodesFilter is the subscription filter of the node inventory of every
// NCL application, published by the Ginga-NCL engine.
func DocNodesFilter() string {
	return "aop/+/+/" + docLevel + "/" + docNodesLeaf
}

// DocEffectsFilter is the subscription filter of the instructions for the
// <effect> elements of every NCL application, published by the Ginga-NCL
// engine (A.4.8.1).
func DocEffectsFilter() string {
	return "aop/+/+/" + docLevel + "/" + docEffectsLeaf
}

// DocActionFilters are the subscription filters of the actions on the
// media nodes of every NCL application, at each depth the engine hears.
func DocActionFilters() []string {
	return docLeafFilters(shallowestAction, actionLeaf)
}

// DocValueFilters are the subscription filters of the values of the
// properties of the media nodes of every NCL application.
func DocValueFilters() []string {
	return docLeafFilters(shallowestValue, valueLeaf)
}

// ParseDoc splits a topic of the document of an NCL application; false for
// any other topic.
func ParseDoc(topic string) (DocTopic, bool) {
	levels := strings.Split(topic, "/")
	if len(levels) < 5 || levels[0] != "aop" || levels[3] != docLevel || levels[1] == "" || levels[2] == "" {
		return DocTopic{}, false
	}
	return DocTopic{Service: levels[1], App: levels[2], Levels: levels[4:]}, true
}

// IsDocNodes tells the node inventory from the other levels.
func (t DocTopic) IsDocNodes() bool {
	return len(t.Levels) == 1 && t.Levels[0] == docNodesLeaf
}

// IsEffects tells the instructions for the <effect> elements from the
// other levels.
func (t DocTopic) IsEffects() bool {
	return len(t.Levels) == 1 && t.Levels[0] == docEffectsLeaf
}

// IsAction tells an action on a node from the other levels.
func (t DocTopic) IsAction() bool {
	return len(t.Levels) > 0 && t.Levels[len(t.Levels)-1] == actionLeaf
}

// IsValue tells the value of a property of a node from the other levels.
func (t DocTopic) IsValue() bool {
	n := len(t.Levels)
	return n >= 2 && t.Levels[n-1] == valueLeaf && t.Levels[n-2] == attributionEvent
}

// DocDevices is the list of the available devices of the class, for the
// document of the application (A.3.20.3).
func DocDevices(service string, app string, deviceClass string) string {
	return docPrefix(service, app) + "/" + docDevicesLevel + "/" + deviceClass
}

// DocEdit is an editing command for the document of the application.
func DocEdit(service string, app string) string {
	return docPrefix(service, app) + "/" + docEditLeaf
}

// DocEditStored is an editing command for the document of an application
// that is not running.
func DocEditStored(service string, app string) string {
	return DocEdit(service, app) + "/" + docEditStoredLeaf
}

// DocEditResultFilter is the subscription filter of the result of each
// editing command of every NCL application, published by the Ginga-NCL
// engine.
func DocEditResultFilter() string {
	return "aop/+/+/" + docLevel + "/" + docEditLeaf + "/" + docEditResultLeaf
}

// IsEditResult tells the result of an editing command from the other
// levels.
func (t DocTopic) IsEditResult() bool {
	return len(t.Levels) == 2 && t.Levels[0] == docEditLeaf && t.Levels[1] == docEditResultLeaf
}

// DocReport is the report of a transition of an event of the node at the
// path below {doc}, of the interface label when not empty.
func DocReport(service string, app string, path string, label string, event string) string {
	topic := docPrefix(service, app) + "/" + path
	if label != "" {
		topic += "/" + label
	}
	return topic + "/" + event + "/" + reportLeaf
}

func docPrefix(service string, app string) string {
	return "aop/" + service + "/" + app + "/" + docLevel
}

// One filter for each depth below {doc}, from the shallowest to the
// deepest the engine hears, ending in the leaf.
func docLeafFilters(shallowest int, leaf string) []string {
	filters := []string{}
	for depth := shallowest; depth <= docDepth; depth++ {
		filters = append(filters, "aop/+/+/"+docLevel+strings.Repeat("/+", depth-1)+"/"+leaf)
	}
	return filters
}

// The single level between prefix and suffix; false when the topic does
// not have that form.
func middleLevel(topic string, prefix string, suffix string) (string, bool) {
	rest, found := strings.CutPrefix(topic, prefix)
	if !found {
		return "", false
	}
	level, found := strings.CutSuffix(rest, suffix)
	if !found || level == "" || strings.Contains(level, "/") {
		return "", false
	}
	return level, true
}
