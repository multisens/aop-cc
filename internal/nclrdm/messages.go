package nclrdm

import (
	"encoding/json"
	"fmt"
	"strconv"
)

// An event of the remote-device event class (C.6.15.6 (proposal v2),
// Table C.X5), with the handle and the API version of the registration,
// as tv3ws relays it.
type wireAvailability struct {
	EventType  string `json:"eventType"`
	ClassID    string `json:"classId"`
	DeviceID   string `json:"deviceId"`
	Handle     string `json:"handle"`
	APIVersion string `json:"apiVersion"`
}

// A change of a registration, or the notice that tv3ws started with no
// registration of the API version.
type wireRegistry struct {
	Event      string `json:"event"`
	Handle     string `json:"handle"`
	APIVersion string `json:"apiVersion"`
}

// A node of the inventory of the Ginga-NCL engine: DeviceID is the
// identifier of the device of a remote copy.
type wireNode struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	MIME     string `json:"mime"`
	Src      string `json:"src"`
	Device   string `json:"device"`
	DeviceID string `json:"deviceId"`
}

// An action of the engine on a node.
type wireAction struct {
	Action string `json:"action"`
}

// A device of the list of a class for the engine (A.3.20.4, A.3.5
// Table A.19).
type wireListedDevice struct {
	ID                string   `json:"id"`
	SupportedTypes    []string `json:"supportedTypes"`
	ScreenSize        string   `json:"screenSize,omitempty"`
	ScreenGraphicSize string   `json:"screenGraphicSize,omitempty"`
}

// A report to the engine on a remote copy.
type wireReport struct {
	Transition string `json:"transition"`
	Device     string `json:"device"`
}

// Table A.31.
type wireNodeMetadata struct {
	NodeID     string         `json:"nodeId"`
	NodeSrc    string         `json:"nodeSrc,omitempty"`
	AppID      string         `json:"appId"`
	Type       string         `json:"type"`
	Properties []wireProperty `json:"properties,omitempty"`
}

type wireProperty struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

// Table A.32.
type wireNodeAction struct {
	NodeID    string          `json:"nodeId"`
	Label     string          `json:"label,omitempty"`
	AppID     string          `json:"appId"`
	EventType string          `json:"eventType"`
	Action    string          `json:"action"`
	Value     json.RawMessage `json:"value,omitempty"`
}

// What a device sends: Table A.33, Table C.79 or a message of C.6.15.5 on
// the communication session.
type wireFromDevice struct {
	NodeID       string           `json:"nodeId"`
	Label        string           `json:"label"`
	EventType    string           `json:"eventType"`
	Transition   string           `json:"transition"`
	Capabilities []wireCapability `json:"capabilities"`
	Event        string           `json:"event"`
	Reason       string           `json:"reason"`
}

// Table C.78.
type wireCapabilityRequest struct {
	Capabilities []wireCapabilityName `json:"capabilities"`
}

type wireCapabilityName struct {
	Name string `json:"name"`
}

// A capability as Table C.79 informs it.
type wireCapability struct {
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
}

const (
	eventAvailable   = "available"
	eventUnavailable = "unavailable"
	eventCleared     = "cleared"
	eventUpdated     = "updated"

	eventSuffix       = "Event"
	presentationEvent = "presentation"
	preparationEvent  = "preparation"
	attributionEvent  = "attribution"
	actionStart       = "start"
	transitionPauses  = "pauses"
	transitionResumes = "resumes"
	srcProperty       = "src"

	// The capabilities of the <class_id> group of Table A.19.
	capabilityScreenSize        = "screenSize"
	capabilityScreenGraphicSize = "screenGraphicSize"

	// C.6.15.5: the session ended or was refused.
	sessionEnded   = "sessionEnded"
	sessionRefused = "sessionRefused"
)

// The events whose transition the engine takes from a device.
var reportedEvents = map[string]bool{presentationEvent: true, preparationEvent: true, attributionEvent: true}

// The Table C.78 request of the capabilities of the <class_id> group, which
// do not depend on a node type.
func capabilityRequest() wireCapabilityRequest {
	return wireCapabilityRequest{Capabilities: []wireCapabilityName{
		{Name: capabilityScreenSize},
		{Name: capabilityScreenGraphicSize},
	}}
}

// screenSizeOf reads a size of Table C.79 as the NCL list of Table A.19,
// width and height: the list itself or an array of two numbers.
func screenSizeOf(raw json.RawMessage) (string, error) {
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, nil
	}
	var pair []float64
	if err := json.Unmarshal(raw, &pair); err != nil || len(pair) != 2 {
		return "", fmt.Errorf("not a size: %s", raw)
	}
	width := strconv.FormatFloat(pair[0], 'f', -1, 64)
	height := strconv.FormatFloat(pair[1], 'f', -1, 64)
	return width + "," + height, nil
}
