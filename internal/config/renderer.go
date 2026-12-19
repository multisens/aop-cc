package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// RendererConfig is the checked environment of the simulated local
// renderer of sensory effects.
type RendererConfig struct {
	MQTTURL  *url.URL
	DriverID string
	Types    []RendererType
	LogLevel slog.Level
}

// RendererType is a type of Table C.81 the renderer simulates, with its
// location and its preparation time, in ms.
type RendererType struct {
	EffectType        string
	Location          string
	PreparationTimeMs int64
}

// The types of Table C.81.
var effectTypes = []string{"LightType", "ScentType", "WindType", "TemperatureType", "VibrationType",
	"SprayingEffect", "FogEffect"}

// The terms of an NCL 3D location (A.3.19), x, y and z, "*" matching any;
// and the (inter)cardinal coordinates, the other form of a location of
// Table A.45.
var (
	locationTerms = [][]string{
		{"left", "centerleft", "center", "centerright", "right"},
		{"top", "middle", "bottom"},
		{"front", "midway", "back"},
	}
	cardinalLocations = []string{"N", "NE", "E", "SE", "S", "SW", "W", "NW"}
)

// The term of an NCL 3D location that matches any.
const anyLocationTerm = "*"

// One level of a topic: lowercase letters, digits and '-'.
var driverIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// LoadRenderer reads MQTT_HOST, DRIVER_ID, RENDERER_TYPES and LOG_LEVEL.
// RENDERER_TYPES is a comma-separated list of <type>:<location>:<ms>, the
// location an NCL 3D location (x:y:z) or an (inter)cardinal coordinate.
func LoadRenderer() (RendererConfig, error) {
	mqttURL, err := mqttURL(os.Getenv("MQTT_HOST"))
	if err != nil {
		return RendererConfig{}, err
	}
	driverID := os.Getenv("DRIVER_ID")
	if !driverIDPattern.MatchString(driverID) {
		return RendererConfig{}, fmt.Errorf("DRIVER_ID must be lowercase letters, digits and '-'; got '%s'", driverID)
	}
	types, err := rendererTypes(os.Getenv("RENDERER_TYPES"))
	if err != nil {
		return RendererConfig{}, err
	}
	level, err := logLevel(os.Getenv("LOG_LEVEL"))
	if err != nil {
		return RendererConfig{}, err
	}
	return RendererConfig{MQTTURL: mqttURL, DriverID: driverID, Types: types, LogLevel: level}, nil
}

// <type>:<location>:<ms>, comma-separated, each type once; the type is
// before the first ':' and the ms after the last one.
func rendererTypes(value string) ([]RendererType, error) {
	if value == "" {
		return nil, fmt.Errorf("RENDERER_TYPES is required")
	}
	types := []RendererType{}
	seen := map[string]bool{}
	for _, item := range strings.Split(value, ",") {
		trimmed := strings.TrimSpace(item)
		effectType, rest, typed := strings.Cut(trimmed, ":")
		separator := strings.LastIndex(rest, ":")
		if !typed || separator < 0 || !slices.Contains(effectTypes, effectType) || seen[effectType] {
			return nil, fmt.Errorf("RENDERER_TYPES must be <type>:<location>:<ms>, each type of Table C.81 once; got '%s'",
				item)
		}
		location := rest[:separator]
		if !isLocation(location) {
			return nil, fmt.Errorf("RENDERER_TYPES: the location must be x:y:z or an (inter)cardinal coordinate; got '%s'",
				item)
		}
		millis, err := strconv.ParseInt(rest[separator+1:], 10, 64)
		if err != nil || millis < 0 {
			return nil, fmt.Errorf("RENDERER_TYPES: the preparation time must be a whole number of ms; got '%s'", item)
		}
		seen[effectType] = true
		types = append(types, RendererType{EffectType: effectType, Location: location, PreparationTimeMs: millis})
	}
	return types, nil
}

// Whether the location is an NCL 3D location or an (inter)cardinal
// coordinate.
func isLocation(location string) bool {
	if slices.Contains(cardinalLocations, location) {
		return true
	}
	terms := strings.Split(location, ":")
	if len(terms) != len(locationTerms) {
		return false
	}
	for i, term := range terms {
		if term != anyLocationTerm && !slices.Contains(locationTerms[i], term) {
			return false
		}
	}
	return true
}
