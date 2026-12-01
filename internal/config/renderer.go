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

// One level of a topic: lowercase letters, digits and '-'.
var driverIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// LoadRenderer reads MQTT_HOST, DRIVER_ID, RENDERER_TYPES and LOG_LEVEL.
// RENDERER_TYPES is a comma-separated list of <type>:<location>:<ms>.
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

// <type>:<location>:<ms>, comma-separated, each type once.
func rendererTypes(value string) ([]RendererType, error) {
	if value == "" {
		return nil, fmt.Errorf("RENDERER_TYPES is required")
	}
	types := []RendererType{}
	seen := map[string]bool{}
	for _, item := range strings.Split(value, ",") {
		parts := strings.Split(strings.TrimSpace(item), ":")
		if len(parts) != 3 || !slices.Contains(effectTypes, parts[0]) || parts[1] == "" || seen[parts[0]] {
			return nil, fmt.Errorf("RENDERER_TYPES must be <type>:<location>:<ms>, each type of Table C.81 once; got '%s'",
				item)
		}
		millis, err := strconv.ParseInt(parts[2], 10, 64)
		if err != nil || millis < 0 {
			return nil, fmt.Errorf("RENDERER_TYPES: the preparation time must be a whole number of ms; got '%s'", item)
		}
		seen[parts[0]] = true
		types = append(types, RendererType{EffectType: parts[0], Location: parts[1], PreparationTimeMs: millis})
	}
	return types, nil
}
