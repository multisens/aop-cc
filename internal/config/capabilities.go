package config

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// One attribute of the platform capabilities (ABNT NBR 25608, 7.7) read
// from the environment: the variable, the name of the attribute in
// Table 2 or Table 3, and how the value is checked and written.
type capability struct {
	variable  string
	attribute string
	required  bool
	convert   func(variable string, value string) (string, error)
}

// Table 2, "Receiver profile".
var receiverProfiles = []string{
	"builtInDisplay4K@60fps", "builtInDisplay4K@120fps", "builtInDisplay8K@60fps",
	"gateway4K@60fps", "gateway4K@120fps", "gateway8K@60fps",
	"setTopBox4K@60fps", "setTopBox4K@120fps", "setTopBox8K@60fps",
}

// Table 3, "Network interface type".
var interfaceTypes = []string{"wired", "wireless"}

// IETF RFC 9562, in lowercase: version 1 to 8 and the variant of the RFC.
var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// <width>x<height>, both positive.
var sizePattern = regexp.MustCompile(`^([1-9][0-9]*)x([1-9][0-9]*)$`)

// The named rows of Table 2 and, of Table 3, the network and the friendly
// name. The available memory is not configured: it comes from the cache.
var capabilities = []capability{
	{variable: "BRAND_NAME", attribute: "manufacturer", required: true, convert: text},
	{variable: "MODEL", attribute: "model", required: true, convert: text},
	{variable: "FRIENDLY_NAME", attribute: "friendlyName", required: true, convert: text},
	{variable: "OPERATING_SYSTEM", attribute: "operatingSystem", convert: text},
	{variable: "OPERATING_SYSTEM_VERSION", attribute: "operatingSystemVersion", convert: text},
	{variable: "VERSION_PRP", attribute: "versionPRP", convert: text},
	{variable: "RECEIVER_UUID", attribute: "receiverUUID", convert: receiverUUID},
	{variable: "VERSION_TV30_AOP", attribute: "versionTV30AoP", convert: text},
	{variable: "PHYSICAL_SCREEN_SIZE", attribute: "physicalScreenSize", convert: size},
	{variable: "SCREEN_GRAPHIC_SIZE", attribute: "screenGraphicSize", convert: size},
	{variable: "SCREEN_SIZE", attribute: "screenSize", convert: size},
	{variable: "VIDEO_REFRESH_RATE", attribute: "videoRefreshRate", convert: positiveInteger},
	{variable: "INPUT_DEVICES", attribute: "inputDevices", convert: list},
	{variable: "RECEIVER_PROFILE", attribute: "receiverProfile", convert: oneOf(receiverProfiles)},
	{variable: "HAS_INTERNET_CONNECTIVITY", attribute: "hasInternetConnectivity", convert: boolean},
	{variable: "HAS_NETWORK_CONNECTIVITY", attribute: "hasNetworkConnectivity", convert: boolean},
	{variable: "INTERFACE_NETWORK_CONNECTIVITY", attribute: "interfaceNetworkConnectivity", convert: boolean},
	{variable: "INTERFACE_INTERNET_CONNECTIVITY", attribute: "interfaceInternetConnectivity", convert: boolean},
	{variable: "INTERFACE_TYPE", attribute: "interfaceType", convert: oneOf(interfaceTypes)},
}

// loadCapabilities gives the configured attributes, by attribute name, as
// platform:capabilities keeps them. An attribute without a value is absent;
// BRAND_NAME, MODEL and FRIENDLY_NAME are required.
func loadCapabilities(getenv func(string) string) (map[string]string, error) {
	attributes := map[string]string{}
	for _, entry := range capabilities {
		value := getenv(entry.variable)
		if value == "" {
			if entry.required {
				return nil, fmt.Errorf("%s is required", entry.variable)
			}
			continue
		}
		converted, err := entry.convert(entry.variable, value)
		if err != nil {
			return nil, err
		}
		attributes[entry.attribute] = converted
	}
	return attributes, nil
}

func text(_ string, value string) (string, error) {
	return value, nil
}

func receiverUUID(variable string, value string) (string, error) {
	if !uuidPattern.MatchString(value) {
		return "", fmt.Errorf("%s must be a lowercase UUID of IETF RFC 9562; got '%s'", variable, value)
	}
	return value, nil
}

// <width>x<height> gives {"width":<width>,"height":<height>}.
func size(variable string, value string) (string, error) {
	match := sizePattern.FindStringSubmatch(value)
	if match == nil {
		return "", fmt.Errorf("%s must be <width>x<height>, both positive integers; got '%s'", variable, value)
	}
	width, _ := strconv.Atoi(match[1])
	height, _ := strconv.Atoi(match[2])
	encoded, err := json.Marshal(map[string]int{"width": width, "height": height})
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func positiveInteger(variable string, value string) (string, error) {
	number, err := strconv.Atoi(value)
	if err != nil || number < 1 {
		return "", fmt.Errorf("%s must be a positive integer; got '%s'", variable, value)
	}
	return strconv.Itoa(number), nil
}

// A comma-separated list gives a JSON list of texts, none empty.
func list(variable string, value string) (string, error) {
	items := strings.Split(value, ",")
	for i, item := range items {
		items[i] = strings.TrimSpace(item)
		if items[i] == "" {
			return "", fmt.Errorf("%s must be a comma-separated list without empty items; got '%s'", variable,
				value)
		}
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func boolean(variable string, value string) (string, error) {
	if value != "true" && value != "false" {
		return "", fmt.Errorf("%s must be true or false; got '%s'", variable, value)
	}
	return value, nil
}

func oneOf(values []string) func(variable string, value string) (string, error) {
	return func(variable string, value string) (string, error) {
		if !slices.Contains(values, value) {
			return "", fmt.Errorf("%s must be one of %s; got '%s'", variable, strings.Join(values, ", "), value)
		}
		return value, nil
	}
}
