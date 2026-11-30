package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestCapabilitiesRequiredOnly(t *testing.T) {
	env := map[string]string{"BRAND_NAME": "Marca", "MODEL": "M1", "FRIENDLY_NAME": "Sala"}
	attributes, err := loadCapabilities(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"manufacturer": "Marca", "model": "M1", "friendlyName": "Sala"}
	if !reflect.DeepEqual(attributes, want) {
		t.Fatalf("attributes: %v", attributes)
	}
}

func TestCapabilitiesEveryAttribute(t *testing.T) {
	env := map[string]string{
		"BRAND_NAME": "Marca", "MODEL": "M1", "FRIENDLY_NAME": "Sala",
		"OPERATING_SYSTEM": "Linux", "OPERATING_SYSTEM_VERSION": "6.1", "VERSION_PRP": "1.0",
		"RECEIVER_UUID": "c3167a18-5dc5-4a6e-9b1d-3f2a7c5e8d10", "VERSION_TV30_AOP": "0.1",
		"PHYSICAL_SCREEN_SIZE": "1210x680", "SCREEN_GRAPHIC_SIZE": "1920x1080", "SCREEN_SIZE": "3840x2160",
		"VIDEO_REFRESH_RATE": "60", "INPUT_DEVICES": "keyboard, pointer", "RECEIVER_PROFILE": "setTopBox4K@60fps",
		"HAS_INTERNET_CONNECTIVITY": "true", "HAS_NETWORK_CONNECTIVITY": "true",
		"INTERFACE_NETWORK_CONNECTIVITY": "true", "INTERFACE_INTERNET_CONNECTIVITY": "false",
		"INTERFACE_TYPE": "wired",
	}
	attributes, err := loadCapabilities(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	checks := map[string]string{
		"screenSize":              `{"height":2160,"width":3840}`,
		"inputDevices":            `["keyboard","pointer"]`,
		"receiverProfile":         "setTopBox4K@60fps",
		"interfaceType":           "wired",
		"hasInternetConnectivity": "true",
		"videoRefreshRate":        "60",
	}
	for name, value := range checks {
		if attributes[name] != value {
			t.Errorf("%s=%q, expected %q", name, attributes[name], value)
		}
	}
	if len(attributes) != len(capabilities) {
		t.Errorf("%d attributes, expected %d", len(attributes), len(capabilities))
	}
}

func TestCapabilitiesRefused(t *testing.T) {
	base := map[string]string{"BRAND_NAME": "Marca", "MODEL": "M1", "FRIENDLY_NAME": "Sala"}
	cases := map[string]string{
		"FRIENDLY_NAME":            "",
		"RECEIVER_UUID":            "C3167A18-5DC5-4A6E-9B1D-3F2A7C5E8D10",
		"SCREEN_SIZE":              "3840*2160",
		"VIDEO_REFRESH_RATE":       "0",
		"INPUT_DEVICES":            "keyboard,,pointer",
		"RECEIVER_PROFILE":         "tv",
		"INTERFACE_TYPE":           "fiber",
		"HAS_NETWORK_CONNECTIVITY": "yes",
	}
	for variable, value := range cases {
		env := map[string]string{}
		for k, v := range base {
			env[k] = v
		}
		env[variable] = value
		_, err := loadCapabilities(func(k string) string { return env[k] })
		if err == nil || !strings.Contains(err.Error(), variable) {
			t.Errorf("%s=%q: %v", variable, value, err)
		}
	}
}
