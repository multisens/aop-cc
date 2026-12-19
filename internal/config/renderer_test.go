package config

import (
	"strings"
	"testing"
)

func TestRendererTypes(t *testing.T) {
	types, err := rendererTypes("LightType:center:*:front:500, WindType:NE:0")
	if err != nil || len(types) != 2 || types[0] != (RendererType{EffectType: "LightType", Location: "center:*:front",
		PreparationTimeMs: 500}) || types[1].Location != "NE" || types[1].PreparationTimeMs != 0 {
		t.Fatalf("types: %+v %v", types, err)
	}
	for _, invalid := range []string{"", "LightType", "SprayingType:N:0", "LightType::0", "LightType:N:-1",
		"LightType:N:x", "LightType:N:1,LightType:S:2", "LightType:center:0", "LightType:up:middle:front:0",
		"LightType:left:middle:0"} {
		if _, err := rendererTypes(invalid); err == nil || !strings.Contains(err.Error(), "RENDERER_TYPES") {
			t.Errorf("%q accepted: %v", invalid, err)
		}
	}
}

func TestLoadRenderer(t *testing.T) {
	t.Setenv("MQTT_HOST", "mqtt-broker")
	t.Setenv("RENDERER_TYPES", "FogEffect:right:middle:front:1000")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("DRIVER_ID", "Sim_1")
	if _, err := LoadRenderer(); err == nil || !strings.Contains(err.Error(), "DRIVER_ID") {
		t.Fatalf("DRIVER_ID outside the pattern accepted: %v", err)
	}
	t.Setenv("DRIVER_ID", "sim-1")
	settings, err := LoadRenderer()
	if err != nil || settings.DriverID != "sim-1" || settings.MQTTURL.Host != "mqtt-broker:1883" || len(settings.Types) != 1 {
		t.Fatalf("settings: %+v %v", settings, err)
	}
}
