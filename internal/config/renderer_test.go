package config

import (
	"strings"
	"testing"
)

func TestRendererTypes(t *testing.T) {
	types, err := rendererTypes("LightType:center:500, WindType:left:0")
	if err != nil || len(types) != 2 || types[0] != (RendererType{EffectType: "LightType", Location: "center",
		PreparationTimeMs: 500}) || types[1].PreparationTimeMs != 0 {
		t.Fatalf("tipos: %+v %v", types, err)
	}
	for _, invalid := range []string{"", "LightType", "SprayingType:left:0", "LightType::0", "LightType:left:-1",
		"LightType:left:x", "LightType:a:1,LightType:b:2"} {
		if _, err := rendererTypes(invalid); err == nil || !strings.Contains(err.Error(), "RENDERER_TYPES") {
			t.Errorf("%q aceito: %v", invalid, err)
		}
	}
}

func TestLoadRenderer(t *testing.T) {
	t.Setenv("MQTT_HOST", "mqtt-broker")
	t.Setenv("RENDERER_TYPES", "FogEffect:right:1000")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("DRIVER_ID", "Sim_1")
	if _, err := LoadRenderer(); err == nil || !strings.Contains(err.Error(), "DRIVER_ID") {
		t.Fatalf("DRIVER_ID fora do padrao aceito: %v", err)
	}
	t.Setenv("DRIVER_ID", "sim-1")
	settings, err := LoadRenderer()
	if err != nil || settings.DriverID != "sim-1" || settings.MQTTURL.Host != "mqtt-broker:1883" || len(settings.Types) != 1 {
		t.Fatalf("configuracao: %+v %v", settings, err)
	}
}
