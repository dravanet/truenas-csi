package config

import (
	"testing"

	"gopkg.in/yaml.v2"
)

func TestCSIURLOnlyNASConfiguration(t *testing.T) {
	data := []byte(`
default:
  csiurl: 192.0.2.1:50051
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("failed validating config: %v", err)
	}

	nas := cfg["default"]
	if nas == nil {
		t.Fatal("default NAS was not parsed")
	}
	if nas.CSIURL != "192.0.2.1:50051" {
		t.Fatalf("unexpected csiurl: %q", nas.CSIURL)
	}
	if nas.Name() != "default" {
		t.Fatalf("unexpected NAS name: %q", nas.Name())
	}
}

func TestInvalidNASName(t *testing.T) {
	for _, name := range []string{"", "remote:nas"} {
		cfg := CSIConfiguration{
			name: &FreeNAS{CSIURL: "192.0.2.1:50051"},
		}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected an error for NAS name %q", name)
		}
	}
}

func TestInsecureSkipVerifyConfiguration(t *testing.T) {
	data := []byte(`
csiurl:
  csiurl: grpcs://192.0.2.1:50051
  insecureSkipVerify: true
legacy:
  apiurl: https://nas.example/api/v2.0
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("failed validating config: %v", err)
	}

	if !cfg["csiurl"].InsecureSkipVerify {
		t.Fatal("csiurl insecureSkipVerify was not parsed")
	}
	if cfg["legacy"].InsecureSkipVerify {
		t.Fatal("legacy insecureSkipVerify should default to false")
	}
}

func TestLegacyNASConfigurationStillParses(t *testing.T) {
	data := []byte(`
default:
  apiurl: http://nas.example/api/v2.0
  apikey: secret
  configurations:
    default:
      dataset: tank/csi
      deletePolicy: delete
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("failed validating config: %v", err)
	}

	if cfg["default"].CSIURL != "" {
		t.Fatal("unexpected csiurl on legacy NAS")
	}
	if len(cfg["default"].Configurations) != 1 {
		t.Fatalf("unexpected configurations: %v", cfg["default"].Configurations)
	}
}
