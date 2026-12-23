package config

import (
	"crypto/ed25519"
	"encoding/base64"
	"testing"

	"gopkg.in/yaml.v2"
)

const testPrivateKey0 = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

func TestTCSIOnlyNASConfiguration(t *testing.T) {
	data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekey: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=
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
	if nas.TCSIAddress != "192.0.2.1:50051" {
		t.Fatalf("unexpected tcsiaddress: %q", nas.TCSIAddress)
	}
	if nas.Name() != "default" {
		t.Fatalf("unexpected NAS name: %q", nas.Name())
	}
}

func TestTCSIIgnoresConfigurations(t *testing.T) {
	data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekey: ` + testPrivateKey0 + `
  configurations:
    default: {}
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("failed validating config: %v", err)
	}
}

func TestLegacyConfigurationRequiresDataset(t *testing.T) {
	data := []byte(`
default:
  apiurl: http://nas.example/api/v2.0
  apikey: secret
  configurations:
    default:
      deletePolicy: delete
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected missing dataset to be rejected")
	}
}

func TestLegacyConfigurationRequiresValidDeletePolicy(t *testing.T) {
	for _, policy := range []string{"", "invalid"} {
		data := []byte(`
default:
  apiurl: http://nas.example/api/v2.0
  apikey: secret
  configurations:
    default:
      dataset: tank/csi
      deletePolicy: ` + policy + `
`)

		var cfg CSIConfiguration
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			t.Fatalf("failed parsing config: %v", err)
		}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected deletePolicy %q to be rejected", policy)
		}
	}
}

func TestInvalidNASName(t *testing.T) {
	for _, name := range []string{"", "remote:nas"} {
		cfg := CSIConfiguration{
			name: &FreeNAS{TCSIAddress: "192.0.2.1:50051"},
		}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected an error for NAS name %q", name)
		}
	}
}

func TestInsecureSkipVerifyConfiguration(t *testing.T) {
	data := []byte(`
tcsiaddress:
  tcsiaddress: grpcs://192.0.2.1:50051
  privatekey: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=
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

	if !cfg["tcsiaddress"].InsecureSkipVerify {
		t.Fatal("tcsiaddress insecureSkipVerify was not parsed")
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

	if cfg["default"].TCSIAddress != "" {
		t.Fatal("unexpected TCSI address on legacy NAS")
	}
	if len(cfg["default"].Configurations) != 1 {
		t.Fatalf("unexpected configurations: %v", cfg["default"].Configurations)
	}
}

func TestNASSigningKey(t *testing.T) {
	data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekey: ` + testPrivateKey0 + `
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("failed validating config: %v", err)
	}

	seed, _ := base64.StdEncoding.DecodeString(testPrivateKey0)
	want := ed25519.NewKeyFromSeed(seed)
	if got := cfg["default"].SigningKey(); string(got) != string(want) {
		t.Fatal("unexpected signing key")
	}
}

func TestTCSIRequiresPrivateKey(t *testing.T) {
	data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  apikey: 1-secret
`)

	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected missing privatekey to be rejected")
	}
}

func TestInvalidPrivateKeys(t *testing.T) {
	keys := []string{
		"not-base64",
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB=",
		"with space",
	}
	for _, key := range keys {
		data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekey: ` + key + `
`)
		var cfg CSIConfiguration
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			t.Fatalf("failed parsing config: %v", err)
		}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected invalid privatekey %q to be rejected", key)
		}
	}
}

func TestLegacyBackendDoesNotRequirePrivateKey(t *testing.T) {
	data := []byte(`
legacy:
  apiurl: https://nas.example/api/v2.0
  apikey: 1-secret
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
		t.Fatalf("failed validating legacy config: %v", err)
	}
}
