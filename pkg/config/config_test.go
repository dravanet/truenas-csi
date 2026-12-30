package config

import (
	"bytes"
	"crypto/mldsa"
	"encoding/base64"
	"testing"

	"gopkg.in/yaml.v2"
)

const testPrivateKey0 = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

func TestTCSIOnlyNASConfiguration(t *testing.T) {
	data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekeyalg: ml-dsa-65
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
  privatekeyalg: ml-dsa-65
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
  privatekeyalg: ml-dsa-65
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
  privatekeyalg: ml-dsa-65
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
	wantKey, err := NewSigningKey(KeyTypeMLDSA65, seed)
	if err != nil {
		t.Fatalf("failed deriving expected key: %v", err)
	}
	got := cfg["default"].SigningKey()
	if got == nil {
		t.Fatal("missing signing key")
	}
	if got.Type() != KeyTypeMLDSA65 {
		t.Fatalf("unexpected signing key type: %q", got.Type())
	}
	if !bytes.Equal(got.PublicKey(), wantKey.PublicKey()) {
		t.Fatal("unexpected signing key")
	}
}

func TestNASSigningKeyTypes(t *testing.T) {
	seed := bytes.Repeat([]byte{1}, keySeedSize)
	privateKey := base64.StdEncoding.EncodeToString(seed)
	for keyType, publicKeySize := range map[KeyType]int{
		KeyTypeMLDSA44: mldsa.MLDSA44PublicKeySize,
		KeyTypeMLDSA65: mldsa.MLDSA65PublicKeySize,
		KeyTypeMLDSA87: mldsa.MLDSA87PublicKeySize,
	} {
		t.Run(string(keyType), func(t *testing.T) {
			data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekeyalg: ` + string(keyType) + `
  privatekey: ` + privateKey + `
`)

			var cfg CSIConfiguration
			if err := yaml.Unmarshal(data, &cfg); err != nil {
				t.Fatalf("failed parsing config: %v", err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("failed validating config: %v", err)
			}
			got := cfg["default"].SigningKey()
			if got == nil || got.Type() != keyType {
				t.Fatalf("unexpected signing key: %+v", got)
			}
			if len(got.PublicKey()) != publicKeySize {
				t.Fatalf(
					"public key size = %d, want %d",
					len(got.PublicKey()), publicKeySize,
				)
			}
		})
	}
}

func TestInvalidPrivateKeyAlg(t *testing.T) {
	for _, value := range []string{"rsa", "Ed25519", "ed25519", "ml-dsa-64"} {
		data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekeyalg: ` + value + `
  privatekey: ` + testPrivateKey0 + `
`)
		var cfg CSIConfiguration
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			t.Fatalf("failed parsing config: %v", err)
		}
		if err := cfg.Validate(); err == nil ||
			!bytes.Contains([]byte(err.Error()), []byte("privatekeyalg")) {
			t.Fatalf("expected privatekeyalg %q to be rejected, got %v", value, err)
		}
	}
}

func TestPrivateKeyRequiresPrivateKeyAlg(t *testing.T) {
	for name, data := range map[string][]byte{
		"tcsiaddress": []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekey: ` + testPrivateKey0 + `
`),
		"apiurl": []byte(`
default:
  apiurl: http://nas.example/api/v2.0
  privatekey: ` + testPrivateKey0 + `
`),
	} {
		t.Run(name, func(t *testing.T) {
			var cfg CSIConfiguration
			if err := yaml.Unmarshal(data, &cfg); err != nil {
				t.Fatalf("failed parsing config: %v", err)
			}
			err := cfg.Validate()
			if err == nil ||
				!bytes.Contains([]byte(err.Error()), []byte("privatekeyalg")) {
				t.Fatalf("expected missing privatekeyalg to be rejected, got %v", err)
			}
		})
	}
}

func TestPrivateKeyAlgRequiresPrivateKey(t *testing.T) {
	data := []byte(`
default:
  tcsiaddress: 192.0.2.1:50051
  privatekeyalg: ml-dsa-65
`)
	var cfg CSIConfiguration
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("failed parsing config: %v", err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected missing privatekey to be rejected")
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
  privatekeyalg: ml-dsa-65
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
