package main

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dravanet/truenas-csi/pkg/config"
	"gopkg.in/yaml.v2"
)

func parseKeygenOutput(t *testing.T, output string) (string, string, string) {
	t.Helper()

	lines := strings.Split(strings.TrimSpace(output), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 output lines, got %d: %q", len(lines), output)
	}

	var keyType, privateKey, publicKey string
	for _, line := range lines {
		key, value, ok := strings.Cut(line, ": ")
		if !ok {
			t.Fatalf("invalid output line %q", line)
		}
		switch key {
		case "privatekeyalg":
			keyType = value
		case "privatekey":
			privateKey = value
		case "publickey":
			publicKey = value
		default:
			t.Fatalf("unexpected output key %q", key)
		}
	}
	if keyType == "" || privateKey == "" || publicKey == "" {
		t.Fatalf("missing key in output: %q", output)
	}
	return keyType, privateKey, publicKey
}

func TestRunKeygen(t *testing.T) {
	var output, stderr bytes.Buffer
	if code := run([]string{"keygen"}, &output, &stderr); code != 0 {
		t.Fatalf("run keygen returned %d, stderr: %s", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}

	keyType, privateKey, publicKey := parseKeygenOutput(t, output.String())
	if keyType != string(config.DefaultKeyType) {
		t.Fatalf("unexpected default key type: %q", keyType)
	}
	if privateKey == "" || publicKey == "" {
		t.Fatal("missing generated key")
	}
}

func TestRunKeygenForType(t *testing.T) {
	for _, keyType := range []string{"ml-dsa-44", "ml-dsa-65", "ml-dsa-87"} {
		t.Run(keyType, func(t *testing.T) {
			var output, stderr bytes.Buffer
			if code := run([]string{"keygen", "-alg", keyType}, &output, &stderr); code != 0 {
				t.Fatalf("run keygen returned %d, stderr: %s", code, stderr.String())
			}
			gotType, privateKey, publicKey := parseKeygenOutput(t, output.String())
			if gotType != keyType {
				t.Fatalf("key type = %q, want %q", gotType, keyType)
			}
			if privateKey == "" || publicKey == "" {
				t.Fatal("missing generated key")
			}
		})
	}
}

func TestRunKeygenRejectsInvalidType(t *testing.T) {
	for _, value := range []string{"rsa", "ed25519"} {
		t.Run(value, func(t *testing.T) {
			var output, stderr bytes.Buffer
			if code := run([]string{"keygen", "-alg", value}, &output, &stderr); code != 1 {
				t.Fatalf("expected exit code 1, got %d", code)
			}
			if output.Len() != 0 {
				t.Fatalf("unexpected stdout: %q", output.String())
			}
			if !strings.Contains(stderr.String(), "unsupported key type") {
				t.Fatalf("unexpected stderr: %q", stderr.String())
			}
		})
	}
}

func TestRunKeygenRejectsArguments(t *testing.T) {
	var output, stderr bytes.Buffer
	if code := run([]string{"keygen", "extra"}, &output, &stderr); code != 2 {
		t.Fatalf("expected exit code 2, got %d", code)
	}
	if output.Len() != 0 {
		t.Fatalf("unexpected stdout: %q", output.String())
	}
	if !strings.Contains(stderr.String(), "usage: truenas-csi keygen") {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

func TestRunHelp(t *testing.T) {
	var output, stderr bytes.Buffer
	if code := run([]string{"help"}, &output, &stderr); code != 0 {
		t.Fatalf("run help returned %d", code)
	}
	for _, command := range []string{"truenas-csi keygen", "truenas-csi migrate"} {
		if !strings.Contains(output.String(), command) {
			t.Fatalf("help output does not contain %q: %q", command, output.String())
		}
	}
}

func TestMiddlewareFilename(t *testing.T) {
	tests := map[string]string{
		"default": "default.yml",
		"nas/one": "nas%2Fone.yml",
		`nas\one`: `nas%5Cone.yml`,
		"..":      "...yml",
	}
	for input, want := range tests {
		if got := middlewareFilename(input); got != want {
			t.Errorf("middlewareFilename(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestRunMigrate(t *testing.T) {
	tmp := t.TempDir()
	inputPath := filepath.Join(tmp, "legacy.yml")
	outDir := filepath.Join(tmp, "out")

	legacy := `default:
  apiurl: https://nas.example:8443/api/v2.0
  apikey: legacy-api-secret
  username: legacy-user
  password: legacy-password
  insecureSkipVerify: true
  nfs:
    server: nas.example
    allowedhosts: []
    allowednetworks: [10.0.0.0/8]
  iscsi:
    portal: nas.example:3260
    portalid: 1
    volblocksize: 16K
  configurations:
    default:
      dataset: tank/csi
      deletePolicy: delete
    sparse:
      dataset: tank/sparse
      deletePolicy: retain
      sparse: true
`
	if err := os.WriteFile(inputPath, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"migrate", "-config", inputPath, "-out-dir", outDir,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run migrate returned %d, stderr: %s", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
	for _, secret := range []string{"legacy-api-secret", "legacy-user", "legacy-password"} {
		if strings.Contains(stdout.String(), secret) || strings.Contains(stderr.String(), secret) {
			t.Fatalf("command output leaked legacy secret %q", secret)
		}
	}

	goPath := filepath.Join(outDir, "controller.yml")
	helmPath := filepath.Join(outDir, "helm-values.yml")
	middlewareDir := filepath.Join(outDir, "middleware")
	middlewarePath := filepath.Join(middlewareDir, "default.yml")
	for _, path := range []string{goPath, helmPath, middlewarePath} {
		if !strings.Contains(stdout.String(), "wrote "+path) {
			t.Fatalf("stdout does not mention %s: %q", path, stdout.String())
		}
	}

	for path, want := range map[string]os.FileMode{
		outDir:         0o700,
		middlewareDir:  0o700,
		goPath:         0o600,
		helmPath:       0o600,
		middlewarePath: 0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if info.Mode().Perm() != want {
			t.Fatalf("%s mode = %o, want %o", path, info.Mode().Perm(), want)
		}
	}

	goData, err := os.ReadFile(goPath)
	if err != nil {
		t.Fatal(err)
	}
	var goConfig config.CSIConfiguration
	if err := yaml.Unmarshal(goData, &goConfig); err != nil {
		t.Fatalf("parse Go configuration: %v", err)
	}
	if err := goConfig.Validate(); err != nil {
		t.Fatalf("invalid Go configuration: %v", err)
	}
	nas := goConfig["default"]
	if nas == nil {
		t.Fatal("default NAS missing from Go configuration")
	}
	if nas.TCSIAddress != "https://nas.example:8443" {
		t.Fatalf("unexpected TCSI address: %q", nas.TCSIAddress)
	}
	if !nas.InsecureSkipVerify {
		t.Fatal("insecureSkipVerify was not preserved")
	}
	if nas.APIUrl != "" || nas.APIKey != "" || nas.Username != "" || nas.Password != "" {
		t.Fatalf("legacy fields were preserved: %+v", nas)
	}
	if len(nas.Configurations) != 0 || nas.NFS != nil || nas.ISCSI != nil {
		t.Fatalf("legacy middleware fields were preserved on Go side: %+v", nas)
	}
	if strings.Contains(string(goData), "apiurl") || strings.Contains(string(goData), "legacy-api-secret") {
		t.Fatalf("legacy data found in Go configuration: %s", goData)
	}

	helmData, err := os.ReadFile(helmPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{
		"apiurl",
		"apikey",
		"legacy-api-secret",
		"legacy-password",
		"dataset",
		"deletePolicy",
		"tank/csi",
	} {
		if strings.Contains(string(helmData), forbidden) {
			t.Fatalf("unexpected data %q found in Helm values: %s", forbidden, helmData)
		}
	}
	var helmValues struct {
		Controller map[string]struct {
			TCSIAddress        string                 `yaml:"tcsiaddress"`
			PrivateKeyAlg      string                 `yaml:"privatekeyalg"`
			PrivateKey         string                 `yaml:"privatekey"`
			InsecureSkipVerify bool                   `yaml:"insecureSkipVerify"`
			Configurations     map[string]interface{} `yaml:"configurations"`
		} `yaml:"controller"`
	}
	if err := yaml.Unmarshal(helmData, &helmValues); err != nil {
		t.Fatalf("parse Helm values: %v", err)
	}
	helmNAS, ok := helmValues.Controller["default"]
	if !ok {
		t.Fatalf("default NAS missing from Helm values: %s", helmData)
	}
	if helmNAS.TCSIAddress != "https://nas.example:8443" {
		t.Fatalf("unexpected Helm TCSI address: %q", helmNAS.TCSIAddress)
	}
	if helmNAS.PrivateKeyAlg != string(config.DefaultKeyType) {
		t.Fatalf("unexpected Helm privatekeyalg: %q", helmNAS.PrivateKeyAlg)
	}
	if helmNAS.PrivateKey != nas.PrivateKey {
		t.Fatal("Helm private key does not match Go private key")
	}
	if !helmNAS.InsecureSkipVerify {
		t.Fatal("Helm insecureSkipVerify was not preserved")
	}
	if len(helmNAS.Configurations) != 2 {
		t.Fatalf("unexpected Helm configurations: %v", helmNAS.Configurations)
	}
	for _, configName := range []string{"default", "sparse"} {
		value, ok := helmNAS.Configurations[configName]
		if !ok || value != nil {
			t.Fatalf("Helm configuration %q = %#v, want null", configName, value)
		}
	}

	middlewareData, err := os.ReadFile(middlewarePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"apiurl", "apikey", "legacy-api-secret", "legacy-password"} {
		if strings.Contains(string(middlewareData), secret) {
			t.Fatalf("legacy data %q found in middleware configuration: %s", secret, middlewareData)
		}
	}
	var middleware struct {
		SchemaVersion int `yaml:"schemaVersion"`
		Clients       map[string]struct {
			Keys []struct {
				Alg       string `yaml:"alg"`
				PublicKey string `yaml:"publickey"`
			} `yaml:"keys"`
			NFS            *config.NFS                      `yaml:"nfs"`
			ISCSI          *config.ISCSI                    `yaml:"iscsi"`
			Configurations map[string]*config.Configuration `yaml:"configurations"`
		} `yaml:"clients"`
	}
	if err := yaml.Unmarshal(middlewareData, &middleware); err != nil {
		t.Fatalf("parse middleware configuration: %v", err)
	}
	if middleware.SchemaVersion != 1 {
		t.Fatalf("unexpected schemaVersion: %d", middleware.SchemaVersion)
	}
	client, ok := middleware.Clients["default"]
	if !ok {
		t.Fatalf("default client missing from middleware configuration: %s", middlewareData)
	}
	if client.NFS == nil || client.NFS.Server != "nas.example" {
		t.Fatalf("unexpected middleware NFS config: %+v", client.NFS)
	}
	if client.ISCSI == nil || client.ISCSI.Portal != "nas.example:3260" ||
		client.ISCSI.PortalID != 1 || client.ISCSI.VolBlockSize != "16K" {
		t.Fatalf("unexpected middleware iSCSI config: %+v", client.ISCSI)
	}
	if len(client.Configurations) != 2 {
		t.Fatalf("unexpected middleware configurations: %+v", client.Configurations)
	}
	sparse := client.Configurations["sparse"]
	if sparse == nil || sparse.Dataset != "tank/sparse" ||
		sparse.DeletePolicy != config.DeletePolicyRetain || !sparse.Sparse {
		t.Fatalf("unexpected sparse middleware configuration: %+v", sparse)
	}

	seed, err := base64.StdEncoding.DecodeString(nas.PrivateKey)
	if err != nil {
		t.Fatalf("decode private key: %v", err)
	}
	if len(seed) != 32 {
		t.Fatalf("unexpected private key seed length: %d", len(seed))
	}
	if nas.PrivateKeyAlg != config.DefaultKeyType {
		t.Fatalf("unexpected migrated privatekeyalg: %q", nas.PrivateKeyAlg)
	}
	expectedKey, err := config.NewSigningKey(nas.PrivateKeyAlg, seed)
	if err != nil {
		t.Fatalf("deriving migrated Go signing key: %v", err)
	}
	if expectedKey.Type() != config.DefaultKeyType {
		t.Fatalf("unexpected migrated key type: %q", expectedKey.Type())
	}
	if len(client.Keys) != 1 ||
		client.Keys[0].Alg != string(config.DefaultKeyType) ||
		client.Keys[0].PublicKey != base64.StdEncoding.EncodeToString(expectedKey.PublicKey()) {
		t.Fatal("middleware public key does not match Go private key")
	}

	// Existing output is protected unless -force is used.
	var secondOutput, secondStderr bytes.Buffer
	code = run([]string{
		"migrate", "-config", inputPath, "-out-dir", outDir,
	}, &secondOutput, &secondStderr)
	if code != 1 {
		t.Fatalf("expected exit code 1 for existing output, got %d", code)
	}
	if !strings.Contains(secondStderr.String(), "already exists") {
		t.Fatalf("unexpected stderr: %q", secondStderr.String())
	}

	// -force rewrites outputs and tightens an existing output directory.
	for _, path := range []string{outDir, middlewareDir} {
		if err := os.Chmod(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(goPath, 0o644); err != nil {
		t.Fatal(err)
	}

	var forceOutput, forceStderr bytes.Buffer
	code = run([]string{
		"migrate", "-config", inputPath, "-out-dir", outDir, "-force",
	}, &forceOutput, &forceStderr)
	if code != 0 {
		t.Fatalf("run migrate -force returned %d, stderr: %s", code, forceStderr.String())
	}
	for path, want := range map[string]os.FileMode{
		outDir:         0o700,
		middlewareDir:  0o700,
		goPath:         0o600,
		helmPath:       0o600,
		middlewarePath: 0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s after -force: %v", path, err)
		}
		if info.Mode().Perm() != want {
			t.Fatalf("%s mode after -force = %o, want %o", path, info.Mode().Perm(), want)
		}
	}
}

func TestRunMigrateRejectsInvalidArgs(t *testing.T) {
	for _, args := range [][]string{
		{"migrate"},
		{"migrate", "-config", "config.yml"},
		{"migrate", "-out-dir", "out"},
		{"migrate", "-config", "config.yml", "-out-dir", "out", "extra"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 2 {
			t.Fatalf("run(%v) returned %d, want 2", args, code)
		}
		if !strings.Contains(stderr.String(), "usage: truenas-csi migrate") {
			t.Fatalf("run(%v) stderr: %q", args, stderr.String())
		}
	}
}

func TestRunMigrateInputErrors(t *testing.T) {
	tmp := t.TempDir()
	outDir := filepath.Join(tmp, "out")

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"migrate", "-config", filepath.Join(tmp, "missing.yml"), "-out-dir", outDir,
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("missing input returned %d, want 1", code)
	}

	inputPath := filepath.Join(tmp, "invalid.yml")
	if err := os.WriteFile(inputPath, []byte(`default:
  apiurl: http://nas.example/api/v2.0
`), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	code = run([]string{
		"migrate", "-config", inputPath, "-out-dir", outDir,
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("invalid config returned %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "configurations must not be empty") {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
	if _, err := os.Stat(outDir); !os.IsNotExist(err) {
		t.Fatalf("invalid migration created output directory: %v", err)
	}
}

func TestRunMigrateWritesOneMiddlewareFilePerNAS(t *testing.T) {
	tmp := t.TempDir()
	inputPath := filepath.Join(tmp, "legacy.yml")
	outDir := filepath.Join(tmp, "out")

	legacy := `nas1:
  apiurl: https://nas1.example/api/v2.0
  apikey: secret1
  configurations:
    default:
      dataset: tank/csi
      deletePolicy: delete
nas2:
  apiurl: https://nas2.example/api/v2.0
  apikey: secret2
  configurations:
    default:
      dataset: tank/csi
      deletePolicy: delete
`
	if err := os.WriteFile(inputPath, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	if code := run([]string{
		"migrate", "-config", inputPath, "-out-dir", outDir,
	}, &stdout, &stderr); code != 0 {
		t.Fatalf("run migrate returned %d, stderr: %s", code, stderr.String())
	}

	for _, name := range []string{"nas1", "nas2"} {
		path := filepath.Join(outDir, "middleware", name+".yml")
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var middleware struct {
			SchemaVersion int `yaml:"schemaVersion"`
			Clients       map[string]struct {
				Configurations map[string]*config.Configuration `yaml:"configurations"`
			} `yaml:"clients"`
		}
		if err := yaml.Unmarshal(data, &middleware); err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		if middleware.SchemaVersion != 1 || len(middleware.Clients) != 1 {
			t.Fatalf("unexpected middleware file %s: %s", path, data)
		}
		if _, ok := middleware.Clients["default"]; !ok {
			t.Fatalf("default client missing from %s", path)
		}
	}
}
