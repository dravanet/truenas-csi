package config

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"gopkg.in/yaml.v2"
)

func testMigrationKeyPair(t *testing.T, seedByte byte) (string, string) {
	t.Helper()

	seed := bytes.Repeat([]byte{seedByte}, keySeedSize)
	key, err := NewSigningKey(DefaultKeyType, seed)
	if err != nil {
		t.Fatalf("failed creating migration key: %v", err)
	}
	return base64.StdEncoding.EncodeToString(seed),
		base64.StdEncoding.EncodeToString(key.PublicKey())
}

func fixedKeyGen(t *testing.T) keyPairGenerator {
	t.Helper()
	privateKey, publicKey := testMigrationKeyPair(t, 1)
	return func() (string, string, error) {
		return privateKey, publicKey, nil
	}
}

func TestMigrateLegacyConfiguration(t *testing.T) {
	privateKey, publicKey := testMigrationKeyPair(t, 2)
	backupPrivateKey, backupPublicKey := testMigrationKeyPair(t, 3)
	// Migration iterates NAS names in sorted order: backup first, default second.
	keyCalls := 0
	generator := func() (string, string, error) {
		keyCalls++
		if keyCalls == 1 {
			return backupPrivateKey, backupPublicKey, nil
		}
		return privateKey, publicKey, nil
	}

	cfg := CSIConfiguration{
		"default": {
			APIUrl:             "https://nas1.example:8443/api/v2.0?ignored=1",
			Username:           "legacy-user",
			Password:           "legacy-password",
			APIKey:             "1-legacy-secret",
			InsecureSkipVerify: true,
			NFS: &NFS{
				Server:          "nas1.example",
				AllowedHosts:    []string{"client.example"},
				AllowedNetworks: []string{"10.0.0.0/8"},
			},
			ISCSI: &ISCSI{
				Portal:                 "nas1.example:3260",
				PortalID:               1,
				VolBlockSize:           "16K",
				DisableReportBlockSize: true,
			},
			Configurations: map[string]*Configuration{
				"default": {
					Dataset:      "tank/csi",
					DeletePolicy: DeletePolicyDelete,
				},
				"sparse": {
					Dataset:      "tank/sparse",
					DeletePolicy: DeletePolicyRetain,
					Sparse:       true,
					NFS: &NFS{
						Server: "override.example",
					},
					ISCSI: &ISCSI{
						Portal:   "[::1]:3260",
						PortalID: 2,
					},
				},
			},
		},
		"backup": {
			APIUrl: "http://nas2.example/api/v2.0",
			APIKey: "1-backup-secret",
			Configurations: map[string]*Configuration{
				"default": {
					Dataset:      "backup/csi",
					DeletePolicy: DeletePolicyDelete,
				},
			},
		},
	}

	result, err := migrateWithKeyGen(cfg, generator)
	if err != nil {
		t.Fatalf("migrate failed: %v", err)
	}

	goDefault := result.GoConfiguration["default"]
	if goDefault == nil {
		t.Fatal("missing default Go configuration")
	}
	if goDefault.TCSIAddress != "https://nas1.example:8443" {
		t.Fatalf("unexpected default TCSI address: %q", goDefault.TCSIAddress)
	}
	if goDefault.PrivateKeyAlg != DefaultKeyType {
		t.Fatalf("unexpected default privatekeyalg: %q", goDefault.PrivateKeyAlg)
	}
	if goDefault.PrivateKey != privateKey {
		t.Fatal("unexpected default private key")
	}
	if !goDefault.InsecureSkipVerify {
		t.Fatal("insecureSkipVerify was not preserved")
	}

	goBackup := result.GoConfiguration["backup"]
	if goBackup == nil {
		t.Fatal("missing backup Go configuration")
	}
	if goBackup.TCSIAddress != "http://nas2.example" {
		t.Fatalf("unexpected backup TCSI address: %q", goBackup.TCSIAddress)
	}
	if goBackup.PrivateKey != backupPrivateKey {
		t.Fatal("unexpected backup private key")
	}
	if goBackup.InsecureSkipVerify {
		t.Fatal("backup insecureSkipVerify should default to false")
	}

	helmDefault := result.HelmValues.Controller["default"]
	if helmDefault == nil {
		t.Fatal("missing default Helm values configuration")
	}
	if helmDefault.TCSIAddress != "https://nas1.example:8443" {
		t.Fatalf("unexpected default Helm TCSI address: %q", helmDefault.TCSIAddress)
	}
	if helmDefault.PrivateKeyAlg != DefaultKeyType {
		t.Fatalf("unexpected Helm privatekeyalg: %q", helmDefault.PrivateKeyAlg)
	}
	if helmDefault.PrivateKey != privateKey {
		t.Fatal("unexpected default Helm private key")
	}
	if !helmDefault.InsecureSkipVerify {
		t.Fatal("Helm insecureSkipVerify was not preserved")
	}
	if len(helmDefault.Configurations) != 2 {
		t.Fatalf("unexpected Helm configurations: %v", helmDefault.Configurations)
	}
	for _, configName := range []string{"default", "sparse"} {
		value, ok := helmDefault.Configurations[configName]
		if !ok || value != nil {
			t.Fatalf("Helm configuration %q = %#v, want null", configName, value)
		}
	}
	helmBackup := result.HelmValues.Controller["backup"]
	if helmBackup == nil {
		t.Fatal("missing backup Helm values configuration")
	}
	if helmBackup.TCSIAddress != "http://nas2.example" {
		t.Fatalf("unexpected backup Helm TCSI address: %q", helmBackup.TCSIAddress)
	}
	if _, ok := helmBackup.Configurations["default"]; !ok ||
		helmBackup.Configurations["default"] != nil {
		t.Fatalf("unexpected backup Helm configurations: %v", helmBackup.Configurations)
	}

	if len(result.Middleware) != 2 {
		t.Fatalf("unexpected middleware configurations: %v", result.Middleware)
	}
	defaultMiddleware := result.Middleware["default"]
	if defaultMiddleware == nil {
		t.Fatal("missing default middleware configuration")
	}
	if defaultMiddleware.SchemaVersion != 1 {
		t.Fatalf("unexpected schemaVersion: %d", defaultMiddleware.SchemaVersion)
	}
	if len(defaultMiddleware.Clients) != 1 {
		t.Fatalf("default middleware configuration has %d clients", len(defaultMiddleware.Clients))
	}
	middleware := defaultMiddleware.Clients["default"]
	if middleware == nil {
		t.Fatal("missing default middleware client configuration")
	}
	if len(middleware.Keys) != 1 ||
		middleware.Keys[0].Alg != KeyTypeMLDSA65 ||
		middleware.Keys[0].PublicKey != publicKey {
		t.Fatal("unexpected middleware public key")
	}
	if middleware.NFS == nil || middleware.NFS.Server != "nas1.example" {
		t.Fatalf("unexpected middleware NFS config: %+v", middleware.NFS)
	}
	if middleware.ISCSI == nil || middleware.ISCSI.PortalID != 1 {
		t.Fatalf("unexpected middleware iSCSI config: %+v", middleware.ISCSI)
	}
	if len(middleware.Configurations) != 2 {
		t.Fatalf("unexpected middleware configurations: %v", middleware.Configurations)
	}
	sparse := middleware.Configurations["sparse"]
	if sparse == nil {
		t.Fatal("missing sparse middleware configuration")
	}
	if sparse.Dataset != "tank/sparse" || sparse.DeletePolicy != DeletePolicyRetain || !sparse.Sparse {
		t.Fatalf("unexpected sparse middleware configuration: %+v", sparse)
	}
	if sparse.NFS == nil || sparse.NFS.Server != "override.example" {
		t.Fatalf("NFS override was not preserved: %+v", sparse.NFS)
	}
	if sparse.ISCSI == nil || sparse.ISCSI.PortalID != 2 {
		t.Fatalf("iSCSI override was not preserved: %+v", sparse.ISCSI)
	}
	backupMiddleware := result.Middleware["backup"]
	if backupMiddleware == nil || len(backupMiddleware.Clients) != 1 {
		t.Fatal("missing backup middleware configuration")
	}
	if backupMiddleware.Clients["default"] == nil {
		t.Fatal("default client missing from backup middleware configuration")
	}
	if backupMiddleware.Clients["default"].NFS != nil || backupMiddleware.Clients["default"].ISCSI != nil {
		t.Fatal("unexpected NFS/iSCSI configuration on backup")
	}

	goYAML, err := yaml.Marshal(result.GoConfiguration)
	if err != nil {
		t.Fatalf("marshal Go configuration: %v", err)
	}
	helmYAML, err := yaml.Marshal(result.HelmValues)
	if err != nil {
		t.Fatalf("marshal Helm values: %v", err)
	}
	middlewareYAML, err := yaml.Marshal(defaultMiddleware)
	if err != nil {
		t.Fatalf("marshal middleware configuration: %v", err)
	}
	for _, secret := range []string{
		"apiurl",
		"apikey",
		"legacy-secret",
		"legacy-user",
		"legacy-password",
	} {
		for name, output := range map[string][]byte{
			"Go":         goYAML,
			"Helm":       helmYAML,
			"middleware": middlewareYAML,
		} {
			if strings.Contains(string(output), secret) {
				t.Fatalf("%s output contains legacy value %q: %s", name, secret, output)
			}
		}
	}
	for _, forbidden := range []string{"dataset", "deletePolicy", "tank/csi"} {
		if strings.Contains(string(helmYAML), forbidden) {
			t.Fatalf("Helm values contain middleware setting %q: %s", forbidden, helmYAML)
		}
	}
	helmText := string(helmYAML)
	for _, want := range []string{"controller:", "default: null", "sparse: null"} {
		if !strings.Contains(helmText, want) {
			t.Fatalf("Helm values missing %q: %s", want, helmText)
		}
	}

	var migratedGo CSIConfiguration
	if err := yaml.Unmarshal(goYAML, &migratedGo); err != nil {
		t.Fatalf("unmarshal migrated Go configuration: %v", err)
	}
	if err := migratedGo.Validate(); err != nil {
		t.Fatalf("migrated Go configuration is invalid: %v", err)
	}
	if migratedGo["default"].SigningKey().Type() != KeyTypeMLDSA65 {
		t.Fatalf(
			"migrated Go key type = %q, want %q",
			migratedGo["default"].SigningKey().Type(),
			KeyTypeMLDSA65,
		)
	}

	var migratedMiddleware MiddlewareConfig
	if err := yaml.Unmarshal(middlewareYAML, &migratedMiddleware); err != nil {
		t.Fatalf("unmarshal migrated middleware configuration: %v", err)
	}
	if migratedMiddleware.SchemaVersion != 1 {
		t.Fatalf("unexpected migrated schemaVersion: %d", migratedMiddleware.SchemaVersion)
	}
	if len(migratedMiddleware.Clients) != 1 {
		t.Fatalf("migrated middleware has %d clients", len(migratedMiddleware.Clients))
	}
	migratedDefault := migratedMiddleware.Clients["default"]
	if migratedDefault == nil ||
		len(migratedDefault.Keys) != 1 ||
		migratedDefault.Keys[0].Alg != KeyTypeMLDSA65 ||
		migratedDefault.Keys[0].PublicKey != publicKey {
		t.Fatal("migrated middleware public key changed")
	}
}

func TestMigrateUsesDistinctKeys(t *testing.T) {
	cfg := CSIConfiguration{
		"nas1": {
			APIUrl: "http://nas1.example/api/v2.0",
			Configurations: map[string]*Configuration{
				"default": {Dataset: "tank/a", DeletePolicy: DeletePolicyDelete},
			},
		},
		"nas2": {
			APIUrl: "http://nas2.example/api/v2.0",
			Configurations: map[string]*Configuration{
				"default": {Dataset: "tank/b", DeletePolicy: DeletePolicyDelete},
			},
		},
	}

	result, err := Migrate(cfg)
	if err != nil {
		t.Fatalf("migrate failed: %v", err)
	}

	keys := map[string]bool{}
	for name, goConfig := range result.GoConfiguration {
		if keys[goConfig.PrivateKey] {
			t.Fatalf("NAS %q reused a private key", name)
		}
		keys[goConfig.PrivateKey] = true

		if goConfig.PrivateKeyAlg != DefaultKeyType {
			t.Fatalf("NAS %q privatekeyalg = %q, want %q", name, goConfig.PrivateKeyAlg, DefaultKeyType)
		}
		key, err := parsePrivateKey(goConfig.PrivateKeyAlg, goConfig.PrivateKey)
		if err != nil {
			t.Fatalf("NAS %q has invalid private key: %v", name, err)
		}
		public := base64.StdEncoding.EncodeToString(key.PublicKey())
		nasMiddleware := result.Middleware[name]
		if nasMiddleware == nil || len(nasMiddleware.Clients) != 1 {
			t.Fatalf("NAS %q has invalid middleware configuration", name)
		}
		client := nasMiddleware.Clients["default"]
		if client == nil {
			t.Fatalf("NAS %q default client missing from middleware configuration", name)
		}
		clientKeys := client.Keys
		if len(clientKeys) != 1 {
			t.Fatalf("NAS %q has unexpected middleware keys: %v", name, clientKeys)
		}
		migratedKey := clientKeys[0]
		if migratedKey.PublicKey != public ||
			migratedKey.Alg != DefaultKeyType {
			t.Fatalf("NAS %q public key does not match private key", name)
		}
		helm := result.HelmValues.Controller[name]
		if helm == nil || helm.PrivateKeyAlg != DefaultKeyType ||
			helm.PrivateKey != goConfig.PrivateKey {
			t.Fatalf("NAS %q Helm key does not match Go config", name)
		}
		if len(helm.Configurations) != 1 || helm.Configurations["default"] != nil {
			t.Fatalf("NAS %q has unexpected Helm configurations: %v", name, helm.Configurations)
		}
	}
}

func TestMigrateSeparatesMiddlewareConfigurationsPerNAS(t *testing.T) {
	cfg := CSIConfiguration{
		"nas1": {
			APIUrl: "http://nas1.example/api/v2.0",
			Configurations: map[string]*Configuration{
				"default": {
					Dataset:      "tank/csi",
					DeletePolicy: DeletePolicyDelete,
				},
			},
		},
		"nas2": {
			APIUrl: "http://nas2.example/api/v2.0",
			Configurations: map[string]*Configuration{
				"default": {
					Dataset:      "tank/csi",
					DeletePolicy: DeletePolicyDelete,
				},
			},
		},
	}

	result, err := Migrate(cfg)
	if err != nil {
		t.Fatalf("migrate failed: %v", err)
	}
	if len(result.Middleware) != 2 {
		t.Fatalf("unexpected middleware configurations: %v", result.Middleware)
	}
	for name, middleware := range result.Middleware {
		if middleware.SchemaVersion != 1 {
			t.Fatalf("NAS %q schemaVersion = %d", name, middleware.SchemaVersion)
		}
		if len(middleware.Clients) != 1 {
			t.Fatalf("NAS %q has %d clients", name, len(middleware.Clients))
		}
		if middleware.Clients["default"] == nil {
			t.Fatalf("NAS %q default client missing", name)
		}
	}
}

func TestMigrateHelmConfigurationNameValidation(t *testing.T) {
	longName := strings.Repeat("a", 63)
	tooLongName := strings.Repeat("a", 64)

	for _, name := range []string{"default", "sparse", "a", "a-b", longName} {
		if !helmConfigurationName.MatchString(name) {
			t.Errorf("expected Helm configuration name %q to be valid", name)
		}
	}
	for _, name := range []string{
		"",
		"Default",
		"bad_name",
		"-leading",
		"trailing-",
		"a.b",
		tooLongName,
	} {
		if helmConfigurationName.MatchString(name) {
			t.Errorf("expected Helm configuration name %q to be invalid", name)
		}
	}
}

func TestDeriveTCSIAddress(t *testing.T) {
	tests := map[string]string{
		"http://nas.example/api/v2.0":                "http://nas.example",
		"https://nas.example/api/v2.0":               "https://nas.example",
		"HTTPS://nas.example:8443/api/v2.0?x=1#frag": "https://nas.example:8443",
		"http://user:password@nas.example/api/v2.0":  "http://nas.example",
		"https://nas.example:443/api/v2.0/":          "https://nas.example:443",
	}
	for input, want := range tests {
		got, err := deriveTCSIAddress(input)
		if err != nil {
			t.Errorf("deriveTCSIAddress(%q) failed: %v", input, err)
			continue
		}
		if got != want {
			t.Errorf("deriveTCSIAddress(%q) = %q, want %q", input, got, want)
		}
	}

	for _, input := range []string{
		"",
		"nas.example/api/v2.0",
		"ftp://nas.example/api/v2.0",
		"http:///api/v2.0",
		"http://nas.example/\x00",
	} {
		if got, err := deriveTCSIAddress(input); err == nil {
			t.Errorf("deriveTCSIAddress(%q) unexpectedly succeeded with %q", input, got)
		}
	}
}

func TestMigrateRejectsInvalidConfiguration(t *testing.T) {
	validConfig := func() CSIConfiguration {
		return CSIConfiguration{
			"default": {
				APIUrl: "http://nas.example/api/v2.0",
				Configurations: map[string]*Configuration{
					"default": {
						Dataset:      "tank/csi",
						DeletePolicy: DeletePolicyDelete,
					},
				},
			},
		}
	}

	tests := map[string]func(CSIConfiguration) CSIConfiguration{
		"empty config": func(CSIConfiguration) CSIConfiguration {
			return CSIConfiguration{}
		},
		"nil NAS": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"] = nil
			return cfg
		},
		"empty NAS name": func(cfg CSIConfiguration) CSIConfiguration {
			cfg[""] = cfg["default"]
			return cfg
		},
		"colon in NAS name": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["remote:nas"] = cfg["default"]
			return cfg
		},
		"missing apiurl": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].APIUrl = ""
			return cfg
		},
		"already TCSI address": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].TCSIAddress = "https://nas.example"
			return cfg
		},
		"already private key": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].PrivateKey = testPrivateKey0
			return cfg
		},
		"duplicate endpoint": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["other"] = cfg["default"]
			return cfg
		},
		"no configurations": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations = nil
			return cfg
		},
		"nil configuration": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"] = nil
			return cfg
		},
		"empty configuration name": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations[""] = cfg["default"].Configurations["default"]
			return cfg
		},
		"invalid Helm configuration name": func(cfg CSIConfiguration) CSIConfiguration {
			config := cfg["default"].Configurations["default"]
			delete(cfg["default"].Configurations, "default")
			cfg["default"].Configurations["Default"] = config
			return cfg
		},
		"missing dataset": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"].Dataset = ""
			return cfg
		},
		"unsafe dataset": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"].Dataset = "tank/../csi"
			return cfg
		},
		"dataset with space": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"].Dataset = "tank/my csi"
			return cfg
		},
		"dataset with at sign": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"].Dataset = "tank/csi@snap"
			return cfg
		},
		"duplicate dataset": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["other"] = &Configuration{
				Dataset:      "tank/csi",
				DeletePolicy: DeletePolicyRetain,
			}
			return cfg
		},
		"invalid deletePolicy": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"].DeletePolicy = "invalid"
			return cfg
		},
		"missing nfs server": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].NFS = &NFS{}
			return cfg
		},
		"nfs server with slash": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].NFS = &NFS{Server: "nas.example/path"}
			return cfg
		},
		"empty allowed host": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].NFS = &NFS{
				Server:       "nas.example",
				AllowedHosts: []string{""},
			}
			return cfg
		},
		"empty allowed network": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].Configurations["default"].NFS = &NFS{
				Server:          "nas.example",
				AllowedNetworks: []string{""},
			}
			return cfg
		},
		"missing iscsi portal": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{PortalID: 1}
			return cfg
		},
		"invalid iscsi portal": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{Portal: "nas.example", PortalID: 1}
			return cfg
		},
		"iscsi portal port zero": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{Portal: "nas.example:0", PortalID: 1}
			return cfg
		},
		"iscsi portal port too large": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{Portal: "nas.example:65536", PortalID: 1}
			return cfg
		},
		"iscsi portal missing brackets": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{Portal: "::1:3260", PortalID: 1}
			return cfg
		},
		"iscsi portal id zero": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{Portal: "nas.example:3260", PortalID: 0}
			return cfg
		},
		"invalid volblocksize": func(cfg CSIConfiguration) CSIConfiguration {
			cfg["default"].ISCSI = &ISCSI{
				Portal:       "nas.example:3260",
				PortalID:     1,
				VolBlockSize: "3K",
			}
			return cfg
		},
	}

	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := mutate(validConfig())
			if _, err := migrateWithKeyGen(cfg, fixedKeyGen(t)); err == nil {
				t.Fatal("expected migration to fail")
			}
		})
	}
}

func TestMigrateKeyGeneratorError(t *testing.T) {
	cfg := CSIConfiguration{
		"default": {
			APIUrl: "http://nas.example/api/v2.0",
			Configurations: map[string]*Configuration{
				"default": {Dataset: "tank/csi", DeletePolicy: DeletePolicyDelete},
			},
		},
	}
	_, err := migrateWithKeyGen(cfg, func() (string, string, error) {
		return "", "", errTestKeyGeneration
	})
	if err == nil || !strings.Contains(err.Error(), "key generation failed") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMigrateRejectsMismatchedKeyPair(t *testing.T) {
	privateKey, _ := testMigrationKeyPair(t, 1)
	_, otherPublicKey := testMigrationKeyPair(t, 2)
	cfg := CSIConfiguration{
		"default": {
			APIUrl: "http://nas.example/api/v2.0",
			Configurations: map[string]*Configuration{
				"default": {Dataset: "tank/csi", DeletePolicy: DeletePolicyDelete},
			},
		},
	}
	_, err := migrateWithKeyGen(cfg, func() (string, string, error) {
		return privateKey, otherPublicKey, nil
	})
	if err == nil || !strings.Contains(err.Error(), "does not match privatekey") {
		t.Fatalf("unexpected error: %v", err)
	}
}

var errTestKeyGeneration = &testError{"key generation failed"}

type testError struct {
	message string
}

func (e *testError) Error() string {
	return e.message
}
