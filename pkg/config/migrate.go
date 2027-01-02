package config

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

const MiddlewareSchemaVersion = 1

var helmConfigurationName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

var validVolBlockSizes = map[string]bool{
	"512":  true,
	"1K":   true,
	"2K":   true,
	"4K":   true,
	"8K":   true,
	"16K":  true,
	"32K":  true,
	"64K":  true,
	"128K": true,
}

// GoNASConfig is a migrated TCSI controller configuration for one NAS.
type GoNASConfig struct {
	TCSIAddress        string  `yaml:"tcsiaddress"`
	PrivateKeyAlg      KeyType `yaml:"privatekeyalg"`
	PrivateKey         string  `yaml:"privatekey"`
	InsecureSkipVerify bool    `yaml:"insecureSkipVerify,omitempty"`
}

// MiddlewareKey is one public key accepted by the middleware.
type MiddlewareKey struct {
	Alg       KeyType `yaml:"alg"`
	PublicKey string  `yaml:"publickey"`
}

// MiddlewareClient is one client entry in the middleware-side TCSI
// configuration.
type MiddlewareClient struct {
	Keys           []*MiddlewareKey          `yaml:"keys"`
	NFS            *NFS                      `yaml:"nfs,omitempty"`
	ISCSI          *ISCSI                    `yaml:"iscsi,omitempty"`
	Configurations map[string]*Configuration `yaml:"configurations"`
}

// MiddlewareConfig is the middleware-side TCSI controller configuration for
// one NAS server.
type MiddlewareConfig struct {
	SchemaVersion int                          `yaml:"schemaVersion"`
	Clients       map[string]*MiddlewareClient `yaml:"clients"`
}

// HelmNASConfig is one NAS entry in a Helm chart values fragment. Only
// configuration names are emitted; their values are null because the chart
// uses the names to create StorageClasses and ignores the configuration body.
type HelmNASConfig struct {
	TCSIAddress        string                 `yaml:"tcsiaddress"`
	PrivateKeyAlg      KeyType                `yaml:"privatekeyalg"`
	PrivateKey         string                 `yaml:"privatekey"`
	InsecureSkipVerify bool                   `yaml:"insecureSkipVerify,omitempty"`
	Configurations     map[string]interface{} `yaml:"configurations"`
}

// HelmValues is a Helm chart values fragment for migrated TCSI NAS entries.
type HelmValues struct {
	Controller map[string]*HelmNASConfig `yaml:"controller"`
}

// MigrationResult holds the migrated Go configuration, Helm values fragment,
// and one middleware configuration per NAS.
type MigrationResult struct {
	GoConfiguration map[string]*GoNASConfig
	HelmValues      *HelmValues
	Middleware      map[string]*MiddlewareConfig
}

// Migrate converts a legacy apiurl-based configuration into a TCSI Go
// configuration, Helm chart values, and matching middleware configurations.
// Each NAS gets its own key pair. TCSI endpoints are derived from apiurl by
// retaining only the original scheme and host (including any explicit port).
func Migrate(cfg CSIConfiguration) (*MigrationResult, error) {
	return migrateWithKeyGen(cfg, GenerateKeyPair)
}

type keyPairGenerator func() (privateKey, publicKey string, err error)

func migrateWithKeyGen(cfg CSIConfiguration, generateKeyPair keyPairGenerator) (*MigrationResult, error) {
	if len(cfg) == 0 {
		return nil, fmt.Errorf("configuration is empty")
	}

	result := &MigrationResult{
		GoConfiguration: make(map[string]*GoNASConfig, len(cfg)),
		HelmValues: &HelmValues{
			Controller: make(map[string]*HelmNASConfig, len(cfg)),
		},
		Middleware: make(map[string]*MiddlewareConfig, len(cfg)),
	}
	endpoints := make(map[string]string, len(cfg))

	names := make([]string, 0, len(cfg))
	for name := range cfg {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		nas := cfg[name]
		if name == "" || strings.ContainsRune(name, ':') {
			return nil, fmt.Errorf(
				"NAS name %q is invalid: must be non-empty and must not contain ':'",
				name,
			)
		}
		if nas == nil {
			return nil, fmt.Errorf("NAS %q: configuration is empty", name)
		}
		if strings.TrimSpace(nas.TCSIAddress) != "" || nas.PrivateKey != "" {
			return nil, fmt.Errorf(
				"NAS %q: already contains TCSI configuration; expected legacy apiurl configuration",
				name,
			)
		}

		address, err := deriveTCSIAddress(nas.APIUrl)
		if err != nil {
			return nil, fmt.Errorf("NAS %q: %w", name, err)
		}
		if other, ok := endpoints[address]; ok {
			return nil, fmt.Errorf(
				"NAS %q and NAS %q derive the same TCSI endpoint %q",
				other, name, address,
			)
		}
		endpoints[address] = name

		middlewareClient, err := migrateMiddlewareConfig(name, nas)
		if err != nil {
			return nil, err
		}

		privateKey, publicKey, err := generateKeyPair()
		if err != nil {
			return nil, fmt.Errorf("NAS %q: %w", name, err)
		}
		parsedPrivateKey, err := parsePrivateKey(DefaultKeyType, privateKey)
		if err != nil {
			return nil, fmt.Errorf("NAS %q: generated invalid privatekey: %w", name, err)
		}
		if err := validatePublicKey(publicKey, parsedPrivateKey); err != nil {
			return nil, fmt.Errorf("NAS %q: generated invalid publickey: %w", name, err)
		}
		middlewareClient.Keys = []*MiddlewareKey{
			{
				Alg:       DefaultKeyType,
				PublicKey: publicKey,
			},
		}

		result.GoConfiguration[name] = &GoNASConfig{
			TCSIAddress:        address,
			PrivateKeyAlg:      DefaultKeyType,
			PrivateKey:         privateKey,
			InsecureSkipVerify: nas.InsecureSkipVerify,
		}
		helmConfigurations := make(map[string]interface{}, len(nas.Configurations))
		for _, configName := range sortedConfigurationNames(nas.Configurations) {
			helmConfigurations[configName] = nil
		}
		result.HelmValues.Controller[name] = &HelmNASConfig{
			TCSIAddress:        address,
			PrivateKeyAlg:      DefaultKeyType,
			PrivateKey:         privateKey,
			InsecureSkipVerify: nas.InsecureSkipVerify,
			Configurations:     helmConfigurations,
		}
		result.Middleware[name] = &MiddlewareConfig{
			SchemaVersion: MiddlewareSchemaVersion,
			Clients: map[string]*MiddlewareClient{
				"default": middlewareClient,
			},
		}
	}

	return result, nil
}

func deriveTCSIAddress(apiURL string) (string, error) {
	raw := strings.TrimSpace(apiURL)
	if raw == "" {
		return "", fmt.Errorf("apiurl is required")
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		// Do not include the raw URL, which may contain credentials.
		return "", fmt.Errorf("apiurl is not a valid URL")
	}

	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("apiurl must use the http or https scheme")
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("apiurl must include a host")
	}

	// Retain the original scheme and host (including any explicit port), and
	// strip the API path, query, fragment, and any user info.
	return scheme + "://" + parsed.Host, nil
}

func migrateMiddlewareConfig(name string, nas *FreeNAS) (*MiddlewareClient, error) {
	if err := validateMiddlewareNFS(nas.NFS, "nfs"); err != nil {
		return nil, fmt.Errorf("NAS %q: %w", name, err)
	}
	if err := validateMiddlewareISCSI(nas.ISCSI, "iscsi"); err != nil {
		return nil, fmt.Errorf("NAS %q: %w", name, err)
	}
	if len(nas.Configurations) == 0 {
		return nil, fmt.Errorf("NAS %q: configurations must not be empty", name)
	}

	configurations := make(map[string]*Configuration, len(nas.Configurations))
	datasets := make(map[string]string, len(nas.Configurations))

	configNames := sortedConfigurationNames(nas.Configurations)
	for _, configName := range configNames {
		if configName == "" {
			return nil, fmt.Errorf("NAS %q: configuration name must not be empty", name)
		}
		if !helmConfigurationName.MatchString(configName) {
			return nil, fmt.Errorf(
				"NAS %q: configuration %q is not a valid Helm/StorageClass name: must be a lowercase DNS label",
				name, configName,
			)
		}
		config := nas.Configurations[configName]
		if config == nil {
			return nil, fmt.Errorf(
				"NAS %q: configuration %q is empty", name, configName,
			)
		}

		path := fmt.Sprintf("configurations.%s", configName)
		if !isSafeDatasetPath(config.Dataset) {
			return nil, fmt.Errorf(
				"NAS %q: %s.dataset is not a safe ZFS dataset path",
				name, path,
			)
		}
		if other, ok := datasets[config.Dataset]; ok {
			return nil, fmt.Errorf(
				"NAS %q: %s.dataset duplicates configurations.%s",
				name, path, other,
			)
		}
		datasets[config.Dataset] = configName

		if err := verifyDeletePolicy(config); err != nil {
			return nil, fmt.Errorf("NAS %q: %s.deletePolicy is invalid", name, path)
		}
		if err := validateMiddlewareNFS(config.NFS, path+".nfs"); err != nil {
			return nil, fmt.Errorf("NAS %q: %w", name, err)
		}
		if err := validateMiddlewareISCSI(config.ISCSI, path+".iscsi"); err != nil {
			return nil, fmt.Errorf("NAS %q: %w", name, err)
		}

		copied := *config
		configurations[configName] = &copied
	}

	return &MiddlewareClient{
		NFS:            nas.NFS,
		ISCSI:          nas.ISCSI,
		Configurations: configurations,
	}, nil
}

func sortedConfigurationNames(configurations map[string]*Configuration) []string {
	names := make([]string, 0, len(configurations))
	for name := range configurations {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func validatePublicKey(value string, privateKey *SigningKey) error {
	spec, err := privateKey.keyType.spec()
	if err != nil {
		return err
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil ||
		base64.StdEncoding.EncodeToString(raw) != value {
		return fmt.Errorf(
			"must be canonical base64 encoding of a %d-byte %s public key",
			spec.publicKeySize, privateKey.keyType,
		)
	}
	if len(raw) != spec.publicKeySize {
		return fmt.Errorf(
			"must decode to a %d-byte %s public key",
			spec.publicKeySize, privateKey.keyType,
		)
	}
	if !bytes.Equal(raw, privateKey.publicKey) {
		return fmt.Errorf("does not match privatekey")
	}
	return nil
}

func validateMiddlewareNFS(nfs *NFS, path string) error {
	if nfs == nil {
		return nil
	}
	if nfs.Server == "" {
		return fmt.Errorf("%s.server is required", path)
	}
	if strings.IndexFunc(nfs.Server, unicode.IsSpace) >= 0 ||
		strings.ContainsRune(nfs.Server, '/') {
		return fmt.Errorf("%s.server must be a host name or address", path)
	}
	for i, host := range nfs.AllowedHosts {
		if host == "" {
			return fmt.Errorf("%s.allowedhosts[%d] must not be empty", path, i)
		}
	}
	for i, network := range nfs.AllowedNetworks {
		if network == "" {
			return fmt.Errorf("%s.allowednetworks[%d] must not be empty", path, i)
		}
	}
	return nil
}

func validateMiddlewareISCSI(iscsi *ISCSI, path string) error {
	if iscsi == nil {
		return nil
	}
	if !isValidHostPort(iscsi.Portal) {
		return fmt.Errorf("%s.portal must be a host:port value", path)
	}
	if iscsi.PortalID < 1 {
		return fmt.Errorf("%s.portalid must be at least 1", path)
	}
	if iscsi.VolBlockSize != "" && !validVolBlockSizes[iscsi.VolBlockSize] {
		return fmt.Errorf("%s.volblocksize is invalid", path)
	}
	return nil
}

func isValidHostPort(value string) bool {
	if value == "" || strings.IndexFunc(value, unicode.IsSpace) >= 0 {
		return false
	}

	var host, portText string
	if strings.HasPrefix(value, "[") {
		end := strings.Index(value, "]")
		if end == -1 || end+1 >= len(value) || value[end+1] != ':' {
			return false
		}
		host = value[1:end]
		portText = value[end+2:]
		if host == "" || strings.ContainsRune(host, ']') {
			return false
		}
	} else {
		lastColon := strings.LastIndex(value, ":")
		if lastColon == -1 {
			return false
		}
		host = value[:lastColon]
		portText = value[lastColon+1:]
		if host == "" || strings.ContainsAny(host, ":]") {
			return false
		}
	}

	if portText == "" {
		return false
	}
	for _, r := range portText {
		if r < '0' || r > '9' {
			return false
		}
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return false
	}
	return true
}

func isSafeDatasetPath(dataset string) bool {
	if dataset == "" ||
		strings.HasPrefix(dataset, "/") ||
		strings.HasSuffix(dataset, "/") ||
		strings.Contains(dataset, "//") {
		return false
	}

	for _, r := range dataset {
		if r <= 0x20 || r == 0x7f || r == '@' || r == '#' {
			return false
		}
	}

	for _, component := range strings.Split(dataset, "/") {
		if component == "" || component == "." || component == ".." {
			return false
		}
		if len([]rune(component)) > 255 {
			return false
		}
	}
	return true
}
