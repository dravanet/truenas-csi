package config

import (
	"fmt"
	"strings"
)

// CSIConfiguration
type CSIConfiguration map[string]*FreeNAS

const (
	NasSelector          = "truenas-csi.dravanet.net/nas"
	ConfigSelector       = "truenas-csi.dravanet.net/config"
	DefaultConfiguration = "default"
)

// FreeNAS API access parameters
type FreeNAS struct {
	APIUrl string `yaml:"apiurl"`

	// FreeNAS : User & password
	Username string `yaml:"username,omitempty"`
	Password string `yaml:"password,omitempty"`

	// TrueNAS Core : ApiKey
	APIKey string `yaml:"apikey,omitempty"`

	// PrivateKeyAlg identifies the algorithm of PrivateKey. It is required
	// when PrivateKey is set; DefaultKeyType is only used for key generation
	// and migration.
	PrivateKeyAlg KeyType `yaml:"privatekeyalg,omitempty"`

	// PrivateKey is the canonical padded base64 encoding of the raw 32-byte
	// seed used to sign requests sent through tcsi. It is required when
	// tcsiaddress is set.
	PrivateKey string `yaml:"privatekey,omitempty"`

	// TCSIAddress, when set, makes the controller forward all controller requests
	// for this NAS to another instance of this driver, normally the embedded
	// TrueNAS TCSI controller in middlewared, instead of using the TrueNAS API.
	// The remote must use the same NAS key and return this driver's volume
	// context. The grpcs://, https:// and tls:// schemes enable TLS; other
	// supported forms use plaintext.
	TCSIAddress string `yaml:"tcsiaddress,omitempty"`

	// InsecureSkipVerify disables TLS certificate verification for this NAS.
	// It applies to HTTPS apiurl and TLS tcsiaddress connections.
	InsecureSkipVerify bool `yaml:"insecureSkipVerify,omitempty"`

	// NFS holds global nfs configuration
	NFS *NFS `yaml:"nfs,omitempty"`

	// ISCSI holds global iSCSI configuration
	ISCSI *ISCSI `yaml:"iscsi,omitempty"`

	Configurations map[string]*Configuration `yaml:"configurations,omitempty"`

	name                  string
	rootDsToConfiguration map[string]*Configuration
	privateKey            *SigningKey
}

// Name return NAS configuration's name
func (nas *FreeNAS) Name() string {
	return nas.name
}

// DeletePolicy specifies delete policy for a configuration
type DeletePolicy string

const (
	DeletePolicyDelete DeletePolicy = "delete"
	DeletePolicyRetain DeletePolicy = "retain"
)

// Configuration holds common configuration for nfs/iscsi shares
type Configuration struct {
	// Dataset specifies the dataset to hold volumes
	Dataset string `yaml:"dataset"`

	// Sparse means to allocate sparse datasets/volumes (i.e. without refreservation)
	// Quota will be enforced always.
	Sparse bool `yaml:"sparse,omitempty"`

	// DeletePolicy specifies delete policy for this configuration
	DeletePolicy DeletePolicy `yaml:"deletePolicy"`

	// NFS holds nfs sub-configuration
	NFS *NFS `yaml:"nfs,omitempty"`

	// ISCSI holds iSCSI sub-configuration
	ISCSI *ISCSI `yaml:"iscsi,omitempty"`
}

// NFS holds configuration for Filesystem Volumes
type NFS struct {
	Server string `yaml:"server"`

	AllowedHosts    []string `yaml:"allowedhosts"`
	AllowedNetworks []string `yaml:"allowednetworks"`
}

// ISCSI holds configuration for Block Volumes
type ISCSI struct {
	Portal                 string `yaml:"portal"`
	PortalID               int    `yaml:"portalid"`
	VolBlockSize           string `yaml:"volblocksize,omitempty"`
	DisableReportBlockSize bool   `yaml:"disableReportBlockSize,omitempty"`
}

// Validate validates configuration
func (cfg *CSIConfiguration) Validate() error {
	for name, nas := range *cfg {
		if name == "" || strings.ContainsRune(name, ':') {
			return fmt.Errorf(
				"NAS name %q is invalid: must be non-empty and must not contain ':'",
				name,
			)
		}

		if err := nas.Validate(); err != nil {
			return err
		}

		nas.name = name
	}

	return nil
}

// Validate checks configuration that sane values are specifies.
// - performs uniqueness check among RootDatasets
func (nas *FreeNAS) Validate() error {
	nas.rootDsToConfiguration = make(map[string]*Configuration)
	nas.privateKey = nil
	if nas.PrivateKey != "" || nas.PrivateKeyAlg != "" {
		if nas.PrivateKeyAlg == "" {
			return fmt.Errorf("privatekeyalg is required when privatekey is set")
		}
		if nas.PrivateKey == "" {
			return fmt.Errorf(
				"privatekey is required when privatekeyalg is set",
			)
		}
		keyType, err := ParseKeyType(string(nas.PrivateKeyAlg))
		if err != nil {
			return fmt.Errorf("invalid privatekeyalg: %w", err)
		}
		key, err := parsePrivateKey(keyType, nas.PrivateKey)
		if err != nil {
			return fmt.Errorf("invalid privatekey: %w", err)
		}
		nas.privateKey = key
	}

	if strings.TrimSpace(nas.TCSIAddress) != "" {
		if nas.PrivateKey == "" {
			return fmt.Errorf("privatekey is required for tcsiaddress")
		}
		// The remote middleware owns configurations and all per-configuration
		// settings when tcsiaddress is used.
		return nil
	}

	for name, cfg := range nas.Configurations {
		if cfg == nil {
			return fmt.Errorf("configuration %q is empty", name)
		}
		if strings.TrimSpace(cfg.Dataset) == "" {
			return fmt.Errorf("configuration %q: dataset is required", name)
		}
		if _, ok := nas.rootDsToConfiguration[cfg.Dataset]; ok {
			return fmt.Errorf("RootDataset \"%s\" is duplicated in configuration", cfg.Dataset)
		}

		if err := verifyDeletePolicy(cfg); err != nil {
			return err
		}

		// use global nfs/iscsi settings
		if cfg.NFS == nil {
			cfg.NFS = nas.NFS
		}
		if cfg.ISCSI == nil {
			cfg.ISCSI = nas.ISCSI
		}

		nas.rootDsToConfiguration[cfg.Dataset] = cfg
	}

	return nil
}

func (cfg *FreeNAS) GetDeletePolicyForRootDataset(rootds string) DeletePolicy {
	return cfg.rootDsToConfiguration[rootds].DeletePolicy
}

func (cfg *FreeNAS) GetSparseForRootDataset(rootds string) bool {
	return cfg.rootDsToConfiguration[rootds].Sparse
}

// SigningKey returns the parsed private key for tcsi.
func (nas *FreeNAS) SigningKey() *SigningKey {
	return nas.privateKey
}

func verifyDeletePolicy(c *Configuration) error {
	switch c.DeletePolicy {
	case DeletePolicyDelete, DeletePolicyRetain:
	default:
		return fmt.Errorf("Invalid deletePolicy specified")
	}

	return nil
}
