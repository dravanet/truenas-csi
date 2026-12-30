package config

import (
	"crypto/mldsa"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strings"
)

// KeyType identifies a supported TCSI request signing key algorithm.
type KeyType string

const (
	KeyTypeMLDSA44 KeyType = "ml-dsa-44"
	KeyTypeMLDSA65 KeyType = "ml-dsa-65"
	KeyTypeMLDSA87 KeyType = "ml-dsa-87"
	DefaultKeyType         = KeyTypeMLDSA65
	keyIDDomain            = "truenas-csi-key-v1\x00"
	keySeedSize            = 32
)

type keyTypeSpec struct {
	publicKeySize int
	signatureSize int
	params        mldsa.Parameters
}

var keyTypeSpecs = map[KeyType]keyTypeSpec{
	KeyTypeMLDSA44: {
		publicKeySize: mldsa.MLDSA44PublicKeySize,
		signatureSize: mldsa.MLDSA44SignatureSize,
		params:        mldsa.MLDSA44(),
	},
	KeyTypeMLDSA65: {
		publicKeySize: mldsa.MLDSA65PublicKeySize,
		signatureSize: mldsa.MLDSA65SignatureSize,
		params:        mldsa.MLDSA65(),
	},
	KeyTypeMLDSA87: {
		publicKeySize: mldsa.MLDSA87PublicKeySize,
		signatureSize: mldsa.MLDSA87SignatureSize,
		params:        mldsa.MLDSA87(),
	},
}

// String returns the configured key type name.
func (keyType KeyType) String() string {
	return string(keyType)
}

// ParseKeyType validates a configured key type name.
func ParseKeyType(value string) (KeyType, error) {
	keyType := KeyType(value)
	if _, ok := keyTypeSpecs[keyType]; !ok {
		return "", fmt.Errorf(
			"unsupported key type %q: must be one of %s",
			value, strings.Join(supportedKeyTypes(), ", "),
		)
	}
	return keyType, nil
}

func supportedKeyTypes() []string {
	return []string{
		string(KeyTypeMLDSA44),
		string(KeyTypeMLDSA65),
		string(KeyTypeMLDSA87),
	}
}

func (keyType KeyType) spec() (keyTypeSpec, error) {
	spec, ok := keyTypeSpecs[keyType]
	if !ok {
		return keyTypeSpec{}, fmt.Errorf(
			"unsupported key type %q: must be one of %s",
			keyType, strings.Join(supportedKeyTypes(), ", "),
		)
	}
	return spec, nil
}

// DeriveKeyID returns the hidden wire key ID for a raw public key.
func DeriveKeyID(keyType KeyType, rawPublicKey []byte) (string, error) {
	spec, err := keyType.spec()
	if err != nil {
		return "", err
	}
	if len(rawPublicKey) != spec.publicKeySize {
		return "", fmt.Errorf(
			"%s public key must be %d bytes, got %d",
			keyType, spec.publicKeySize, len(rawPublicKey),
		)
	}

	hash := sha256.New()
	_, _ = hash.Write([]byte(keyIDDomain))
	_, _ = hash.Write([]byte(keyType))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(rawPublicKey)
	return base64.RawURLEncoding.EncodeToString(hash.Sum(nil)), nil
}

// SigningKey is a parsed TCSI private signing key.
type SigningKey struct {
	keyType       KeyType
	publicKey     []byte
	keyID         string
	signatureSize int
	mldsaKey      *mldsa.PrivateKey
}

// NewSigningKey creates a signing key from a raw 32-byte seed.
func NewSigningKey(keyType KeyType, seed []byte) (*SigningKey, error) {
	spec, err := keyType.spec()
	if err != nil {
		return nil, err
	}
	if len(seed) != keySeedSize {
		return nil, fmt.Errorf(
			"%s private key seed must be %d bytes, got %d",
			keyType, keySeedSize, len(seed),
		)
	}

	privateKey, err := mldsa.NewPrivateKey(spec.params, seed)
	if err != nil {
		return nil, fmt.Errorf("invalid %s private key: %w", keyType, err)
	}
	key := &SigningKey{
		keyType:       keyType,
		publicKey:     append([]byte(nil), privateKey.PublicKey().Bytes()...),
		signatureSize: spec.signatureSize,
		mldsaKey:      privateKey,
	}

	key.keyID, err = DeriveKeyID(keyType, key.publicKey)
	if err != nil {
		return nil, err
	}
	return key, nil
}

// Type returns the key algorithm.
func (key *SigningKey) Type() KeyType {
	return key.keyType
}

// KeyID returns the derived wire key ID.
func (key *SigningKey) KeyID() string {
	return key.keyID
}

// SignatureSize returns the signature size in bytes.
func (key *SigningKey) SignatureSize() int {
	return key.signatureSize
}

// PublicKey returns a copy of the raw public key bytes.
func (key *SigningKey) PublicKey() []byte {
	return append([]byte(nil), key.publicKey...)
}

// Sign signs message with the configured key algorithm.
func (key *SigningKey) Sign(message []byte) ([]byte, error) {
	return key.mldsaKey.SignDeterministic(message, nil)
}

func parsePrivateKey(keyType KeyType, value string) (*SigningKey, error) {
	if _, err := keyType.spec(); err != nil {
		return nil, err
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil ||
		len(raw) != keySeedSize ||
		base64.StdEncoding.EncodeToString(raw) != value {
		return nil, fmt.Errorf(
			"must be canonical padded base64 encoding of a %d-byte %s private key seed",
			keySeedSize, keyType,
		)
	}
	return NewSigningKey(keyType, raw)
}
