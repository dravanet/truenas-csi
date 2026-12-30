package config

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
)

// GenerateKeyPair generates the default ML-DSA-65 key pair for TCSI request signing.
// It returns the canonical padded base64 encoding of the raw 32-byte private
// seed and the matching raw public key.
func GenerateKeyPair() (privateKey, publicKey string, err error) {
	return GenerateKeyPairForType(DefaultKeyType)
}

// GenerateKeyPairForType generates a key pair for the given algorithm.
func GenerateKeyPairForType(keyType KeyType) (privateKey, publicKey string, err error) {
	if _, err := keyType.spec(); err != nil {
		return "", "", err
	}

	seed := make([]byte, keySeedSize)
	if _, err = rand.Read(seed); err != nil {
		return "", "", fmt.Errorf("generate %s key: %w", keyType, err)
	}

	key, err := NewSigningKey(keyType, seed)
	if err != nil {
		return "", "", err
	}

	return base64.StdEncoding.EncodeToString(seed),
		base64.StdEncoding.EncodeToString(key.PublicKey()),
		nil
}
