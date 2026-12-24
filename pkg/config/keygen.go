package config

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
)

// GenerateKeyPair generates an Ed25519 key pair for TCSI request signing.
// It returns the canonical padded base64 encoding of the raw 32-byte private
// seed and the matching raw 32-byte public key.
func GenerateKeyPair() (privateKey, publicKey string, err error) {
	seed := make([]byte, ed25519.SeedSize)
	if _, err = rand.Read(seed); err != nil {
		return "", "", fmt.Errorf("generate Ed25519 key: %w", err)
	}

	key := ed25519.NewKeyFromSeed(seed)
	public := key.Public().(ed25519.PublicKey)

	return base64.StdEncoding.EncodeToString(seed),
		base64.StdEncoding.EncodeToString(public),
		nil
}
