package config

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"testing"
)

func TestGenerateKeyPair(t *testing.T) {
	privateKey, publicKey, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair failed: %v", err)
	}

	seed, err := base64.StdEncoding.DecodeString(privateKey)
	if err != nil {
		t.Fatalf("private key is not base64: %v", err)
	}
	if len(seed) != ed25519.SeedSize {
		t.Fatalf("unexpected private key seed length: %d", len(seed))
	}
	if base64.StdEncoding.EncodeToString(seed) != privateKey {
		t.Fatal("private key is not canonical padded base64")
	}
	if _, err := parsePrivateKey(privateKey); err != nil {
		t.Fatalf("generated private key is invalid: %v", err)
	}

	rawPublic, err := base64.StdEncoding.DecodeString(publicKey)
	if err != nil {
		t.Fatalf("public key is not base64: %v", err)
	}
	if len(rawPublic) != ed25519.PublicKeySize {
		t.Fatalf("unexpected public key length: %d", len(rawPublic))
	}
	if base64.StdEncoding.EncodeToString(rawPublic) != publicKey {
		t.Fatal("public key is not canonical padded base64")
	}

	expectedPublic := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	if !bytes.Equal(expectedPublic, rawPublic) {
		t.Fatal("generated public key does not match private key")
	}

	otherPrivate, otherPublic, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("second GenerateKeyPair failed: %v", err)
	}
	if privateKey == otherPrivate || publicKey == otherPublic {
		t.Fatal("GenerateKeyPair returned a repeated key")
	}
}
