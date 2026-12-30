package config

import (
	"bytes"
	"crypto/mldsa"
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
	if len(seed) != keySeedSize {
		t.Fatalf("unexpected private key seed length: %d", len(seed))
	}
	if base64.StdEncoding.EncodeToString(seed) != privateKey {
		t.Fatal("private key is not canonical padded base64")
	}
	parsed, err := parsePrivateKey(DefaultKeyType, privateKey)
	if err != nil {
		t.Fatalf("generated private key is invalid: %v", err)
	}

	rawPublic, err := base64.StdEncoding.DecodeString(publicKey)
	if err != nil {
		t.Fatalf("public key is not base64: %v", err)
	}
	if len(rawPublic) != mldsa.MLDSA65PublicKeySize {
		t.Fatalf("unexpected public key length: %d", len(rawPublic))
	}
	if base64.StdEncoding.EncodeToString(rawPublic) != publicKey {
		t.Fatal("public key is not canonical padded base64")
	}

	expectedKey, err := NewSigningKey(DefaultKeyType, seed)
	if err != nil {
		t.Fatalf("failed deriving expected key: %v", err)
	}
	if !bytes.Equal(expectedKey.PublicKey(), rawPublic) {
		t.Fatal("generated public key does not match private key")
	}
	if !bytes.Equal(parsed.PublicKey(), rawPublic) {
		t.Fatal("parsed public key does not match generated public key")
	}

	otherPrivate, otherPublic, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("second GenerateKeyPair failed: %v", err)
	}
	if privateKey == otherPrivate || publicKey == otherPublic {
		t.Fatal("GenerateKeyPair returned a repeated key")
	}
}

func TestGenerateKeyPairForType(t *testing.T) {
	tests := map[KeyType]int{
		KeyTypeMLDSA44: mldsa.MLDSA44PublicKeySize,
		KeyTypeMLDSA65: mldsa.MLDSA65PublicKeySize,
		KeyTypeMLDSA87: mldsa.MLDSA87PublicKeySize,
	}
	for keyType, publicKeySize := range tests {
		t.Run(string(keyType), func(t *testing.T) {
			privateKey, publicKey, err := GenerateKeyPairForType(keyType)
			if err != nil {
				t.Fatalf("GenerateKeyPairForType failed: %v", err)
			}

			seed, err := base64.StdEncoding.DecodeString(privateKey)
			if err != nil || len(seed) != keySeedSize ||
				base64.StdEncoding.EncodeToString(seed) != privateKey {
				t.Fatalf("invalid private key encoding")
			}
			rawPublic, err := base64.StdEncoding.DecodeString(publicKey)
			if err != nil || len(rawPublic) != publicKeySize ||
				base64.StdEncoding.EncodeToString(rawPublic) != publicKey {
				t.Fatalf("invalid public key encoding or size")
			}
			parsed, err := parsePrivateKey(keyType, privateKey)
			if err != nil {
				t.Fatalf("parsePrivateKey failed: %v", err)
			}
			if parsed.Type() != keyType {
				t.Fatalf("type = %q, want %q", parsed.Type(), keyType)
			}
			if !bytes.Equal(parsed.PublicKey(), rawPublic) {
				t.Fatal("public key does not match private key")
			}
			if parsed.KeyID() == "" {
				t.Fatal("missing key id")
			}
		})
	}
}

func TestGenerateKeyPairForTypeRejectsUnknownType(t *testing.T) {
	for _, value := range []string{"rsa", "ed25519"} {
		if _, _, err := GenerateKeyPairForType(KeyType(value)); err == nil {
			t.Fatalf("expected unsupported key type %q to be rejected", value)
		}
	}
}
