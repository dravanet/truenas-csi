package config

import (
	"bytes"
	"crypto/mldsa"
	"encoding/base64"
	"encoding/hex"
	"testing"
)

func TestDeriveKeyIDKnownAnswerVectors(t *testing.T) {
	seed := make([]byte, keySeedSize)
	for i := range seed {
		seed[i] = byte(i)
	}
	for _, test := range []struct {
		keyType KeyType
		want    string
	}{
		{KeyTypeMLDSA44, `5xxIntTC5zH9vnjHZHl53JhyII73ukQ7WGrutFP-pDM`},
		{KeyTypeMLDSA65, `3uRIbWb-0C7aYt0_x6RI5eJWXxytn49zddRf2bOyQaM`},
		{KeyTypeMLDSA87, `7r8zfx7mc5XuaQx50Sb4crpaYKKRpqVI-WAkN2gpFIQ`},
	} {
		key, err := NewSigningKey(test.keyType, seed)
		if err != nil {
			t.Fatalf("NewSigningKey(%s): %v", test.keyType, err)
		}
		if key.KeyID() != test.want {
			t.Fatalf("%s key ID = %q, want %q", test.keyType, key.KeyID(), test.want)
		}
		derived, err := DeriveKeyID(test.keyType, key.PublicKey())
		if err != nil {
			t.Fatal(err)
		}
		if derived != test.want {
			t.Fatalf("DeriveKeyID(%s) = %q, want %q", test.keyType, derived, test.want)
		}
	}
}

func TestMLDSASignKnownAnswerVector(t *testing.T) {
	seed := make([]byte, keySeedSize)
	for i := range seed {
		seed[i] = byte(i)
	}
	for _, test := range []struct {
		keyType       KeyType
		params        mldsa.Parameters
		payloadHex    string
		wantSignature string
	}{
		{
			keyType:       KeyTypeMLDSA44,
			params:        mldsa.MLDSA44(),
			payloadHex:    `747275656e61732d6373692d617574682d7632000000002b357878496e745443357a4839766e6a485a486c35334a687949493733756b5137574772757446502d70444d0000001f2f6373692e76312e436f6e74726f6c6c65722f437265617465566f6c756d650000000a3137303030303030303000000010000102030405060708090a0b0c0d0e0f0000002095aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471`,
			wantSignature: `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`,
		},
		{
			keyType:       KeyTypeMLDSA65,
			params:        mldsa.MLDSA65(),
			payloadHex:    `747275656e61732d6373692d617574682d7632000000002b337552496257622d304337615974305f7836524935654a57587879746e34397a6464526632624f7951614d0000001f2f6373692e76312e436f6e74726f6c6c65722f437265617465566f6c756d650000000a3137303030303030303000000010000102030405060708090a0b0c0d0e0f0000002095aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471`,
			wantSignature: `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`,
		},
	} {
		t.Run(string(test.keyType), func(t *testing.T) {
			key, err := NewSigningKey(test.keyType, seed)
			if err != nil {
				t.Fatal(err)
			}
			payload, err := hex.DecodeString(test.payloadHex)
			if err != nil {
				t.Fatal(err)
			}
			signature, err := key.Sign(payload)
			if err != nil {
				t.Fatal(err)
			}
			if got := base64.StdEncoding.EncodeToString(signature); got != test.wantSignature {
				t.Fatalf("unexpected signature: got %s, want %s", got, test.wantSignature)
			}

			publicKey, err := mldsa.NewPublicKey(test.params, key.PublicKey())
			if err != nil {
				t.Fatal(err)
			}
			if err := mldsa.Verify(publicKey, payload, signature, nil); err != nil {
				t.Fatalf("generated signature did not verify: %v", err)
			}
		})
	}
}

func TestSigningKeySignAllTypes(t *testing.T) {
	seed := bytes.Repeat([]byte{0x42}, keySeedSize)
	message := []byte("truenas-csi signing test")
	for _, keyType := range []KeyType{
		KeyTypeMLDSA44,
		KeyTypeMLDSA65,
		KeyTypeMLDSA87,
	} {
		t.Run(string(keyType), func(t *testing.T) {
			key, err := NewSigningKey(keyType, seed)
			if err != nil {
				t.Fatal(err)
			}
			signature, err := key.Sign(message)
			if err != nil {
				t.Fatal(err)
			}
			if len(signature) != key.SignatureSize() {
				t.Fatalf(
					"signature size = %d, want %d",
					len(signature), key.SignatureSize(),
				)
			}
			switch keyType {
			case KeyTypeMLDSA44:
				verifyMLDSA(t, mldsa.MLDSA44(), key.PublicKey(), message, signature)
			case KeyTypeMLDSA65:
				verifyMLDSA(t, mldsa.MLDSA65(), key.PublicKey(), message, signature)
			case KeyTypeMLDSA87:
				verifyMLDSA(t, mldsa.MLDSA87(), key.PublicKey(), message, signature)
			}
		})
	}
}

func verifyMLDSA(
	t *testing.T,
	params mldsa.Parameters,
	rawPublicKey, message, signature []byte,
) {
	t.Helper()
	publicKey, err := mldsa.NewPublicKey(params, rawPublicKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := mldsa.Verify(publicKey, message, signature, nil); err != nil {
		t.Fatalf("signature did not verify: %v", err)
	}
}

func TestRejectsEd25519KeyType(t *testing.T) {
	seed := bytes.Repeat([]byte{1}, keySeedSize)
	if _, err := ParseKeyType("ed25519"); err == nil {
		t.Fatal("expected ed25519 key type to be rejected")
	}
	if _, err := NewSigningKey(KeyType("ed25519"), seed); err == nil {
		t.Fatal("expected ed25519 signing key to be rejected")
	}
	if _, err := DeriveKeyID(KeyType("ed25519"), make([]byte, 32)); err == nil {
		t.Fatal("expected ed25519 key ID derivation to be rejected")
	}
}
