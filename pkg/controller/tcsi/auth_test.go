package tcsi

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/dravanet/truenas-csi/pkg/config"
	"github.com/dravanet/truenas-csi/pkg/csi"
)

const testKeySeedSize = 32

var testSeed0 = bytes.Repeat([]byte{0}, testKeySeedSize)

func testSigningKeyFor(t *testing.T, keyType config.KeyType, seed []byte) *config.SigningKey {
	t.Helper()
	key, err := config.NewSigningKey(keyType, seed)
	if err != nil {
		t.Fatalf("failed creating %s signing key: %v", keyType, err)
	}
	return key
}

func testSigningKey() *config.SigningKey {
	key, err := config.NewSigningKey(config.DefaultKeyType, testSeed0)
	if err != nil {
		panic(err)
	}
	return key
}

func TestCrossLanguageKnownAnswerVector(t *testing.T) {
	request := &csi.CreateVolumeRequest{
		Name: "pvc-1",
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: 1 << 30,
			LimitBytes:    2 << 30,
		},
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
				},
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{
						FsType:     "ext4",
						MountFlags: []string{"noatime", "nodiratime"},
					},
				},
			},
			{
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
				AccessType: &csi.VolumeCapability_Block{
					Block: &csi.VolumeCapability_BlockVolume{},
				},
			},
		},
		Parameters: map[string]string{
			"z":                   "last",
			config.ConfigSelector: "default",
			"a":                   "first",
		},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: "tank/csi/source@snap",
				},
			},
		},
	}

	canonical, err := canonicalRequest(request)
	if err != nil {
		t.Fatalf("failed canonicalizing vector request: %v", err)
	}
	const wantCanonical = "0000001a6373692e76312e437265617465566f6c756d65526571756573740000000500000001000000057076632d310000000200000040000000146373692e76312e436170616369747952616e676500000002000000010000000a31303733373431383234000000020000000a323134373438333634380000000300000002000000ba000000176373692e76312e566f6c756d654361706162696c697479000000020000000200000058000000236373692e76312e566f6c756d654361706162696c6974792e4d6f756e74566f6c756d65000000020000000100000004657874340000000200000002000000076e6f6174696d650000000a6e6f6469726174696d650000000300000033000000226373692e76312e566f6c756d654361706162696c6974792e4163636573734d6f6465000000010000000100000001340000008d000000176373692e76312e566f6c756d654361706162696c69747900000002000000010000002b000000236373692e76312e566f6c756d654361706162696c6974792e426c6f636b566f6c756d65000000000000000300000033000000226373692e76312e566f6c756d654361706162696c6974792e4163636573734d6f64650000000100000001000000013100000004000000030000000e00000001610000000566697273740000002e0000001f747275656e61732d6373692e64726176616e65742e6e65742f636f6e6669670000000764656661756c740000000d000000017a000000046c61737400000006000000770000001a6373692e76312e566f6c756d65436f6e74656e74536f7572636500000001000000010000004d000000296373692e76312e566f6c756d65436f6e74656e74536f757263652e536e617073686f74536f7572636500000001000000010000001474616e6b2f6373692f736f7572636540736e6170"
	if got := hex.EncodeToString(canonical); got != wantCanonical {
		t.Fatalf("unexpected canonical request bytes:\n got %s\nwant %s", got, wantCanonical)
	}

	digest, err := requestDigest(request)
	if err != nil {
		t.Fatalf("failed digesting vector request: %v", err)
	}
	const wantDigest = "95aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471"
	if got := hex.EncodeToString(digest); got != wantDigest {
		t.Fatalf("unexpected digest: got %s, want %s", got, wantDigest)
	}

	seed := make([]byte, testKeySeedSize)
	for i := range seed {
		seed[i] = byte(i)
	}
	nonce := make([]byte, nonceSize)
	for i := range nonce {
		nonce[i] = byte(i)
	}
	method := "/csi.v1.Controller/CreateVolume"
	timestamp := "1700000000"
	key := testSigningKeyFor(t, config.KeyTypeMLDSA44, seed)
	if got := key.KeyID(); got != "5xxIntTC5zH9vnjHZHl53JhyII73ukQ7WGrutFP-pDM" {
		t.Fatalf("unexpected key ID: %q", got)
	}

	payloadV1 := canonicalPayloadV1(method, timestamp, nonce, digest)
	const wantPayloadV1 = "747275656e61732d6373692d617574682d7631000000001f2f6373692e76312e436f6e74726f6c6c65722f437265617465566f6c756d650000000a3137303030303030303000000010000102030405060708090a0b0c0d0e0f0000002095aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471"
	if got := hex.EncodeToString(payloadV1); got != wantPayloadV1 {
		t.Fatalf("unexpected v1 canonical payload:\n got %s\nwant %s", got, wantPayloadV1)
	}
	signatureV1, err := key.Sign(payloadV1)
	if err != nil {
		t.Fatal(err)
	}
	const wantSignatureV1 = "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"
	if got := base64.StdEncoding.EncodeToString(signatureV1); got != wantSignatureV1 {
		t.Fatalf("unexpected v1 signature: got %s, want %s", got, wantSignatureV1)
	}

	payloadV2 := canonicalPayloadV2(method, timestamp, key.KeyID(), nonce, digest)
	const wantPayloadV2 = "747275656e61732d6373692d617574682d7632000000002b357878496e745443357a4839766e6a485a486c35334a687949493733756b5137574772757446502d70444d0000001f2f6373692e76312e436f6e74726f6c6c65722f437265617465566f6c756d650000000a3137303030303030303000000010000102030405060708090a0b0c0d0e0f0000002095aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471"
	if got := hex.EncodeToString(payloadV2); got != wantPayloadV2 {
		t.Fatalf("unexpected v2 canonical payload: %s", got)
	}
	signatureV2, err := key.Sign(payloadV2)
	if err != nil {
		t.Fatalf("failed signing vector payload: %v", err)
	}
	const wantSignatureV2 = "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"
	if got := base64.StdEncoding.EncodeToString(signatureV2); got != wantSignatureV2 {
		t.Fatalf("unexpected v2 signature: got %s, want %s", got, wantSignatureV2)
	}
}

func TestCrossLanguageMLDSAKnownAnswerVector(t *testing.T) {
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i)
	}
	key := testSigningKeyFor(t, config.KeyTypeMLDSA65, seed)
	if got := key.KeyID(); got != "3uRIbWb-0C7aYt0_x6RI5eJWXxytn49zddRf2bOyQaM" {
		t.Fatalf("unexpected ML-DSA-65 key ID: %q", got)
	}

	digest, err := hex.DecodeString(
		"95aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471",
	)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, nonceSize)
	for i := range nonce {
		nonce[i] = byte(i)
	}
	payload := canonicalPayloadV2(
		"/csi.v1.Controller/CreateVolume",
		"1700000000",
		key.KeyID(),
		nonce,
		digest,
	)
	if got := hex.EncodeToString(payload); got != "747275656e61732d6373692d617574682d7632000000002b337552496257622d304337615974305f7836524935654a57587879746e34397a6464526632624f7951614d0000001f2f6373692e76312e436f6e74726f6c6c65722f437265617465566f6c756d650000000a3137303030303030303000000010000102030405060708090a0b0c0d0e0f0000002095aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471" {
		t.Fatalf("unexpected ML-DSA v2 payload: %s", got)
	}
	signature, err := key.Sign(payload)
	if err != nil {
		t.Fatal(err)
	}
	wantSignature := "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"
	if got := base64.StdEncoding.EncodeToString(signature); got != wantSignature {
		t.Fatalf("unexpected ML-DSA signature: got %s, want %s", got, wantSignature)
	}
}

func TestRequestSignerMetadataUsesNASKey(t *testing.T) {
	signer, err := newRequestSigner(testSigningKey())
	if err != nil {
		t.Fatalf("failed creating signer: %v", err)
	}
	signer.now = func() time.Time { return time.Unix(1700000000, 0) }
	nonce := bytes.Repeat([]byte{0x5a}, nonceSize)

	tests := []struct {
		name    string
		method  string
		request proto.Message
	}{
		{
			name:   "create volume",
			method: "/csi.v1.Controller/CreateVolume",
			request: &csi.CreateVolumeRequest{
				Name:       "pvc-1",
				Parameters: map[string]string{config.ConfigSelector: "default"},
			},
		},
		{
			name:   "delete existing volume",
			method: "/csi.v1.Controller/DeleteVolume",
			request: &csi.DeleteVolumeRequest{
				VolumeId: "tank/sparse/x",
			},
		},
		{
			name:    "identity",
			method:  "/csi.v1.Identity/GetPluginInfo",
			request: &csi.GetPluginInfoRequest{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			signer.random = bytes.NewReader(nonce)
			ctx, err := signer.sign(context.Background(), test.method, test.request)
			if err != nil {
				t.Fatalf("signing failed: %v", err)
			}
			md, ok := metadata.FromOutgoingContext(ctx)
			if !ok {
				t.Fatal("missing outgoing metadata")
			}
			verifyMetadata(
				t, test.method, test.request, md, testSigningKey(),
			)
		})
	}
}

func verifyMetadata(
	t *testing.T,
	method string,
	request proto.Message,
	md metadata.MD,
	expectedKey *config.SigningKey,
) {
	t.Helper()

	getSingle := func(key string) string {
		values := md.Get(key)
		if len(values) != 1 {
			t.Fatalf("metadata %s = %v, want one value", key, values)
		}
		return values[0]
	}
	keyID := getSingle(metadataKeyID)
	if keyID != expectedKey.KeyID() {
		t.Fatalf("metadata key id = %q, want %q", keyID, expectedKey.KeyID())
	}
	timestamp := getSingle(metadataTimestamp)
	if _, err := strconv.ParseInt(timestamp, 10, 64); err != nil {
		t.Fatalf("invalid timestamp metadata %q", timestamp)
	}
	nonce, err := base64.StdEncoding.DecodeString(getSingle(metadataNonce))
	if err != nil || len(nonce) != nonceSize {
		t.Fatalf("invalid nonce metadata: %q", getSingle(metadataNonce))
	}
	signature, err := base64.StdEncoding.DecodeString(
		getSingle(metadataSignature),
	)
	if err != nil || len(signature) != expectedKey.SignatureSize() {
		t.Fatalf("invalid signature metadata")
	}
	digest, err := requestDigest(request)
	if err != nil {
		t.Fatalf("failed digesting request: %v", err)
	}
	payload := canonicalPayloadV2(
		method, timestamp, keyID, nonce, digest,
	)
	if err := verifySignature(
		expectedKey.Type(), expectedKey.PublicKey(), payload, signature,
	); err != nil {
		t.Fatalf(
			"signature did not verify for method %q: %v",
			method, err,
		)
	}
}

func verifySignature(
	keyType config.KeyType,
	publicKey, payload, signature []byte,
) error {
	switch keyType {
	case config.KeyTypeMLDSA44, config.KeyTypeMLDSA65, config.KeyTypeMLDSA87:
		params := map[config.KeyType]mldsa.Parameters{
			config.KeyTypeMLDSA44: mldsa.MLDSA44(),
			config.KeyTypeMLDSA65: mldsa.MLDSA65(),
			config.KeyTypeMLDSA87: mldsa.MLDSA87(),
		}[keyType]
		public, err := mldsa.NewPublicKey(params, publicKey)
		if err != nil {
			return err
		}
		return mldsa.Verify(public, payload, signature, nil)
	default:
		return fmt.Errorf("unsupported key type %q", keyType)
	}
}

func TestRequestSignerMetadataUsesMLDSAKey(t *testing.T) {
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i)
	}
	key := testSigningKeyFor(t, config.KeyTypeMLDSA65, seed)
	signer, err := newRequestSigner(key)
	if err != nil {
		t.Fatalf("failed creating signer: %v", err)
	}
	signer.now = func() time.Time { return time.Unix(1700000000, 0) }
	signer.random = bytes.NewReader(bytes.Repeat([]byte{0x5a}, nonceSize))

	request := &csi.DeleteVolumeRequest{VolumeId: "tank/sparse/x"}
	ctx, err := signer.sign(
		context.Background(), "/csi.v1.Controller/DeleteVolume", request,
	)
	if err != nil {
		t.Fatalf("signing failed: %v", err)
	}
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		t.Fatal("missing outgoing metadata")
	}
	verifyMetadata(
		t, "/csi.v1.Controller/DeleteVolume", request, md, key,
	)
}

func TestNewRejectsMissingSigningKey(t *testing.T) {
	_, err := New("127.0.0.1:50051", "remote", nil, false)
	if err == nil || !strings.Contains(err.Error(), "privatekey") {
		t.Fatalf("unexpected error: %v", err)
	}
}
