package tcsi

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/dravanet/truenas-csi/pkg/config"
	"github.com/dravanet/truenas-csi/pkg/csi"
)

var testSeed0 = bytes.Repeat([]byte{0}, ed25519.SeedSize)

func testSigningKey() ed25519.PrivateKey {
	return ed25519.NewKeyFromSeed(testSeed0)
}

func publicKeyForSeed(seed []byte) ed25519.PublicKey {
	return ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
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

	nonce := make([]byte, nonceSize)
	for i := range nonce {
		nonce[i] = byte(i)
	}
	method := "/csi.v1.Controller/CreateVolume"
	payload := canonicalPayload(method, "1700000000", nonce, digest)
	const wantPayload = "747275656e61732d6373692d617574682d7631000000001f2f6373692e76312e436f6e74726f6c6c65722f437265617465566f6c756d650000000a3137303030303030303000000010000102030405060708090a0b0c0d0e0f0000002095aba21fbc483d73f8b30b750287cd8391dc6d6be9875a95fd25a0762b9b2471"
	if got := hex.EncodeToString(payload); got != wantPayload {
		t.Fatalf("unexpected canonical payload:\n got %s\nwant %s", got, wantPayload)
	}

	signature := ed25519.Sign(testSigningKey(), payload)
	const wantSignature = "N3rdlJxJHAbR/9Jn7TPybGyUr6nm+ZaOdTx6TJHqw8PxertlKyWbZ/lYfE/hWA5UGSmu18C/uBZwmoiUeCLCCg=="
	if got := base64.StdEncoding.EncodeToString(signature); got != wantSignature {
		t.Fatalf("unexpected signature: got %s, want %s", got, wantSignature)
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
				t, test.method, test.request, md,
				publicKeyForSeed(testSeed0),
			)
		})
	}
}

func verifyMetadata(
	t *testing.T,
	method string,
	request proto.Message,
	md metadata.MD,
	publicKey ed25519.PublicKey,
) {
	t.Helper()

	getSingle := func(key string) string {
		values := md.Get(key)
		if len(values) != 1 {
			t.Fatalf("metadata %s = %v, want one value", key, values)
		}
		return values[0]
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
	if err != nil || len(signature) != ed25519.SignatureSize {
		t.Fatalf("invalid signature metadata")
	}
	digest, err := requestDigest(request)
	if err != nil {
		t.Fatalf("failed digesting request: %v", err)
	}
	payload := canonicalPayload(method, timestamp, nonce, digest)
	if !ed25519.Verify(publicKey, payload, signature) {
		t.Fatalf(
			"signature did not verify for method %q",
			method,
		)
	}
}

func TestNewRejectsMissingSigningKey(t *testing.T) {
	_, err := New("127.0.0.1:50051", "remote", nil, false)
	if err == nil || !strings.Contains(err.Error(), "privatekey") {
		t.Fatalf("unexpected error: %v", err)
	}
}
