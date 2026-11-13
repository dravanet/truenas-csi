package csiurl

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	"github.com/dravanet/truenas-csi/pkg/csi"
)

type testServer struct {
	csi.UnimplementedControllerServer

	createRequests         int
	deleteRequests         int
	validateRequests       int
	expandRequests         int
	createSnapshotRequests int
	deleteSnapshotRequests int

	lastCreate         *csi.CreateVolumeRequest
	lastDelete         *csi.DeleteVolumeRequest
	lastValidate       *csi.ValidateVolumeCapabilitiesRequest
	lastExpand         *csi.ControllerExpandVolumeRequest
	lastCreateSnapshot *csi.CreateSnapshotRequest
	lastDeleteSnapshot *csi.DeleteSnapshotRequest

	authorizations []string
}

func (s *testServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	s.createRequests++
	s.lastCreate = req

	if md, ok := metadata.FromIncomingContext(ctx); ok {
		s.authorizations = append(s.authorizations, md.Get("authorization")...)
	}

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{VolumeId: "tank/csi/restored"},
	}, nil
}

func (s *testServer) DeleteVolume(_ context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	s.deleteRequests++
	s.lastDelete = req
	return &csi.DeleteVolumeResponse{}, nil
}

func (s *testServer) ValidateVolumeCapabilities(_ context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	s.validateRequests++
	s.lastValidate = req
	return &csi.ValidateVolumeCapabilitiesResponse{}, nil
}

func (s *testServer) ControllerExpandVolume(_ context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	s.expandRequests++
	s.lastExpand = req
	return &csi.ControllerExpandVolumeResponse{}, nil
}

func (s *testServer) CreateSnapshot(_ context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	s.createSnapshotRequests++
	s.lastCreateSnapshot = req
	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     req.GetSourceVolumeId() + "@snap",
			SourceVolumeId: req.GetSourceVolumeId(),
		},
	}, nil
}

func (s *testServer) DeleteSnapshot(_ context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	s.deleteSnapshotRequests++
	s.lastDeleteSnapshot = req
	return &csi.DeleteSnapshotResponse{}, nil
}

func startTestServer(t *testing.T) (*testServer, string) {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed listening: %v", err)
	}

	server := grpc.NewServer()
	backendServer := &testServer{}
	csi.RegisterControllerServer(server, backendServer)
	go func() {
		_ = server.Serve(lis)
	}()
	t.Cleanup(server.Stop)

	return backendServer, lis.Addr().String()
}

func TestAPIKeyUnaryInterceptor(t *testing.T) {
	interceptor := apiKeyUnaryInterceptor("1-secret")
	called := false

	err := interceptor(
		context.Background(),
		"/csi.v1.Controller/CreateVolume",
		nil,
		nil,
		nil,
		func(
			ctx context.Context,
			method string,
			req, reply interface{},
			cc *grpc.ClientConn,
			opts ...grpc.CallOption,
		) error {
			called = true

			md, ok := metadata.FromOutgoingContext(ctx)
			if !ok {
				t.Fatal("missing outgoing metadata")
			}
			if got := md.Get("authorization"); len(got) != 1 ||
				got[0] != "Bearer 1-secret" {
				t.Fatalf("unexpected authorization metadata: %v", got)
			}

			return nil
		},
	)
	if err != nil {
		t.Fatalf("interceptor failed: %v", err)
	}
	if !called {
		t.Fatal("invoker was not called")
	}
}

func TestBackendTranslatesCreateVolume(t *testing.T) {
	backendServer, address := startTestServer(t)

	backend, err := New(address, "remote", "1-secret", false)
	if err != nil {
		t.Fatalf("failed creating backend: %v", err)
	}

	req := &csi.CreateVolumeRequest{
		Name: "pvc-1",
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: "remote:tank/csi/source@snap",
				},
			},
		},
	}

	resp, err := backend.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateVolume through csiurl failed: %v", err)
	}

	if got := backendServer.lastCreate.GetVolumeContentSource().GetSnapshot().GetSnapshotId(); got != "tank/csi/source@snap" {
		t.Fatalf("unexpected forwarded snapshot id: %q", got)
	}
	if got := req.GetVolumeContentSource().GetSnapshot().GetSnapshotId(); got != "remote:tank/csi/source@snap" {
		t.Fatalf("caller request was mutated: %q", got)
	}
	if got := resp.GetVolume().GetVolumeId(); got != "remote:tank/csi/restored" {
		t.Fatalf("unexpected response volume id: %q", got)
	}
	if backendServer.createRequests != 1 {
		t.Fatalf("unexpected request count: %d", backendServer.createRequests)
	}
	if len(backendServer.authorizations) != 1 ||
		backendServer.authorizations[0] != "Bearer 1-secret" {
		t.Fatalf("unexpected authorization metadata: %v", backendServer.authorizations)
	}
}

func TestBackendTranslatesVolumeIDs(t *testing.T) {
	backendServer, address := startTestServer(t)

	backend, err := New(address, "remote", "1-secret", false)
	if err != nil {
		t.Fatalf("failed creating backend: %v", err)
	}

	ctx := context.Background()

	deleteReq := &csi.DeleteVolumeRequest{VolumeId: "remote:tank/csi/x"}
	if _, err := backend.DeleteVolume(ctx, deleteReq); err != nil {
		t.Fatalf("DeleteVolume through csiurl failed: %v", err)
	}
	if got := backendServer.lastDelete.GetVolumeId(); got != "tank/csi/x" {
		t.Fatalf("unexpected forwarded volume id: %q", got)
	}
	if got := deleteReq.GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("caller request was mutated: %q", got)
	}

	validateReq := &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "remote:tank/csi/x",
	}
	if _, err := backend.ValidateVolumeCapabilities(ctx, validateReq); err != nil {
		t.Fatalf("ValidateVolumeCapabilities through csiurl failed: %v", err)
	}
	if got := backendServer.lastValidate.GetVolumeId(); got != "tank/csi/x" {
		t.Fatalf("unexpected forwarded volume id: %q", got)
	}
	if got := validateReq.GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("caller request was mutated: %q", got)
	}

	expandReq := &csi.ControllerExpandVolumeRequest{
		VolumeId: "remote:tank/csi/x",
	}
	if _, err := backend.ControllerExpandVolume(ctx, expandReq); err != nil {
		t.Fatalf("ControllerExpandVolume through csiurl failed: %v", err)
	}
	if got := backendServer.lastExpand.GetVolumeId(); got != "tank/csi/x" {
		t.Fatalf("unexpected forwarded volume id: %q", got)
	}
	if got := expandReq.GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("caller request was mutated: %q", got)
	}

	if backendServer.deleteRequests != 1 {
		t.Fatalf("unexpected delete count: %d", backendServer.deleteRequests)
	}
	if backendServer.validateRequests != 1 {
		t.Fatalf("unexpected validate count: %d", backendServer.validateRequests)
	}
	if backendServer.expandRequests != 1 {
		t.Fatalf("unexpected expand count: %d", backendServer.expandRequests)
	}
}

func TestBackendTranslatesSnapshotIDs(t *testing.T) {
	backendServer, address := startTestServer(t)

	backend, err := New(address, "remote", "1-secret", false)
	if err != nil {
		t.Fatalf("failed creating backend: %v", err)
	}

	createReq := &csi.CreateSnapshotRequest{
		SourceVolumeId: "remote:tank/csi/source",
		Name:           "snap-1",
	}
	created, err := backend.CreateSnapshot(context.Background(), createReq)
	if err != nil {
		t.Fatalf("CreateSnapshot through csiurl failed: %v", err)
	}
	if got := backendServer.lastCreateSnapshot.GetSourceVolumeId(); got != "tank/csi/source" {
		t.Fatalf("unexpected forwarded source volume id: %q", got)
	}
	if got := createReq.GetSourceVolumeId(); got != "remote:tank/csi/source" {
		t.Fatalf("caller request was mutated: %q", got)
	}
	if got := created.GetSnapshot().GetSnapshotId(); got != "remote:tank/csi/source@snap" {
		t.Fatalf("unexpected response snapshot id: %q", got)
	}
	if got := created.GetSnapshot().GetSourceVolumeId(); got != "remote:tank/csi/source" {
		t.Fatalf("unexpected response source volume id: %q", got)
	}

	deleteReq := &csi.DeleteSnapshotRequest{
		SnapshotId: "remote:tank/csi/source@snap",
	}
	if _, err := backend.DeleteSnapshot(context.Background(), deleteReq); err != nil {
		t.Fatalf("DeleteSnapshot through csiurl failed: %v", err)
	}
	if got := backendServer.lastDeleteSnapshot.GetSnapshotId(); got != "tank/csi/source@snap" {
		t.Fatalf("unexpected forwarded snapshot id: %q", got)
	}
	if got := deleteReq.GetSnapshotId(); got != "remote:tank/csi/source@snap" {
		t.Fatalf("caller request was mutated: %q", got)
	}

	if backendServer.createSnapshotRequests != 1 {
		t.Fatalf(
			"unexpected create snapshot count: %d",
			backendServer.createSnapshotRequests,
		)
	}
	if backendServer.deleteSnapshotRequests != 1 {
		t.Fatalf(
			"unexpected delete snapshot count: %d",
			backendServer.deleteSnapshotRequests,
		)
	}
}

func TestNewRejectsInvalidPrefix(t *testing.T) {
	for _, prefix := range []string{"", "remote:nas"} {
		if _, err := New("127.0.0.1:50051", prefix, "1-secret", false); err == nil {
			t.Fatalf("expected an error for prefix %q", prefix)
		}
	}
}

func TestAddPrefixLeavesEmptyIDEmpty(t *testing.T) {
	backend := &Backend{prefix: "remote"}
	id := ""
	backend.add(&id)
	if id != "" {
		t.Fatalf("empty id was changed: %q", id)
	}
}

func TestParseAddress(t *testing.T) {
	tests := []struct {
		input  string
		want   dialTarget
		failed bool
	}{
		{input: "192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051"}},
		{input: "tcp://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051"}},
		{input: "grpc://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051"}},
		{input: "http://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051"}},
		{input: "grpcs://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051", useTLS: true}},
		{input: "https://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051", useTLS: true}},
		{input: "tls://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051", useTLS: true}},
		{input: "GRPCS://192.0.2.1:50051", want: dialTarget{address: "192.0.2.1:50051", useTLS: true}},
		{input: "  tcp://192.0.2.1:50051  ", want: dialTarget{address: "192.0.2.1:50051"}},
		{input: "dns:///nas.example:50051", want: dialTarget{address: "dns:///nas.example:50051"}},
		{input: "unix:///run/truenas-csi.sock", want: dialTarget{address: "unix:///run/truenas-csi.sock"}},
		{input: "grpcs://dns:///nas.example:50051", want: dialTarget{address: "dns:///nas.example:50051", useTLS: true}},
		{input: "", failed: true},
		{input: "grpcs://", failed: true},
		{input: "tcp://", failed: true},
	}

	for _, test := range tests {
		got, err := parseAddress(test.input)
		if test.failed {
			if err == nil {
				t.Errorf("parseAddress(%q) unexpectedly succeeded", test.input)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseAddress(%q) failed: %v", test.input, err)
			continue
		}
		if got != test.want {
			t.Errorf("parseAddress(%q) = %+v, want %+v", test.input, got, test.want)
		}
	}
}

func TestBackendForwardsOverTLS(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed listening: %v", err)
	}

	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{newTestCertificate(t)},
	})))
	backendServer := &testServer{}
	csi.RegisterControllerServer(server, backendServer)
	go func() {
		_ = server.Serve(lis)
	}()
	defer server.Stop()

	backend, err := New("grpcs://"+lis.Addr().String(), "remote", "1-secret", true)
	if err != nil {
		t.Fatalf("failed creating TLS backend: %v", err)
	}

	resp, err := backend.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-1",
	})
	if err != nil {
		t.Fatalf("CreateVolume through TLS failed: %v", err)
	}
	if resp.GetVolume().GetVolumeId() != "remote:tank/csi/restored" {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if backendServer.createRequests != 1 {
		t.Fatalf("unexpected request count: %d", backendServer.createRequests)
	}
}

func newTestCertificate(t *testing.T) tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed generating key: %v", err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(
		rand.Reader, &template, &template, &key.PublicKey, key,
	)
	if err != nil {
		t.Fatalf("failed creating certificate: %v", err)
	}

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}
}
