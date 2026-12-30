package controller

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dravanet/truenas-csi/pkg/config"
	"github.com/dravanet/truenas-csi/pkg/controller/httpapi"
	"github.com/dravanet/truenas-csi/pkg/controller/tcsi"
	"github.com/dravanet/truenas-csi/pkg/csi"
)

var testCapabilities = []*csi.VolumeCapability{{}}

const testPrivateKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

func validatedNAS(t *testing.T, nas *config.FreeNAS) *config.FreeNAS {
	t.Helper()
	if err := nas.Validate(); err != nil {
		t.Fatalf("failed validating NAS configuration: %v", err)
	}
	return nas
}

type fakeBackend struct {
	csi.UnimplementedControllerServer
	name string

	calls []string

	lastCreate   *csi.CreateVolumeRequest
	lastDelete   *csi.DeleteVolumeRequest
	lastValidate *csi.ValidateVolumeCapabilitiesRequest
	lastExpand   *csi.ControllerExpandVolumeRequest

	lastCreateSnapshot *csi.CreateSnapshotRequest
	lastDeleteSnapshot *csi.DeleteSnapshotRequest
}

func (b *fakeBackend) record(call string) {
	b.calls = append(b.calls, call)
}

func (b *fakeBackend) CreateVolume(_ context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	b.record("create")
	b.lastCreate = req
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{VolumeId: "tank/csi/x"},
	}, nil
}

func (b *fakeBackend) DeleteVolume(_ context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	b.record("delete")
	b.lastDelete = req
	return &csi.DeleteVolumeResponse{}, nil
}

func (b *fakeBackend) ValidateVolumeCapabilities(_ context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	b.record("validate")
	b.lastValidate = req
	return &csi.ValidateVolumeCapabilitiesResponse{}, nil
}

func (b *fakeBackend) ControllerExpandVolume(_ context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	b.record("expand")
	b.lastExpand = req
	return &csi.ControllerExpandVolumeResponse{}, nil
}

func (b *fakeBackend) ControllerGetCapabilities(_ context.Context, _ *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	b.record("capabilities")
	return &csi.ControllerGetCapabilitiesResponse{}, nil
}

func (b *fakeBackend) CreateSnapshot(_ context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	b.record("create-snapshot")
	b.lastCreateSnapshot = req
	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     "tank/csi/x@snap",
			SourceVolumeId: "tank/csi/x",
		},
	}, nil
}

func (b *fakeBackend) DeleteSnapshot(_ context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	b.record("delete-snapshot")
	b.lastDeleteSnapshot = req
	return &csi.DeleteSnapshotResponse{}, nil
}

type testRouter struct {
	*router
	backends map[string]*fakeBackend
}

func newTestRouter(t *testing.T) *testRouter {
	t.Helper()

	backends := make(map[string]*fakeBackend)
	cfg := config.CSIConfiguration{
		"default": &config.FreeNAS{},
		"local":   &config.FreeNAS{},
		"remote":  &config.FreeNAS{TCSIAddress: "tcp://remote.example:50051"},
		"other":   &config.FreeNAS{TCSIAddress: "other.example:50051"},
	}

	r, err := newRouterWithFactory(cfg, func(name string, _ *config.FreeNAS) (csi.ControllerServer, error) {
		backend := &fakeBackend{name: name}
		backends[name] = backend
		return backend, nil
	})
	if err != nil {
		t.Fatalf("failed creating router: %v", err)
	}

	return &testRouter{
		router:   r,
		backends: backends,
	}
}

func (r *testRouter) calls() []string {
	var calls []string
	for _, backend := range r.backends {
		calls = append(calls, backend.calls...)
	}
	return calls
}

func TestRouterPopulatesNASMap(t *testing.T) {
	r := newTestRouter(t)

	if len(r.nases) != 4 {
		t.Fatalf("unexpected NAS map: %v", r.nases)
	}
	for name, backend := range r.backends {
		if r.nases[name] != backend {
			t.Fatalf("NAS %q does not use the expected backend", name)
		}
	}
	if r.nases["default"] == r.nases["local"] {
		t.Fatal("local NAS entries share a backend")
	}
}

func TestCreateVolumeRoutesToTCSI(t *testing.T) {
	r := newTestRouter(t)
	req := &csi.CreateVolumeRequest{
		Name: "pvc-1",
		Parameters: map[string]string{
			config.NasSelector: "remote",
		},
		VolumeCapabilities: testCapabilities,
	}

	resp, err := r.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateVolume failed: %v", err)
	}

	if len(r.calls()) != 1 {
		t.Fatalf("unexpected backend calls: %v", r.calls())
	}

	remote := r.backends["remote"]
	if len(remote.calls) != 1 || remote.calls[0] != "create" {
		t.Fatalf("unexpected backend calls: %v", remote.calls)
	}
	if remote.lastCreate != req {
		t.Fatal("CreateVolume request was not forwarded unchanged")
	}
	if resp.Volume.VolumeId != "tank/csi/x" {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestCreateVolumeFromSnapshotRoutesToTCSI(t *testing.T) {
	r := newTestRouter(t)
	req := &csi.CreateVolumeRequest{
		Name: "restored",
		Parameters: map[string]string{
			config.NasSelector: "remote",
		},
		VolumeCapabilities: testCapabilities,
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: "remote:tank/csi/source@snap",
				},
			},
		},
	}

	resp, err := r.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateVolume failed: %v", err)
	}

	remote := r.backends["remote"]
	if got := remote.lastCreate.GetVolumeContentSource().GetSnapshot().GetSnapshotId(); got != "remote:tank/csi/source@snap" {
		t.Fatalf("unexpected forwarded snapshot id: %q", got)
	}
	if got := resp.GetVolume().GetVolumeId(); got != "tank/csi/x" {
		t.Fatalf("unexpected response volume id: %q", got)
	}
}

func TestCreateVolumeDefaultsToLocal(t *testing.T) {
	for name, parameters := range map[string]map[string]string{
		"default": nil,
		"local":   {config.NasSelector: "local"},
	} {
		r := newTestRouter(t)

		if _, err := r.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:               "pvc-1",
			Parameters:         parameters,
			VolumeCapabilities: testCapabilities,
		}); err != nil {
			t.Fatalf("CreateVolume failed: %v", err)
		}

		if len(r.backends[name].calls) != 1 {
			t.Fatalf("backend %q was not called: %v", name, r.calls())
		}
	}
}

func TestCreateVolumeErrors(t *testing.T) {
	r := newTestRouter(t)

	_, err := r.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-1",
		Parameters:         map[string]string{config.NasSelector: "missing"},
		VolumeCapabilities: testCapabilities,
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("unexpected error for unknown NAS: %v", err)
	}

	_, err = r.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Parameters:         map[string]string{config.NasSelector: "local"},
		VolumeCapabilities: testCapabilities,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for missing name: %v", err)
	}

	_, err = r.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:       "pvc-1",
		Parameters: map[string]string{config.NasSelector: "local"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for missing capabilities: %v", err)
	}

	if len(r.calls()) != 0 {
		t.Fatalf("backends were called for invalid requests: %v", r.calls())
	}
}

func TestVolumeRPCsRouteByVolumeIDPrefix(t *testing.T) {
	r := newTestRouter(t)
	ctx := context.Background()

	if _, err := r.DeleteVolume(ctx, &csi.DeleteVolumeRequest{
		VolumeId: "remote:tank/csi/x",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "remote:tank/csi/x",
		VolumeCapabilities: testCapabilities,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: "remote:tank/csi/x",
	}); err != nil {
		t.Fatal(err)
	}

	remote := r.backends["remote"]
	want := []string{"delete", "validate", "expand"}
	if len(remote.calls) != len(want) {
		t.Fatalf("unexpected backend calls: %v", remote.calls)
	}
	for i := range want {
		if remote.calls[i] != want[i] {
			t.Fatalf("unexpected backend calls: %v", remote.calls)
		}
	}
	if len(r.calls()) != len(want) {
		t.Fatalf("unexpected backend calls: %v", r.calls())
	}
	if got := remote.lastDelete.GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("unexpected DeleteVolume id: %q", got)
	}
	if got := remote.lastValidate.GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("unexpected ValidateVolumeCapabilities id: %q", got)
	}
	if got := remote.lastExpand.GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("unexpected ControllerExpandVolume id: %q", got)
	}
}

func TestVolumeRPCsUseLocalBackend(t *testing.T) {
	r := newTestRouter(t)

	if _, err := r.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "local:tank/csi/x",
	}); err != nil {
		t.Fatal(err)
	}
	if len(r.backends["local"].calls) != 1 {
		t.Fatalf("unexpected local calls: %v", r.calls())
	}
}

func TestDeleteVolumeIdempotency(t *testing.T) {
	r := newTestRouter(t)
	ctx := context.Background()

	_, err := r.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: ""})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for empty volume id: %v", err)
	}

	for _, volumeID := range []string{"no-colon", "missing:tank/csi/x"} {
		if _, err := r.DeleteVolume(ctx, &csi.DeleteVolumeRequest{
			VolumeId: volumeID,
		}); err != nil {
			t.Fatalf("DeleteVolume(%q) failed: %v", volumeID, err)
		}
	}

	if len(r.calls()) != 0 {
		t.Fatalf("backends were called for invalid volume ids: %v", r.calls())
	}
}

func TestValidateVolumeCapabilityErrors(t *testing.T) {
	r := newTestRouter(t)
	ctx := context.Background()

	_, err := r.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "local:tank/csi/x",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for missing capabilities: %v", err)
	}

	_, err = r.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeCapabilities: []*csi.VolumeCapability{{}},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for empty volume id: %v", err)
	}

	_, err = r.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "no-colon",
		VolumeCapabilities: []*csi.VolumeCapability{{}},
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unexpected error for malformed volume id: %v", err)
	}

	_, err = r.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "missing:tank/csi/x",
		VolumeCapabilities: []*csi.VolumeCapability{{}},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("unexpected error for unknown NAS: %v", err)
	}

	if len(r.calls()) != 0 {
		t.Fatalf("backends were called for invalid requests: %v", r.calls())
	}
}

func TestControllerGetCapabilities(t *testing.T) {
	r := newTestRouter(t)

	resp, err := r.ControllerGetCapabilities(
		context.Background(), &csi.ControllerGetCapabilitiesRequest{},
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(resp.Capabilities) != 4 {
		t.Fatalf("unexpected capabilities: %v", resp.Capabilities)
	}

	types := make([]csi.ControllerServiceCapability_RPC_Type, 0, len(resp.Capabilities))
	for _, capability := range resp.Capabilities {
		types = append(types, capability.GetRpc().GetType())
	}
	want := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	}
	for i := range want {
		if types[i] != want[i] {
			t.Fatalf("unexpected capability types: %v", types)
		}
	}
	if len(r.calls()) != 0 {
		t.Fatalf("backends were called: %v", r.calls())
	}
}

func TestCreateSnapshotRoutesToTCSI(t *testing.T) {
	r := newTestRouter(t)
	req := &csi.CreateSnapshotRequest{
		SourceVolumeId: "remote:tank/csi/x",
		Name:           "snap-1",
	}

	resp, err := r.CreateSnapshot(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}

	remote := r.backends["remote"]
	if got := remote.lastCreateSnapshot.GetSourceVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("unexpected forwarded source volume id: %q", got)
	}
	if got := remote.lastCreateSnapshot.GetName(); got != "snap-1" {
		t.Fatalf("unexpected forwarded snapshot name: %q", got)
	}
	if resp.GetSnapshot().GetSnapshotId() != "tank/csi/x@snap" {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if resp.GetSnapshot().GetSourceVolumeId() != "tank/csi/x" {
		t.Fatalf("unexpected source volume id: %+v", resp)
	}
	if len(r.calls()) != 1 {
		t.Fatalf("unexpected backend calls: %v", r.calls())
	}
}

func TestCreateSnapshotErrors(t *testing.T) {
	r := newTestRouter(t)

	_, err := r.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name: "snap-1",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for missing source: %v", err)
	}

	_, err = r.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		SourceVolumeId: "no-colon",
		Name:           "snap-1",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error for malformed source: %v", err)
	}

	_, err = r.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		SourceVolumeId: "missing:tank/csi/x",
		Name:           "snap-1",
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("unexpected error for unknown NAS: %v", err)
	}

	if len(r.calls()) != 0 {
		t.Fatalf("backends were called for invalid requests: %v", r.calls())
	}
}

func TestDeleteSnapshotRoutesAndIdempotency(t *testing.T) {
	r := newTestRouter(t)
	ctx := context.Background()

	if _, err := r.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
		SnapshotId: "remote:tank/csi/x@snap",
	}); err != nil {
		t.Fatal(err)
	}

	for _, snapshotID := range []string{
		"",
		"no-colon",
		"remote:tank/csi/x",
		"missing:tank/csi/x@snap",
	} {
		if _, err := r.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: snapshotID,
		}); err != nil {
			t.Fatalf("DeleteSnapshot(%q) failed: %v", snapshotID, err)
		}
	}

	remote := r.backends["remote"]
	if len(remote.calls) != 1 || remote.calls[0] != "delete-snapshot" {
		t.Fatalf("unexpected backend calls: %v", remote.calls)
	}
	if got := remote.lastDeleteSnapshot.GetSnapshotId(); got != "remote:tank/csi/x@snap" {
		t.Fatalf("unexpected forwarded snapshot id: %q", got)
	}
}

func TestTCSIAddressBackendsAreCreatedPerNAS(t *testing.T) {
	r := newTestRouter(t)

	if r.nases["remote"] == r.nases["other"] {
		t.Fatal("TCSI backends were shared between NAS entries")
	}
	for name, backend := range r.backends {
		if r.nases[name] != backend {
			t.Fatalf("NAS %q does not use its own backend", name)
		}
	}
}

func TestTCSIAddressClientCreationError(t *testing.T) {
	cfg := config.CSIConfiguration{
		"remote": &config.FreeNAS{TCSIAddress: "remote.example:50051"},
	}

	_, err := newRouterWithFactory(cfg, func(string, *config.FreeNAS) (csi.ControllerServer, error) {
		return nil, errors.New("boom")
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(err.Error(), `NAS "remote"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewNASBackendSelectsImplementation(t *testing.T) {
	backend, err := newNASBackend("local", &config.FreeNAS{
		APIUrl: "http://nas.example/api/v2.0",
		APIKey: "1-secret",
	})
	if err != nil {
		t.Fatalf("failed creating local backend: %v", err)
	}
	if _, ok := backend.(*httpapi.Backend); !ok {
		t.Fatalf("unexpected local backend: %T", backend)
	}

	backend, err = newNASBackend("remote", validatedNAS(t, &config.FreeNAS{
		TCSIAddress:   "tcp://remote.example:50051",
		PrivateKeyAlg: config.KeyTypeMLDSA65,
		PrivateKey:    testPrivateKey,
	}))
	if err != nil {
		t.Fatalf("failed creating TCSI backend: %v", err)
	}
	if _, ok := backend.(*tcsi.Backend); !ok {
		t.Fatalf("unexpected TCSI backend: %T", backend)
	}
}

func TestNewNASBackendTCSIAddressUsesNASPrefix(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed listening: %v", err)
	}

	server := grpc.NewServer()
	remote := &fakeBackend{name: "remote"}
	csi.RegisterControllerServer(server, remote)
	go func() {
		_ = server.Serve(lis)
	}()
	t.Cleanup(server.Stop)

	backend, err := newNASBackend("remote", validatedNAS(t, &config.FreeNAS{
		TCSIAddress:   lis.Addr().String(),
		PrivateKeyAlg: config.KeyTypeMLDSA65,
		PrivateKey:    testPrivateKey,
	}))
	if err != nil {
		t.Fatalf("failed creating TCSI backend: %v", err)
	}

	resp, err := backend.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-1",
	})
	if err != nil {
		t.Fatalf("CreateVolume failed: %v", err)
	}
	if got := resp.GetVolume().GetVolumeId(); got != "remote:tank/csi/x" {
		t.Fatalf("unexpected response volume id: %q", got)
	}
	if got := remote.lastCreate.GetName(); got != "pvc-1" {
		t.Fatalf("unexpected forwarded request: %+v", remote.lastCreate)
	}

	if _, err := backend.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{
		SnapshotId: "remote:tank/csi/x@snap",
	}); err != nil {
		t.Fatalf("DeleteSnapshot failed: %v", err)
	}
	if got := remote.lastDeleteSnapshot.GetSnapshotId(); got != "tank/csi/x@snap" {
		t.Fatalf("unexpected forwarded snapshot id: %q", got)
	}
}

func TestNewNASBackendPrefersTCSIAddress(t *testing.T) {
	var output bytes.Buffer
	oldOutput := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(oldOutput)

	backend, err := newNASBackend("remote", validatedNAS(t, &config.FreeNAS{
		APIUrl:        "http://nas.example/api/v2.0",
		TCSIAddress:   "remote.example:50051",
		PrivateKeyAlg: config.KeyTypeMLDSA65,
		PrivateKey:    testPrivateKey,
	}))
	if err != nil {
		t.Fatalf("failed creating backend: %v", err)
	}
	if _, ok := backend.(*tcsi.Backend); !ok {
		t.Fatalf("unexpected backend: %T", backend)
	}
	if !strings.Contains(output.String(), "both tcsiaddress and apiurl") {
		t.Fatalf("expected a precedence warning, got %q", output.String())
	}
}

func TestNewNASBackendRequiresAddress(t *testing.T) {
	_, err := newNASBackend("empty", &config.FreeNAS{
		APIKey: "1-secret",
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(err.Error(), "one of apiurl or tcsiaddress") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewNASBackendRequiresCredentials(t *testing.T) {
	tests := map[string]struct {
		nas      *config.FreeNAS
		fragment string
	}{
		"legacy apikey": {
			nas:      &config.FreeNAS{APIUrl: "http://nas.example/api/v2.0"},
			fragment: "apikey",
		},
		"tcsiaddress privatekey": {
			nas:      &config.FreeNAS{TCSIAddress: "remote.example:50051"},
			fragment: "privatekey",
		},
	}
	for name, test := range tests {
		_, err := newNASBackend(name, test.nas)
		if err == nil {
			t.Fatalf("%s: expected an error", name)
		}
		if !strings.Contains(err.Error(), test.fragment) {
			t.Fatalf("%s: unexpected error: %v", name, err)
		}
	}
}

type concurrentBackend struct {
	csi.UnimplementedControllerServer

	calls atomic.Int64
}

func (b *concurrentBackend) CreateVolume(_ context.Context, _ *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	b.calls.Add(1)
	return &csi.CreateVolumeResponse{}, nil
}

func (b *concurrentBackend) DeleteVolume(_ context.Context, _ *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	return &csi.DeleteVolumeResponse{}, nil
}

func (b *concurrentBackend) ValidateVolumeCapabilities(_ context.Context, _ *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	return &csi.ValidateVolumeCapabilitiesResponse{}, nil
}

func (b *concurrentBackend) ControllerExpandVolume(_ context.Context, _ *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	return &csi.ControllerExpandVolumeResponse{}, nil
}

func (b *concurrentBackend) ControllerGetCapabilities(_ context.Context, _ *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return &csi.ControllerGetCapabilitiesResponse{}, nil
}

func TestConcurrentRequestsAreLockFree(t *testing.T) {
	backend := &concurrentBackend{}
	cfg := config.CSIConfiguration{
		"remote": &config.FreeNAS{TCSIAddress: "remote.example:50051"},
	}

	r, err := newRouterWithFactory(cfg, func(string, *config.FreeNAS) (csi.ControllerServer, error) {
		return backend, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			if _, err := r.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
				Name:               "pvc-1",
				Parameters:         map[string]string{config.NasSelector: "remote"},
				VolumeCapabilities: testCapabilities,
			}); err != nil {
				t.Errorf("CreateVolume failed: %v", err)
			}
		}()
	}
	wg.Wait()

	if backend.calls.Load() != workers {
		t.Fatalf("unexpected call count: %d", backend.calls.Load())
	}
}
