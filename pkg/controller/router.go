package controller

import (
	"context"
	"fmt"
	"log"
	"strings"

	"google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"

	"github.com/dravanet/truenas-csi/pkg/config"
	"github.com/dravanet/truenas-csi/pkg/controller/httpapi"
	"github.com/dravanet/truenas-csi/pkg/controller/tcsi"
	"github.com/dravanet/truenas-csi/pkg/csi"
)

const defaultNASName = "default"

type nasBackendFactory func(string, *config.FreeNAS) (csi.ControllerServer, error)

// router implements csi.ControllerServer. Each configured NAS is backed by
// either a TrueNAS API controller or a remote TCSI endpoint.
//
// nases is populated during construction and is read-only afterwards, so
// requests may be served concurrently without locking.
type router struct {
	csi.UnimplementedControllerServer

	nases map[string]csi.ControllerServer
}

// New returns a new csi.ControllerServer.
//
// NAS entries with tcsiaddress set are served by the TCSI backend; all
// other NAS entries use the legacy TrueNAS API implementation.
func New(cfg config.CSIConfiguration) (csi.ControllerServer, error) {
	return newRouter(cfg)
}

func newRouter(cfg config.CSIConfiguration) (*router, error) {
	return newRouterWithFactory(cfg, newNASBackend)
}

func newNASBackend(name string, nas *config.FreeNAS) (csi.ControllerServer, error) {
	if nas == nil {
		return nil, fmt.Errorf("NAS %q: configuration is empty", name)
	}

	csiAddress := strings.TrimSpace(nas.TCSIAddress)
	apiURL := strings.TrimSpace(nas.APIUrl)

	switch {
	case csiAddress != "":
		if apiURL != "" {
			log.Printf(
				"NAS %q: both tcsiaddress and apiurl are set; "+
					"using tcsiaddress",
				name,
			)
		}
		privateKey := nas.SigningKey()
		if len(privateKey) == 0 {
			return nil, fmt.Errorf(
				"NAS %q: privatekey is required for tcsiaddress", name,
			)
		}

		backend, err := tcsi.New(
			csiAddress, name, privateKey,
			nas.InsecureSkipVerify,
		)
		if err != nil {
			return nil, fmt.Errorf("NAS %q: %w", name, err)
		}

		return backend, nil
	case apiURL != "":
		if nas.APIKey == "" {
			return nil, fmt.Errorf("NAS %q: apikey is required", name)
		}
		return httpapi.New(name, nas)
	default:
		return nil, fmt.Errorf(
			"NAS %q: one of apiurl or tcsiaddress is required", name,
		)
	}
}

func newRouterWithFactory(cfg config.CSIConfiguration, factory nasBackendFactory) (*router, error) {
	nases := make(map[string]csi.ControllerServer, len(cfg))

	for name, nas := range cfg {
		backend, err := factory(name, nas)
		if err != nil {
			return nil, fmt.Errorf("creating controller for NAS %q: %w", name, err)
		}
		nases[name] = backend
	}

	return &router{nases: nases}, nil
}

func (r *router) backendForCreate(req *csi.CreateVolumeRequest) (csi.ControllerServer, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "No name specified")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "No VolumeCapabilities specified")
	}

	nasName := req.GetParameters()[config.NasSelector]
	if nasName == "" {
		nasName = defaultNASName
	}

	backend, ok := r.nases[nasName]
	if !ok {
		return nil, status.Errorf(codes.Unavailable, "No nas found with name %q", nasName)
	}

	return backend, nil
}

func (r *router) backendForVolume(volumeID string) (csi.ControllerServer, error) {
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "No VolumeId specified")
	}

	prefix, ok := volumeIDPrefix(volumeID)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "Invalid VolumeId received: %s", volumeID)
	}

	backend, ok := r.nases[prefix]
	if !ok {
		return nil, status.Errorf(codes.Unavailable, "NAS %s not found", prefix)
	}

	return backend, nil
}

func volumeIDPrefix(volumeID string) (string, bool) {
	parts := strings.SplitN(volumeID, ":", 2)
	if len(parts) != 2 {
		return "", false
	}

	return parts[0], true
}

func snapshotIDPrefix(snapshotID string) (string, bool) {
	prefix, ok := volumeIDPrefix(snapshotID)
	if !ok {
		return "", false
	}

	at := strings.LastIndex(snapshotID, "@")
	if at <= len(prefix)+1 || at == len(snapshotID)-1 {
		return "", false
	}

	return prefix, true
}

func (r *router) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	backend, err := r.backendForCreate(req)
	if err != nil {
		return nil, err
	}

	return backend.CreateVolume(ctx, req)
}

func (r *router) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	backend, err := r.backendForVolume(req.GetVolumeId())
	if err != nil {
		if status.Code(err) == codes.InvalidArgument {
			return nil, err
		}

		// Preserve DeleteVolume's idempotent success for malformed ids and
		// unknown NAS names.
		return &csi.DeleteVolumeResponse{}, nil
	}

	return backend.DeleteVolume(ctx, req)
}

func (r *router) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "No VolumeCapabilities specified")
	}

	backend, err := r.backendForVolume(req.GetVolumeId())
	if err != nil {
		return nil, err
	}

	return backend.ValidateVolumeCapabilities(ctx, req)
}

func (r *router) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	backend, err := r.backendForVolume(req.GetVolumeId())
	if err != nil {
		return nil, err
	}

	return backend.ControllerExpandVolume(ctx, req)
}

func (r *router) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	if req.GetSourceVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "No SourceVolumeId specified")
	}

	backend, err := r.backendForVolume(req.GetSourceVolumeId())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return nil, err
	}

	return backend.CreateSnapshot(ctx, req)
}

func (r *router) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	// Snapshot deletion is idempotent. Malformed ids and unknown NAS
	// prefixes mean there is nothing to delete.
	prefix, ok := snapshotIDPrefix(req.GetSnapshotId())
	if !ok {
		return &csi.DeleteSnapshotResponse{}, nil
	}

	backend, ok := r.nases[prefix]
	if !ok {
		return &csi.DeleteSnapshotResponse{}, nil
	}

	return backend.DeleteSnapshot(ctx, req)
}

func (r *router) ControllerGetCapabilities(_ context.Context, _ *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return controllerCapabilities(), nil
}

func controllerCapabilities() *csi.ControllerGetCapabilitiesResponse {
	return &csi.ControllerGetCapabilitiesResponse{
		Capabilities: []*csi.ControllerServiceCapability{
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
					},
				},
			},
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
					},
				},
			},
		},
	}
}
