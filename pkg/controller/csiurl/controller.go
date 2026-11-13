package csiurl

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/dravanet/truenas-csi/pkg/csi"
)

// Backend implements csi.ControllerServer by forwarding requests to another
// instance of this driver over gRPC. Volume and snapshot ids are translated
// at the endpoint boundary: the remote controller sees plain ZFS names while
// callers see the driver's <nas>:<dataset> ids.
type Backend struct {
	csi.UnimplementedControllerServer

	client csi.ControllerClient
	prefix string
}

// apiKeyUnaryInterceptor attaches the TrueNAS API key to every outgoing
// controller request.
func apiKeyUnaryInterceptor(apiKey string) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		ctx = metadata.AppendToOutgoingContext(
			ctx, "authorization", "Bearer "+apiKey,
		)

		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// New creates a backend for the given remote TrueNAS CSI controller address.
// prefix is the NAS routing key added to and stripped from volume and
// snapshot ids.
func New(address, prefix, apiKey string, insecureSkipVerify bool) (*Backend, error) {
	if prefix == "" || strings.ContainsRune(prefix, ':') {
		return nil, fmt.Errorf(
			"prefix %q is invalid: must be non-empty and must not contain ':'",
			prefix,
		)
	}

	target, err := parseAddress(address)
	if err != nil {
		return nil, err
	}

	var transportCredentials credentials.TransportCredentials
	if target.useTLS {
		transportCredentials = credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS12,
			// This is an explicit per-NAS opt-in for self-signed certificates.
			InsecureSkipVerify: insecureSkipVerify,
		})
	} else {
		transportCredentials = insecure.NewCredentials()
	}

	conn, err := grpc.NewClient(
		target.address,
		grpc.WithTransportCredentials(transportCredentials),
		grpc.WithUnaryInterceptor(apiKeyUnaryInterceptor(apiKey)),
	)
	if err != nil {
		return nil, err
	}

	return &Backend{
		client: csi.NewControllerClient(conn),
		prefix: prefix,
	}, nil
}

func (b *Backend) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if req.GetVolumeContentSource().GetSnapshot() != nil {
		cloned := proto.Clone(req).(*csi.CreateVolumeRequest)
		source := cloned.GetVolumeContentSource().GetSnapshot()
		b.strip(&source.SnapshotId)
		req = cloned
	}

	resp, err := b.client.CreateVolume(ctx, req)
	if err != nil {
		return nil, err
	}

	if volume := resp.GetVolume(); volume != nil {
		b.add(&volume.VolumeId)
	}

	return resp, nil
}

func (b *Backend) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	cloned := proto.Clone(req).(*csi.DeleteVolumeRequest)
	b.strip(&cloned.VolumeId)

	return b.client.DeleteVolume(ctx, cloned)
}

func (b *Backend) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	cloned := proto.Clone(req).(*csi.ValidateVolumeCapabilitiesRequest)
	b.strip(&cloned.VolumeId)

	return b.client.ValidateVolumeCapabilities(ctx, cloned)
}

func (b *Backend) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	cloned := proto.Clone(req).(*csi.ControllerExpandVolumeRequest)
	b.strip(&cloned.VolumeId)

	return b.client.ControllerExpandVolume(ctx, cloned)
}

func (b *Backend) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	cloned := proto.Clone(req).(*csi.CreateSnapshotRequest)
	b.strip(&cloned.SourceVolumeId)

	resp, err := b.client.CreateSnapshot(ctx, cloned)
	if err != nil {
		return nil, err
	}

	if snapshot := resp.GetSnapshot(); snapshot != nil {
		b.add(&snapshot.SnapshotId)
		b.add(&snapshot.SourceVolumeId)
	}

	return resp, nil
}

func (b *Backend) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	cloned := proto.Clone(req).(*csi.DeleteSnapshotRequest)
	b.strip(&cloned.SnapshotId)

	return b.client.DeleteSnapshot(ctx, cloned)
}

type dialTarget struct {
	address string
	useTLS  bool
}

// parseAddress accepts the endpoint forms used by CSI sidecars. TLS is
// selected by the grpcs://, https:// and tls:// schemes. The plaintext
// grpc://, http:// and tcp:// prefixes are stripped. gRPC resolver targets
// such as dns:///, unix:/// and bare host:port addresses are preserved.
func parseAddress(address string) (dialTarget, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return dialTarget{}, fmt.Errorf("address is empty")
	}

	scheme, rest, ok := strings.Cut(address, "://")
	if !ok {
		return dialTarget{address: address}, nil
	}

	switch strings.ToLower(scheme) {
	case "grpcs", "https", "tls":
		if rest == "" {
			return dialTarget{}, fmt.Errorf("address %q is missing a target", address)
		}

		return dialTarget{address: rest, useTLS: true}, nil
	case "grpc", "http", "tcp":
		if rest == "" {
			return dialTarget{}, fmt.Errorf("address %q is missing a target", address)
		}

		return dialTarget{address: rest}, nil
	default:
		// Preserve gRPC resolver targets such as dns:/// and unix:///.
		return dialTarget{address: address}, nil
	}
}
