package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dravanet/truenas-csi/pkg/config"
	"github.com/dravanet/truenas-csi/pkg/csi"
)

func TestCreateVolumeRejectsContentSource(t *testing.T) {
	backend := &Backend{}

	_, err := backend.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:               "pvc-1",
		VolumeCapabilities: []*csi.VolumeCapability{{}},
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: "default:tank/csi/x@snap",
				},
			},
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected error: %v", err)
	}
}

func newProductTypeServer(t *testing.T) *httptest.Server {
	t.Helper()

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/system/product_type" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		_, _ = fmt.Fprint(w, `"SCALE"`)
	}))
	t.Cleanup(server.Close)

	return server
}

func TestHTTPSClientInsecureSkipVerify(t *testing.T) {
	server := newProductTypeServer(t)

	backend, err := New("default", &config.FreeNAS{
		APIUrl:             server.URL,
		APIKey:             "secret",
		InsecureSkipVerify: true,
	})
	if err != nil {
		t.Fatalf("failed creating backend: %v", err)
	}

	productType, err := backend.getTruenasProductType(context.Background())
	if err != nil {
		t.Fatalf("failed querying product type: %v", err)
	}
	if productType != "SCALE" {
		t.Fatalf("unexpected product type: %q", productType)
	}
}

func TestHTTPSClientVerifiesCertificatesByDefault(t *testing.T) {
	server := newProductTypeServer(t)

	backend, err := New("default", &config.FreeNAS{
		APIUrl: server.URL,
		APIKey: "secret",
	})
	if err != nil {
		t.Fatalf("failed creating backend: %v", err)
	}

	if _, err := backend.getTruenasProductType(context.Background()); err == nil {
		t.Fatal("expected certificate verification to fail")
	}
}
