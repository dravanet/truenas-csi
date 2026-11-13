# github.com/dravanet/truenas-csi

CSI driver utilizing TrueNAS for volume management.

Warning: in __BETA__ state.

## Deployment

For deployment, see [truenas-csi-chart](https://github.com/dravanet/truenas-csi-chart).

## Configuration

__TL;DR__ see [examples](examples). The full structure is in [config.go](pkg/config/config.go).

Configuration is YAML, passed to the application with `-controller-config`; this enables controller services. The top level maps NAS names to configurations:

```yaml
truenas-1: <truenas-config>
backup: <truenas-config>
default: <truenas-config>
```

A `truenas-config` has the structure:

```yaml
apikey: <api key>              # required
apiurl: <TrueNAS API URL>      # legacy backend
csiurl: <CSI gRPC endpoint>    # CSI endpoint backend; takes precedence over apiurl
insecureSkipVerify: [true|false]
username: <legacy API user>
password: <legacy API password>
nfs: <nfs-config>
iscsi: <iscsi-config>
configurations:
  sub-config-1: <configuration>
  default: <configuration>
```

Each NAS uses either the legacy TrueNAS API (`apiurl`) or the CSI endpoint (`csiurl`); at least one is required. If both are set, `csiurl` wins, `apiurl` is ignored, and a warning is logged. `apikey` is required for every NAS; `username`/`password` are still accepted by the legacy API client but do not replace `apikey`.

`csiurl` must point to another instance of this driver, normally the embedded TrueNAS CSI controller in middlewared. The remote must return this driver's `b64` volume context; arbitrary CSI drivers will not work.

The NAS key is the top-level YAML key and must match the value of the `truenas-csi.dravanet.net/nas` StorageClass parameter (or `default` when omitted). It must be non-empty and must not contain `:`. The key is the routing prefix: the Go controller adds `<nas>:` to `CreateVolume`/`CreateSnapshot` responses and strips it before forwarding other requests. The remote therefore only deals with plain ZFS names (`<dataset>` and `<dataset>@<snap>`).

The `csiurl` backend forwards every controller RPC it implements (volume create/delete/validate/expand and snapshot create/delete) to the configured endpoint and translates ids at the boundary. It performs no local TrueNAS API calls. `apikey` is sent as `authorization: Bearer <apikey>` metadata. In the embedded-controller setup, `csiurl` points at nginx on the TrueNAS UI port, which routes `/csi.v1.*` to middlewared's Unix socket.

Accepted `csiurl` address forms:

- TLS: `grpcs://host:port`, `https://host:port`, `tls://host:port`
- plaintext: `grpc://host:port`, `http://host:port`, `tcp://host:port`
- resolver/bare: `host:port`, `dns:///host:port`, `unix:///path/to/socket`

TLS certificates are verified against the system trust store. For self-signed certificates, set `insecureSkipVerify: true` on the NAS; this also disables verification for an HTTPS `apiurl`. See [examples/csiurl.yml](examples/csiurl.yml).

`nfs` configuration:

```yaml
server: <server address>
allowedhosts: [<hosts to grant access>]
allowednetworks: [<networks to grant access>]
```

`iscsi` configuration:

```yaml
portal: <portal address>
portalid: <portal id in TrueNAS>
```

Each `configuration` section:

```yaml
dataset: <root dataset>
deletePolicy: [delete|retain]
sparse: [true|false]
nfs: <nfs sub-configuration>
iscsi: <iscsi sub-configuration>
```

## Selection

On CreateVolume, the `truenas-csi.dravanet.net/nas` and `truenas-csi.dravanet.net/config` parameters select the NAS and its sub-configuration. Omitted values fall back to the `default` entries.

## Operation

During CreateVolume, the driver chooses NFS or iSCSI from the requested capabilities, creates a dataset under the selected configuration, and creates the matching NFS export or iSCSI target/secret. Connection parameters are returned in `volume_context`.

## Capabilities

Based on CSI Specification 1.13.0.

Plugin:
- online volume expansion

Controller:
- create/delete volume
- create/delete snapshot (csiurl backend only)
- create volume from snapshot (csiurl backend only)
- expand volume

Node:
- stage/unstage volume
- get volume stats
- expand volume

The controller advertises `CREATE_DELETE_SNAPSHOT` unconditionally, but snapshot support is implemented only by the csiurl backend. `CreateSnapshot` and `DeleteSnapshot` are forwarded to the remote controller with the NAS prefix stripped from their ids, and the prefix is added back to snapshot responses. The legacy `apiurl` backend returns `UNIMPLEMENTED` for snapshot RPCs.

## Related projects

- [TrueNAS](https://www.truenas.com/) itself is the NAS solution
- [democratic-csi](https://github.com/democratic-csi/democratic-csi) is an existing implementation
- [ganeti-extstorage-csi](https://github.com/dravanet/ganeti-extstorage-csi) is a Ganeti external storage driver utilizing CSI
