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
apikey: <api key>              # required for legacy apiurl only
apiurl: <TrueNAS API URL>      # legacy backend
tcsiaddress: <TCSI gRPC endpoint>   # TCSI backend; takes precedence over apiurl
privatekey: <base64 key>       # required for tcsiaddress; raw 32-byte Ed25519 seed
insecureSkipVerify: [true|false]
username: <legacy API user>
password: <legacy API password>
nfs: <nfs-config>             # legacy apiurl backend
iscsi: <iscsi-config>         # legacy apiurl backend
configurations:               # legacy apiurl backend only
  sub-config-1: <configuration>
  default: <configuration>
```

Each NAS uses either the legacy TrueNAS API (`apiurl`) or the TCSI endpoint (`tcsiaddress`); at least one is required. If both are set, `tcsiaddress` wins, `apiurl` is ignored, and a warning is logged.

For the legacy `apiurl` backend, `apikey` is required and is sent to the TrueNAS REST API; `username`/`password` are still accepted by the legacy API client but do not replace `apikey`. For the TCSI backend, `apikey` is not used. `privatekey` is required for `tcsiaddress` and is the canonical padded base64 encoding of a raw 32-byte Ed25519 private key seed. Each NAS has exactly one signing key; there are no per-configuration private keys on the client. Private keys are never sent to the remote.

### Generating signing keys

The Go `privatekey` and middleware `publickey` must be the matching halves of the same Ed25519 key pair. Each must be canonical padded base64 of the raw 32 bytes.

Run the driver binary to generate a fresh Ed25519 key pair:

```sh
truenas-csi keygen
```

It prints the YAML fields directly to stdout:

```yaml
privatekey: <canonical-base64-32-byte-seed>
publickey: <canonical-base64-32-byte-public-key>
```

Put `privatekey` in the Go `truenas-config` and the corresponding `publickey` in
middleware's `publickey` (or a matching per-configuration `publickey` override).
Keep the private key secret; it authenticates requests but does not encrypt
responses, so TLS is still required in production. A Go NAS key can only operate
on remote configurations whose effective public key matches it; use separate NAS
entries with different keys if a remote server uses different configuration keys.

### Migrating from legacy `apiurl` configuration

Migrate an existing legacy Go `controller.yml` offline:

```sh
truenas-csi migrate -config legacy-controller.yml -out-dir migrated
```

The command writes:

- `<out-dir>/controller.yml` (mode `0600`): the Go TCSI configuration. Each NAS
  keeps its name and `insecureSkipVerify`, gets a fresh `privatekey` and a
  derived `tcsiaddress`; `apiurl`, `apikey`, `username`, `password`, `nfs`,
  `iscsi`, and `configurations` are removed.
- `<out-dir>/helm-values.yml` (mode `0600`): a Helm chart values fragment under
  `controller:`. Each NAS has `tcsiaddress`, `privatekey`, optional
  `insecureSkipVerify`, and `configurations` with the same configuration names
  mapped to `null`; only the names are needed to create StorageClasses.
- `<out-dir>/middleware/<nas>.yml` (mode `0600`): the matching flattened
  middleware configuration for each NAS, containing `schemaVersion: 1`, the
  matching `publickey`, and the legacy `nfs`, `iscsi`, and `configurations`
  fields (including per-configuration overrides).

The output directory and its `middleware` subdirectory are created with mode
`0700`; an existing output directory is also tightened to `0700` when migration
runs. All generated files are mode `0600`.

The TCSI address is derived from `apiurl` by retaining the original scheme and
host (including any explicit port) and stripping the API path, query, fragment,
and user info. For example, `https://nas.example:8443/api/v2.0` becomes
`https://nas.example:8443`, and `http://nas.example/api/v2.0` becomes
`http://nas.example`. The scheme is preserved, so `http` remains plaintext;
prefer migrating `https` URLs for production. Each NAS must derive a distinct
endpoint, and legacy configuration is validated against the middleware's
dataset, delete-policy, NFS, and iSCSI rules before any file is written.
Configuration names must also be valid Helm/StorageClass DNS labels.

Existing output files are not overwritten unless `-force` is given. Legacy API
keys and passwords are not copied to any generated file or printed. Install the
generated middleware file as `/data/truenas-csi/controller.yml` on the
corresponding TrueNAS server and reload TCSI.

`tcsiaddress` must point to another instance of this driver, normally the embedded TrueNAS TCSI controller in middlewared. The remote must return this driver's `b64` volume context; arbitrary CSI drivers will not work.

The NAS key is the top-level YAML key and must match the value of the `truenas-csi.dravanet.net/nas` StorageClass parameter (or `default` when omitted). It must be non-empty and must not contain `:`. The key is the routing prefix: the Go controller adds `<nas>:` to `CreateVolume`/`CreateSnapshot` responses and strips it before forwarding other requests. The remote therefore only deals with plain ZFS names (`<dataset>` and `<dataset>@<snap>`).

The TCSI backend forwards every controller RPC it implements (volume create/delete/validate/expand and snapshot create/delete) to the configured endpoint and translates ids at the boundary. It performs no local TrueNAS API calls. Every forwarded request is signed with Ed25519 metadata:

```text
x-csi-timestamp: <Unix time in decimal seconds>
x-csi-nonce: <base64 of 16 random bytes>
x-csi-signature: <base64 of 64-byte Ed25519 signature>
```

The signature covers the gRPC method, the timestamp, the nonce, and a canonical protobuf digest of the forwarded (post-prefix-strip) request. It does not contain a configuration or dataset scope. The client signs every request with its single NAS key. The remote middleware resolves the configuration from the request (`CreateVolume` configuration selector or the dataset part of the volume/snapshot id), selects the corresponding configured public key, and verifies the signature. For unscoped requests such as unknown methods and malformed ids, any configured public key may verify the signature.

A TCSI NAS needs no `configurations`, dataset roots, or per-configuration settings. For existing volumes and snapshots, the Go proxy simply strips the `<nas>:` prefix and sends the plain id signed with the NAS key; it does not resolve which remote configuration owns the dataset. The canonical encoding and server-side configuration/key resolution are documented in the middleware `tcsi/README.md`. In the embedded-controller setup, `tcsiaddress` points at nginx on the TrueNAS UI port, which routes `/csi.v1.*` to middlewared's Unix socket.

Accepted TCSI address forms:

- TLS: `grpcs://host:port`, `https://host:port`, `tls://host:port`
- plaintext: `grpc://host:port`, `http://host:port`, `tcp://host:port`
- resolver/bare: `host:port`, `dns:///host:port`, `unix:///path/to/socket`

TLS certificates are verified against the system trust store. For self-signed certificates, set `insecureSkipVerify: true` on the NAS; this also disables verification for an HTTPS `apiurl`. **Use TLS for the TCSI endpoint in production:** request signatures authenticate requests but do not encrypt responses or iSCSI credentials. Plaintext forms are only for local development. See [examples/tcsi.yml](examples/tcsi.yml).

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

Each legacy `apiurl` `configuration` section:

```yaml
dataset: <root dataset>                # required
deletePolicy: [delete|retain]          # required
sparse: [true|false]                   # optional
nfs: <nfs sub-configuration>           # optional
iscsi: <iscsi sub-configuration>       # optional
```

`configurations` and their settings are used locally only by the legacy `apiurl` backend. For TCSI they are owned by the remote middleware and are not required or used on the client.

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
- create/delete snapshot (TCSI backend only)
- create volume from snapshot (TCSI backend only)
- expand volume

Node:
- stage/unstage volume
- get volume stats
- expand volume

The controller advertises `CREATE_DELETE_SNAPSHOT` unconditionally, but snapshot support is implemented only by the TCSI backend. `CreateSnapshot` and `DeleteSnapshot` are forwarded to the remote controller with the NAS prefix stripped from their ids, and the prefix is added back to snapshot responses. Restoring a volume from a snapshot is supported only when the source snapshot and target volume belong to the same remote configuration and pool. The legacy `apiurl` backend returns `UNIMPLEMENTED` for snapshot RPCs.

## Related projects

- [TrueNAS](https://www.truenas.com/) itself is the NAS solution
- [democratic-csi](https://github.com/democratic-csi/democratic-csi) is an existing implementation
- [ganeti-extstorage-csi](https://github.com/dravanet/ganeti-extstorage-csi) is a Ganeti external storage driver utilizing CSI
