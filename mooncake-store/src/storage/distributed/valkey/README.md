# Valkey (valkey-large-object) backend

Select this backend with `MOONCAKE_DFS_FS_ADAPTER=valkey-large-object`. Each
object is stored as one value in a Valkey deployment that runs the
[valkey-large-object](https://github.com/valkey-io/valkey-large-object)
module, which keeps values in DRAM and on NVMe and evicts them on its own
LRU. Mooncake Master remains the sole authority for object existence, size,
replica identity and commit state, as for KVCS: Mooncake treats the
deployment as one DFS replica and does not query it to rebuild metadata.

## Data path

The module moves values by server-initiated RDMA. A `Put` sends
`BLOB.RDMA_SET`, and the server reads the value out of the caller's memory;
a `Get` sends `BLOB.RDMA_GET`, and the server writes the value into the
caller's buffer, from DRAM or NVMe. Only the command travels over the Valkey
connection. The backend drives these commands through the
[Valkey GLIDE](https://github.com/valkey-io/valkey-glide) C API, the same
client the module's other integrations use.

- Each connection keeps a staging buffer of `MOONCAKE_VALKEY_STAGING_BYTES`
  (16 MiB by default) registered for as long as the connection lives. A value
  that fits is copied through it, so the caller's memory is never registered.
  A larger value is transferred straight from or into the caller's memory,
  which is registered for that one transfer. A value scattered over several
  slices is gathered into one buffer first, because one command transfers one
  window.
- The staging buffer sits on the NUMA node of the connection's
  `MOONCAKE_VALKEY_RDMA_INTERFACES` entry. On a p5.48xlarge, staging on the
  other socket from its NIC halved GET throughput and made a few reads in
  100,000 fail GLIDE's checksum.
- GLIDE's sync client blocks for a whole transfer, so the backend opens
  `MOONCAKE_VALKEY_CONNECTIONS` connections and runs up to that many
  transfers at once. Batches fan out over them, and read completions are
  delivered on the calling thread.
- A transfer that ends without a server reply makes GLIDE revoke the
  connection's registrations. The backend replaces the connection and waits
  until the server can no longer reach the caller's buffer. A transfer that
  failed because its connection dropped, or a read whose bytes did not match
  the server's checksum, is then retried once; GET and SET are both
  idempotent.
- GLIDE's symbols are kept out of the dynamic symbol table of the libraries
  that link it, such as the Python module, so another copy of GLIDE in the
  same process (for example the Python client) cannot clash with them.

## Eviction and misses

Master runs no capacity eviction for this backend: the module evicts by
itself. A value the module evicted reads as `OBJECT_NOT_FOUND`, and the
client then removes exactly that DFS replica from Master metadata, as it does
for a KVCS miss. A timeout or another failure leaves metadata unchanged.

`Remove` and `BatchRemove` delete Master metadata first and then the values.
`Exists`, `ListKeys`, `RemoveByRegex` and `RemoveAll` return `NOT_SUPPORTED`,
because Master metadata is the authority and the backend keeps no listing.

## Build

Build GLIDE's C API with RDMA support (GLIDE 2.6.0 or later) and collect its
artifacts in one directory:

```bash
git clone --branch v2.6.0 https://github.com/valkey-io/valkey-glide
cd valkey-glide/ffi && cargo build --release --features rdma
cargo install --locked cbindgen@0.29.4
mkdir -p $GLIDE_PATH/lib $GLIDE_PATH/include $GLIDE_PATH/proto
cp target/release/libglide_ffi.a $GLIDE_PATH/lib/
cbindgen --config cbindgen.toml --crate glide-ffi --lang c \
    --output $GLIDE_PATH/include/glide_ffi.h
cp ../glide-core/src/protobuf/connection_request.proto $GLIDE_PATH/proto/
```

Then configure Mooncake with `-DUSE_VALKEY=ON -DGLIDE_PATH=$GLIDE_PATH`.
protobuf is also required. Without `USE_VALKEY`, selecting the backend fails
at initialization with `NOT_SUPPORTED`.

At run time GLIDE loads libfabric with `dlopen`, looking under
`/opt/amazon/efa` first; `GLIDE_LIBFABRIC_PATH` overrides it. EFA needs the
AWS EFA installer's libfabric; the `tcp` provider needs libfabric 2.4 or
later.

## Configuration

| Setting | Default | Meaning |
| --- | --- | --- |
| `MOONCAKE_VALKEY_ADDRESSES` | required | Comma-separated `host:port` seeds. |
| `MOONCAKE_VALKEY_CLUSTER_MODE` | `false` | Connect as a Valkey Cluster client. |
| `MOONCAKE_VALKEY_TLS` | `false` | Use TLS with the system trust store. |
| `MOONCAKE_VALKEY_USERNAME` | empty | ACL user; requires a password. |
| `MOONCAKE_VALKEY_PASSWORD` | empty | AUTH password. |
| `MOONCAKE_VALKEY_KEY_PREFIX` | `mooncake:` | Prepended to every logical key. |
| `MOONCAKE_VALKEY_CONNECTIONS` | 8 | Connections, and so transfers in flight. |
| `MOONCAKE_VALKEY_RDMA_PROVIDER` | `efa-direct` | `efa-direct` for EFA, or `tcp` for development. |
| `MOONCAKE_VALKEY_RDMA_INTERFACES` | empty | Comma-separated fabric domains, as `fi_info -p efa` names them, taken round-robin by the connections. Empty lets the provider choose. |
| `MOONCAKE_VALKEY_REQUEST_TIMEOUT_MS` | 5000 | Bounds connection setup and non-transfer commands. A transfer has no timeout. |
| `MOONCAKE_VALKEY_STAGING_BYTES` | 16777216 | Registered staging buffer per connection; values up to this size are copied through it. 0 registers every transfer instead. Memory used is this times `MOONCAKE_VALKEY_CONNECTIONS`. |

The module's own configuration (DRAM and NVMe sizes, eviction policy, fabric
provider) is set on the Valkey server.

When `MOONCAKE_VALKEY_CLUSTER_MODE` is `false` and the server runs in cluster
mode, initialization fails: a standalone client works only while one shard
owns every slot, and would start failing with `MOVED` once the cluster gains a
shard.

## Amazon ElastiCache

ElastiCache distributed KV caching (`cache.i8ge.48xlarge`, Valkey 9.1 or
later) runs the module with cluster mode and in-transit encryption required.
Point the backend at the cluster's configuration endpoint and log in as an
RBAC user from the cluster's user group:

```bash
export MOONCAKE_DFS_FS_ADAPTER=valkey-large-object
export MOONCAKE_DFS_SINGLE_TENANT=true
export MOONCAKE_VALKEY_ADDRESSES=clustercfg.<name>.<id>.<region>.cache.amazonaws.com:6379
export MOONCAKE_VALKEY_CLUSTER_MODE=true
export MOONCAKE_VALKEY_TLS=true          # verified with the system trust store
export MOONCAKE_VALKEY_USERNAME=mooncake # an RBAC user, e.g. access string "on ~* +@all"
export MOONCAKE_VALKEY_PASSWORD=...
```

The client needs an EFA interface (`InterfaceType=efa`):

- EFA traffic cannot cross Availability Zones or VPCs and is not routable, so
  the client must be in the cluster's VPC and Availability Zone. In testing
  the client was also in the cluster's subnet.
- The security groups must allow all traffic between the client and the
  cluster; in testing both used one group that allows all traffic from
  itself.
- The instance type needs EFA with RDMA read and write. EFA v1 types such as
  g4dn and g5 cannot open efa-direct, and EFA traffic between P4d/P4de and
  other instance types is not supported.

Without `MOONCAKE_VALKEY_TLS=true` the connection times out, because the
server never answers a plaintext handshake.

Measured from an m8i.48xlarge (one 75 Gbps EFA) with `valkey_dfs_bench`, half
the connections reading and half writing:

| Value | Connections | GET / SET Gbps, per-transfer registration | GET / SET Gbps, staging |
| --- | --- | --- | --- |
| 1 MiB | 8 | 12.1 / 9.3 | 51.7 / 16.4 |
| 1 MiB | 32 | 11.7 / 10.6 | 66.2 / 56.2 |
| 4 MiB | 32 | 40.8 / 37.5 | 68.4 / 67.6 |
| 16 MiB | 32 | 60.9 / 57.6 | 74.9 / 75.1 |
| 64 MiB | 32 | 75.2 / 75.1 | 75.6 / 75.2 |

Registering the caller's memory for every transfer runs at about 2,600
registrations per second per client, whatever the connection count, which is
what bounds the per-transfer column at small sizes.

## Testing

`valkey_object_storage_adapter_test` covers the adapter against an in-memory
driver. With `USE_VALKEY` it also has live tests, skipped unless
`MOONCAKE_VALKEY_ADDRESSES` names a server: round trips of batches, of many
keys and of 64 and 256 MiB values through freshly allocated buffers, a read
into a buffer smaller than the value, values around the staging size from
unaligned offsets, and, against a cluster, the standalone client refusal. For a machine without EFA, start
the module with `--largeobj.fabric-provider Emulated` and run the test with
`MOONCAKE_VALKEY_RDMA_PROVIDER=tcp`.
