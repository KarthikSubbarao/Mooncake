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

- Host memory registered with `Client::RegisterLocalMemory`, and the pinned
  buffers that stage device writes, stay registered with every connection.
  A transfer into that memory sends a window of the kept registration, which
  removes a registration from every transfer (at 1 MiB on EFA this is the
  difference between 48 and about 260 Gbps per two clients).
  - Registration runs on background threads, at most half the connections
    at once, in pieces of `MOONCAKE_VALKEY_REGION_BYTES`, so no call maps a
    whole large buffer and no transfer waits for one. Every piece gets one
    connection's registration before any gets a second, up to
    `MOONCAKE_VALKEY_REGISTERED_BYTES_LIMIT` bytes over all connections.
  - A transfer whose buffer has no kept registration on its connection, or
    whose window crosses a piece boundary, registers its own buffer for that
    transfer only, so any host memory still works.
  - `unregisterLocalMemory` returns only once no connection can reach the
    memory, waiting only for connections that hold it.
- A value scattered over several slices is gathered into one buffer first,
  because one command transfers one window.
- GLIDE's sync client blocks for a whole transfer, so the backend opens
  `MOONCAKE_VALKEY_CONNECTIONS` connections and runs up to that many
  transfers at once. Batches fan out over them, and read completions are
  delivered on the calling thread.
- A transfer that ends without a server reply makes GLIDE revoke the
  connection's registrations. The backend waits until the server can no
  longer reach the caller's buffer, then replaces the connection.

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
| `MOONCAKE_VALKEY_REGION_BYTES` | 1073741824 | Largest piece registered in one call. |
| `MOONCAKE_VALKEY_REGISTERED_BYTES_LIMIT` | 17179869184 | Bytes kept registered over all connections together. Each connection holds its own registration of a piece, and every registration takes NIC page-table entries the Transfer Engine also needs; raise it for huge-page memory. |

The module's own configuration (DRAM and NVMe sizes, eviction policy, fabric
provider) is set on the Valkey server.

## Testing

`valkey_object_storage_adapter_test` covers the adapter against an in-memory
driver. With `USE_VALKEY` it also has a live test, skipped unless
`MOONCAKE_VALKEY_ADDRESSES` names a server. For a machine without EFA, start
the module with `--largeobj.fabric-provider Emulated` and run the test with
`MOONCAKE_VALKEY_RDMA_PROVIDER=tcp`.
