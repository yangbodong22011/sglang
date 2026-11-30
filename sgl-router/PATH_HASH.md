# Centralized Path Hash placement

The external KV Indexer can store placement metadata in Valkey Path Hash. The Router uses its existing external prefix provider and subscribes to worker load and hash metadata. Cache events go through one Bridge per worker to the Indexer. Valkey owns the paths, placements, parent links and reverse ownership.

```text
SGLang workers -- KV events --> Bridges --> KV Indexer --> Valkey
Router -------- prefix RPC --------------------^
Router -------- inference requests --> SGLang workers
```

Select the backend when starting the Indexer.

```sh
KV_INDEXER_VALKEY_URL=redis://127.0.0.1:6379 KV_INDEXER_VALKEY_NAMESPACE=qwen-page64 KV_INDEXER_LISTEN_ADDR=127.0.0.1:50051 target/release/kv-indexer-server
```

Use a Valkey build supporting PHSET, PHDEL, PHGETALL and PHPREFIXES WITHVALUES.
The tested revision is `ac4130d401a2bf4a2a876910dd59b4206a7ad000`. Startup verifies
these commands. Assign a distinct namespace to each model, tokenizer, page size
and hash domain. Run this backend against a single Valkey instance.

Start the worker with KV events enabled, for example
`--kv-events-config '{"publisher":"zmq","endpoint":"tcp://*:5557"}'`.
Configure one Bridge for each independent worker cache.

```sh
KV_INDEXER_WORKER_ID=gpu0 KV_INDEXER_WORKER_ADDRESS=http://127.0.0.1:30000 SGLANG_KV_EVENT_ENDPOINT=tcp://127.0.0.1:5557 KV_INDEXER_ENDPOINT=http://127.0.0.1:50051 target/release/kv-indexer-bridge

target/release/sgl-router   --model-id Qwen/Qwen2.5-7B-Instruct   --tokenizer-path /models/Qwen2.5-7B-Instruct/tokenizer.json   --worker-urls http://127.0.0.1:30000   --policy cache_aware   --kv-indexer-endpoint http://127.0.0.1:50051   --port 31000
```

Use the exact registered worker URL as WORKER_ADDRESS. The existing Bridge
cache-spec configuration supplies FULL/SWA/MAMBA component and tier requirements
for hybrid workers. Router health, load admission, final worker selection and
query deadlines continue through the external provider interfaces.

## Eight-page layout

Let h1 through h17 be cumulative page hashes. Each hash occupies eight binary
bytes in a Path Hash path.

```text
sglr:{qwen-page64}:blocks
  h1                   -> {"[\"gpu0\",1]": component_mask, ...}
  h1 || h2             -> per-page worker/tier fields
  ...
  h1 || ... || h8      -> per-page worker/tier fields
  h9                   -> per-page worker/tier fields
  h9 || h10            -> per-page worker/tier fields
  ...
  h9 || ... || h16     -> per-page worker/tier fields
  h17                  -> per-page worker/tier fields
```

The PHSET path is at most 64 bytes. Every page has its own payload, so matching
and revocation remain page-granular. Cumulative hashes identify the preceding
context even at a segment boundary. A 100-page query invokes thirteen
PHPREFIXES commands inside one EVAL_RO snapshot. Each command returns every
stored ancestor and its fields. The shared component scanner processes the
pages in request order, including across segments, and stops or constrains
reuse according to the worker's tier and component rules.

Additional centralized keys are used for lifecycle and diagnostic information.

| Key suffix | Contents |
| --- | --- |
| blocks | Binary Path Hash paths and worker/tier component masks |
| nodes | Per-page parent, child set, bounded path alias, token count, owners, and pending fields while its ancestry is unresolved |
| workers | Routing address and protobuf cache spec per worker |
| holdings:&lt;worker&gt;:&lt;tier&gt; | Reverse ownership set for tier clears |
| hits | Exact-placement diagnostic hit counters |

Node hashes and bounded path aliases are hex-encoded in the auxiliary JSON
records. Path Hash stores the decoded binary paths. Placement values move from
pending records into Path Hash once the root ancestry becomes known.

## Consistency and lifecycle

One Lua invocation applies an ordered event batch. Parent conflicts and cycles
are validated before writes. Descendants reported before their parent remain
pending until the parent chain arrives. Tier removal deletes only that tier's
field. Clearing a worker tier walks its reverse ownership set. Empty leaves are
reclaimed recursively, while structural ancestors needed by surviving children
remain centralized.

Prefix reads execute in one Lua snapshot across all segments and worker specs.
Exact-match and hit-count RPCs retain their existing interfaces. Multiple
Indexer processes sharing a namespace see the same data and hold connection
state plus temporary request buffers. Router's metadata-only mode maintains no
local KV placements.

The Bridge clears a worker's indexed placements when connecting, on a sequence
gap, and after undecodable messages. Subsequent store events repopulate a
conservative view. Start the Bridge before warming the worker. Historical
snapshot/replay and worker-generation fencing are outside this Bridge's
current protocol. Manage the Bridge with the worker lifecycle and keep one
active Bridge for each worker identity. In particular, a silent publisher
failure has no heartbeat-based invalidation in this implementation.

Valkey errors propagate to the existing external-prefix policy behavior, which
logs an unavailable index and can use load-based routing. There is no local
placement reconstruction on that path. Keep the namespace dedicated to this
backend and size Valkey to avoid eviction of individual index keys, whose
relationships span several data structures.

## Validation

```sh
cargo test -p sgl-kv-indexer
PATH_HASH_TEST_URL=redis://127.0.0.1:6379   cargo test -p sgl-kv-indexer path_hash -- --include-ignored
PATH_HASH_TEST_URL=redis://127.0.0.1:6379   cargo test -p sgl-router --test proxy external_indexer -- --include-ignored
cargo clippy -p sgl-kv-indexer --all-targets -- -D warnings
```

The Path Hash tests use a process-specific namespace on a dedicated test Valkey.
They compare results with the in-memory backend through out-of-order reporting,
multiple tiers and workers, revocation, branches, segment boundaries, Mamba
checkpoints, SWA windows, bounded queries, reconnecting a reader, invalid
batches, diagnostic RPCs and reclamation. The Router proxy test selects the
cached worker using a real Valkey-backed gRPC service with an empty local tree.
