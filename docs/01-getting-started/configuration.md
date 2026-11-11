# Configuration

S4 is configured through environment variables. Defaults suit typical development filesystems; small data filesystems need explicit disk
thresholds as described in [Disk Monitoring](#disk-monitoring).

This page is the complete reference. Feature pages link here rather than repeating the tables.

## Server and Authentication

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_BIND` | Bind host address | `127.0.0.1:9000` | `0.0.0.0:9000` |
| `S4_DATA_DIR` | Base directory for storage data | System temp dir | `/var/lib/s4` |
| `S4_ACCESS_KEY_ID` | Access key for S3 authentication. Set to an empty value, it switches login with these keys off | Random dev key at every start | `myaccesskey` |
| `S4_SECRET_ACCESS_KEY` | Secret key for S3 authentication. Set to an empty value, it switches login with these keys off | Random dev key at every start | `mysecretkey` |
| `S4_ROOT_USERNAME` | Root admin username | `root` | `admin` |
| `S4_ROOT_PASSWORD` | Root admin password (enables IAM when set). Root is not stored: a new value takes effect at the next start and ends root's earlier sessions | None (IAM disabled) | `password12345` |
| `S4_JWT_SECRET` | Secret that signs admin JWTs, at least 32 bytes. Required, and identical on every node, in cluster and gateway mode with IAM — see [Admin JWT Secret](#admin-jwt-secret) | Single node: random, generated at every start (admin sessions end on restart) | Output of `openssl rand -hex 32`, generated once |
| `S4_JWT_LIFETIME_HOURS` | Lifetime of an admin JWT in hours | `24` | `8` |
| `S4_IAM_ENCRYPTION_KEY` | Key the secrets of IAM users' S3 credentials are encrypted with, 32 bytes in hex. Identical on every node of a cluster — see [IAM Encryption Key](#iam-encryption-key) | Derived from `S4_JWT_SECRET`; without it, a key the node generates and keeps in its data directory | Output of `openssl rand -hex 32`, generated once |
| `S4_IAM_ENCRYPTION_KEY_PREVIOUS` | The key `S4_IAM_ENCRYPTION_KEY` replaced: secrets encrypted with it are still read, and encrypted again with the new key | None | Output of `openssl rand -hex 32` |
| `S4_IAM_AUDIT_RETENTION_DAYS` | How many days the audit log of IAM changes keeps an entry; `0` keeps every entry | `90` | `365` |
| `S4_MAX_UPLOAD_SIZE` | Maximum upload size per request | `5GB` | `10GB`, `100MB`, `1024KB` |
| `S4_TLS_CERT` | Path to TLS certificate (PEM) — enables HTTPS with `S4_TLS_KEY` | None (HTTP mode) | `/etc/ssl/certs/s4.pem` |
| `S4_TLS_KEY` | Path to TLS private key (PEM) — enables HTTPS with `S4_TLS_CERT` | None (HTTP mode) | `/etc/ssl/private/s4-key.pem` |
| `RUST_LOG` | Log level and filter | `s4_api=debug,s4_server=info` | `info`, `s4_ee=debug` |

### Admin JWT Secret

`S4_JWT_SECRET` signs admin tokens, and the admin API trusts the role inside any token signed with
it, so it is as sensitive as the root password. The server refuses to start, with an error that
names the variable, when:

- `S4_JWT_SECRET` is shorter than 32 bytes. Anyone holding an admin token could guess a short
  secret offline and sign a SuperUser token with it.
- The node runs in cluster or gateway mode with IAM in use — `S4_ROOT_PASSWORD` set, or IAM users
  left from an earlier start — and `S4_JWT_SECRET` is not set. Each node would sign with its own
  random secret, and a token would work only on the node that issued it.

Without `S4_JWT_SECRET` a single node generates a random secret at every start, so admin sessions
end on restart. Generate the value once and keep it: a value generated anew at every start or on
every node behaves like no value at all.

### IAM Encryption Key

The server needs the secret of an IAM user's S3 credentials itself to check a request signature,
so it keeps the secret, encrypted with AES-256-GCM. The key comes from, in this order:

1. `S4_IAM_ENCRYPTION_KEY`;
2. a key derived from `S4_JWT_SECRET`, so an existing deployment needs no new variable;
3. a key a single node generates for itself and keeps in its data directory, when neither is set.
   The secrets are then not readable from the data files alone, but whoever copies the whole data
   directory can read them: set one of the variables above in production.

Every node of a cluster must use the same key: a node with another key answers the S3 requests of
the users whose secret it cannot read `503`, and the cluster health turns `critical` naming the
node. A key that is not 32 bytes in hex stops the start.

To replace the key, set the new one as `S4_IAM_ENCRYPTION_KEY` and the old one as
`S4_IAM_ENCRYPTION_KEY_PREVIOUS` on every node, and restart the nodes. Once every node is up with
the same key, the server encrypts every secret again with the new key by itself;
`s4_iam_records_by_key_id` shows how many users are left under each key, and the old key can be
removed once none is. Moving from the key derived from `S4_JWT_SECRET` to `S4_IAM_ENCRYPTION_KEY`
needs no `_PREVIOUS`: the derived key stays readable while `S4_JWT_SECRET` is set. Changing
`S4_JWT_SECRET` without `S4_IAM_ENCRYPTION_KEY` changes the derived key: set
`S4_IAM_ENCRYPTION_KEY` first, wait until no user is left under the derived key, then change the
JWT secret.

### Secrets from Files (`_FILE`)

Every credential above can be read from a file instead of the environment: append `_FILE` to
the variable name and give the path. This is the Docker and Kubernetes secrets convention: the
orchestrator mounts each secret as a file, so the value never shows up in `docker inspect`, in
the process environment or in a compose file kept in git.

| Variable | File variant |
|----------|--------------|
| `S4_ROOT_USERNAME` | `S4_ROOT_USERNAME_FILE` |
| `S4_ROOT_PASSWORD` | `S4_ROOT_PASSWORD_FILE` |
| `S4_ACCESS_KEY_ID` | `S4_ACCESS_KEY_ID_FILE` |
| `S4_SECRET_ACCESS_KEY` | `S4_SECRET_ACCESS_KEY_FILE` |
| `S4_JWT_SECRET` | `S4_JWT_SECRET_FILE` |
| `S4_IAM_ENCRYPTION_KEY` | `S4_IAM_ENCRYPTION_KEY_FILE` |
| `S4_IAM_ENCRYPTION_KEY_PREVIOUS` | `S4_IAM_ENCRYPTION_KEY_PREVIOUS_FILE` |

The Enterprise licence has its own file variable, `S4_LICENSE_FILE` (see
[Licensing](#licensing-enterprise-edition)).

The rules are the same for every variable:

- Trailing line breaks and a leading UTF-8 byte order mark are stripped from both forms, so
  `echo value > file` works and a secret gives the same value from a file and from a variable.
- An empty variable does not clash with its `_FILE` form, so `S4_ROOT_PASSWORD=${S4_ROOT_PASSWORD:-}`
  in a compose template can sit next to `S4_ROOT_PASSWORD_FILE`. On its own, an empty user name,
  root password or JWT secret counts as unset; empty S3 keys switch login with those keys off.
- The server refuses to start, naming the variable, when both `NAME` and `NAME_FILE` are set,
  or when the file cannot be read, is empty, is larger than 64 KiB or is not UTF-8 text. It
  never falls back to a default in those cases.

A Docker Compose example is in [Docker Deployment](../08-deployment/docker.md#credentials-from-docker-secrets).

## Disk Monitoring

A single monitor measures the filesystem used by volumes, metadata and internal files in
`single` and `cluster` mode. Those directories must share one filesystem. Gateway mode does not
run a local disk monitor. Disk states and measurement freshness appear in the protected
`GET /api/admin/node/health` response and Prometheus metrics.

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_DISK_WARN_RATIO` | Occupied share that enters `warn`; finite and strictly between `0.02` and `1` | `0.85` | `0.70` |
| `S4_DISK_RESERVE_RATIO` | Free share used to calculate the reserve; finite in `[0, 1)` | `0.05` | `0.05` |
| `S4_DISK_RESERVE_BYTES` | Minimum reserve, as a nonnegative integer number of bytes | `2147483648` | `12582912` |
| `S4_DISK_CHECK_INTERVAL_MS` | Positive integer milliseconds between capacity checks | `1000` | `200` |

The effective reserve is the larger of the byte limit and the free-share limit (rounded up),
capped at half the filesystem. The warning threshold must be below the occupied share at that
reserve. In a cluster, `S4_REBALANCE_MIN_FREE_RATIO` must exceed the effective reserved share;
for an EC pool, `S4_EC_SET_FULL_THRESHOLD` must precede its occupied boundary. Invalid values
stop startup with the variable name and reason. Known-size checks run before services start
and after every successful sample, including after a resize; an incompatible resize stops the
node with a configuration error. With an unknown size, these checks wait for a successful sample.

A small filesystem needs explicit thresholds. For a 96 MiB filesystem, for example:

```bash
export S4_DISK_WARN_RATIO=0.70
export S4_DISK_RESERVE_RATIO=0.05
export S4_DISK_RESERVE_BYTES=12582912
export S4_DISK_CHECK_INTERVAL_MS=200
# For a cluster:
export S4_REBALANCE_MIN_FREE_RATIO=0.20
# For an EC pool:
export S4_EC_SET_FULL_THRESHOLD=0.80
```

This leaves a 12 MiB reserve and places the `full` boundary at 87.5% used. The default 2 GiB
reserve would be capped at 48 MiB on this disk and conflict with the default warning threshold.
`S4_DISK_RESERVE_RATIO=0` with `S4_DISK_RESERVE_BYTES=0` disables space-based admission and
logs `Disk reserve is disabled` at startup; warning monitoring continues.

`full` begins below the reserve and clears only above 1.5 times the reserve. `warn` clears
below `S4_DISK_WARN_RATIO - 0.02`. A large release may go straight from `full` to `ok`.
Each transition is logged once. A failed measurement retains the last capacity and state,
its original timestamp and a stale indication. Before the first success, unknown numbers in
health are `null`; failure alone does not mean the disk is full. Health reads saved state and
performs no filesystem measurement. `node.status` remains membership status; a full local disk
adds the overall local status `degraded`.

In `single` and `cluster` modes, object writes and multipart uploads preserve this reserve and return HTTP `507`
with S3 code `InsufficientStorage` when their physical allocation cannot fit. Deletion and multipart
abort can use the reserve for metadata, but return `507` if even that allocation cannot fit. Logical
deletion does not immediately release bytes from append-only volumes; writes resume after physical
space is freed and a successful measurement clears the recovery boundary.

In a cluster, fresh disk announcements exclude full replicas from data writes; the remaining nodes
must still meet every write quorum. Otherwise disk refusals yield `507`, which may follow a partial
write on some replicas. Stale or missing announcements do not block attempts, and receiver admission
remains authoritative. Cleanup may use the reserve; full nodes remain alive and continue serving reads.
Keep operating-system free-space alerts and leave room for metadata and compaction. Compaction
admission and poisoned-index recovery are not yet connected.
A missing first measurement does not itself refuse writes, so reserve guarantees require a successful
capacity sample.

## Lifecycle Policies

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_LIFECYCLE_ENABLED` | Enable the lifecycle policy worker | `true` | `false` |
| `S4_LIFECYCLE_INTERVAL_HOURS` | Lifecycle evaluation interval, in hours | `24` | `1`, `6`, `168` |
| `S4_LIFECYCLE_INTERVAL_SECS` | The same interval in seconds; when set, `S4_LIFECYCLE_INTERVAL_HOURS` is not read | — | `600` |
| `S4_LIFECYCLE_DAYS_AHEAD` | *Dev and testing only.* Evaluates lifecycle rules as if this many more days had passed, so that objects expire early; at most 36500, a larger value is taken as 36500. The node warns at start when it is set | `0` | `1` |
| `S4_LIFECYCLE_DRY_RUN` | Log what would be deleted without deleting it | `false` | `true` |

## Volume Compaction

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_COMPACTION_ENABLED` | Enable the volume compaction worker | `true` | `false` |
| `S4_COMPACTION_INTERVAL_HOURS` | Compaction check interval, in hours | `1` | `6`, `12`, `24` |
| `S4_COMPACTION_THRESHOLD` | Minimum fragmentation ratio that triggers compaction | `0.3` | `0.1`–`0.9` |
| `S4_COMPACTION_DRY_RUN` | Analyze without compacting | `false` | `true` |
| `S4_COMPACTION_FULL_TIME` | Daily full compaction time, `HH:MM` local | `02:00` | `03:30`, `""` to disable |
| `S4_MULTIPART_UPLOAD_TTL_HOURS` | TTL for abandoned multipart sessions, in hours | `24` | `1`, `48` |
| `S4_COMPACTION_MULTIPART_TTL_SECS` | *Dev and testing only.* Overrides the multipart TTL for the compactor, in seconds | None | `1`, `60` |

## S3 Select and Metrics

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_SELECT_ENABLED` | Enable the S3 Select SQL engine | `true` | `false` |
| `S4_SELECT_MAX_MEMORY` | Per-query memory limit | `256MB` | `512MB`, `1GB` |
| `S4_SELECT_TIMEOUT` | SQL query timeout, in seconds | `60` | `120` |
| `S4_METRICS_ENABLED` | Serve Prometheus metrics | `true` | `false` |

## Federation (Cluster Mode)

See [Clustering](../08-deployment/clustering.md) for how these fit together.

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_MODE` | Operating mode: `single`, `cluster`, `gateway` | `single` | `cluster` |
| `S4_CLUSTER_MIGRATION_CONCURRENCY` | Single-mode records copied to their cluster replicas at once during [migration](../08-deployment/clustering.md#moving-from-single-mode). Must be positive | `4` | `2` |
| `S4_CLUSTER_NAME` | Cluster name, for network isolation | `default` | `production` |
| `S4_NODE_ID` | Human-readable node name (the internal UUID is generated) | Auto | `node-1` |
| `S4_EXPECTED_NODE_IDENTITY` | Cluster identity (UUID) this data directory must belong to. Node replacement tool, not an everyday setting — see [Erasure Coding → Replacing a node](../04-features/erasure-coding.md#replacing-a-node) | unset | `0d3bb4d8-876d-4b6a-a27f-49a69d11d3ae` |
| `S4_NODE_IDENTITY_CONFLICT_CHECK` | Refuse to start when a live pool member already answers for this node's identity. The check asks every address in `S4_POOL_NODES` before joining gossip; an address that does not answer proves nothing and never refuses the start | `true` | `false` |
| `S4_NODE_GRPC_ADDR` | gRPC address for inter-node communication | — | `10.0.1.1:9100` |
| `S4_NODE_HTTP_ADDR` | HTTP address advertised to other nodes | — | `10.0.1.1:9000` |
| `S4_SEEDS` | Comma-separated seed node gRPC addresses (required in cluster and gateway mode) | — | `10.0.1.1:9100,10.0.1.2:9100` |
| `S4_POOL_NAME` | Pool this node belongs to (required in cluster mode) | — | `pool-1` |
| `S4_POOL_NODES` | Pool members, `id:addr,id:addr,…` (required in cluster mode) | — | `node-1:10.0.1.1:9100,…` |
| `S4_POOL_TYPE` | Pool storage type: `standard` or `ec` | `standard` | `ec` |
| `S4_REPLICATION_FACTOR` | Replication factor N | `3` | `3` |
| `S4_WRITE_QUORUM` | Write quorum W | `2` | `2` |
| `S4_READ_QUORUM` | Read quorum R | `2` | `2` |
| `S4_BUCKET_METADATA_REPLICATION_FACTOR` | Replicas of each bucket's existence record and settings. Unset, the pool derives it from the failures it survives: as many as its data in a replicated pool, `2f + 1` in an erasure-coded one (5 for RS 4+2 on six nodes). A value below the derived one or above the pool's nodes stops the node from starting; a higher one is reached by the same move as the derived one, and a lower one later is refused. Must be the same on every node of the pool, or the move waits and the nodes log why. See [Federation → Buckets](../04-features/federation.md#buckets) | derived | `6` |
| `S4_GC_GRACE_DAYS` | How long a tombstone of a replicated pool is kept at least, in days. It must be longer than `S4_MAX_REJOIN_DOWNTIME_DAYS` plus `S4_ANTI_ENTROPY_INTERVAL_SECS` times the other nodes of the pool plus 60.5 seconds (the replica write timeout and the tolerated clock skew), or the node does not start. The safety-margin calculation is checked for overflow; an overflow also refuses startup | `7` | `7` |
| `S4_GC_GRACE_SECS` | The same grace period in seconds; when set, `S4_GC_GRACE_DAYS` is not read | — | `86400` |
| `S4_TOMBSTONE_GC_INTERVAL_SECS` | Seconds between two passes of tombstone GC. A pass removes each tombstone older than the grace period that every other replica of its key has had, as the node's completed anti-entropy rounds show, with one write to disk per page of tombstones. Only full rounds advance the frontier, to their start minus 60.5 seconds; after a restart every other owner needs a new full round. Must be above 0 | `21600` | `3600` |
| `S4_MAX_REJOIN_DOWNTIME_DAYS` | Maximum offline days before a returning node must rebuild before it serves erasure-coded reads. Also bounds the tombstone GC grace period. See [Erasure Coding → Coming back to the pool](../04-features/erasure-coding.md#coming-back-to-the-pool) | `3` | `3` |
| `S4_ANTI_ENTROPY_INTERVAL_SECS` | Seconds between two anti-entropy rounds of a node of a replicated pool. Each round compares the node with one peer, the peers taken in turn, and brings every key the two hold in different versions to its newest version. A live node below protocol 8 skips rounds; a live peer whose protocol is unknown retains its turn. Must be above 0 on a node that runs rounds; not checked on one with rounds switched off | `600` | `300` |
| `S4_ANTI_ENTROPY_MAX_KEYS_PER_ROUND` | Most divergent keys one anti-entropy round settles; the next round with the same peer goes on from where this one stopped. Must be above 0 on a node that runs rounds | `1000` | `5000` |
| `S4_ANTI_ENTROPY_ENABLED` | `false` stops the node from starting anti-entropy rounds; it still answers the rounds of its peers, but its own repair frontier and tombstone GC cannot advance. Set it on every node to stop anti-entropy in the whole pool. Accepts `true`, `1`, `yes`, `on` and `false`, `0`, `no`, `off` in any case; any other value stops the node from starting, with an error that names the variable | `true` | `false` |
| `S4_REBALANCE_MAX_BYTES_PER_SEC` | Bytes of copies a node sends per second, at most, while a grown pool moves its keys to the new nodes. Must be above 0 | `67108864` | `33554432` |
| `S4_REBALANCE_MAX_KEYS_PER_SEC` | Keys a node brings to the new nodes per second, at most, while a grown pool moves them. Must be above 0 | `500` | `200` |
| `S4_REBALANCE_CONCURRENT_RANGES` | Ranges of the ring a node moves to the new nodes at the same time. Must be above 0 | `2` | `4` |
| `S4_REBALANCE_MIN_FREE_RATIO` | Share of its disk a new node keeps free. A pool's growth does not move keys until every new node has room for its share of the pool with this share left over, and a node that falls below it receives nothing until it has room again; the node log names which node is short. At least 0 and below 1 | `0.10` | `0.2` |
| `S4_SCRUBBER_FULL_SCAN_DAYS` | Full CRC32 scrub cycle, in days | `30` | `30` |
| `S4_SCRUBBER_START_DELAY_SECS` | How long the scrubber waits after start before its first cycle. Healing a damaged blob means fetching a healthy copy from a peer, and a node that has just started has not finished hearing about its peers | `30` | `30` |
| `S4_SCRUBBER_UNHEALED_RETRY_SECS` | How soon the scrubber runs again after a cycle that found damage it could not heal. A cycle that healed everything waits the full scan period | `300` | `300` |
| `S4_HINT_TTL_HOURS` | How long a hint for a replica that missed a write is kept, in hours. After that anti-entropy brings the replica up to date; `0` keeps no hints | `3` | `3` |
| `S4_IAM_LEASE_SECS` | How long a node grants the lease of IAM changes for, in seconds: one change of users, keys or root's sessions at a time across the cluster. A node that stalls or is cut off in the middle of a change frees the lease after this long. Values below 1 count as 1. Set the same value on every node | `5` | `5` |
| `S4_IAM_LEASE_WAIT_SECS` | How long a change of IAM waits while another change holds the lease, in seconds; after that it answers `503` with `Retry-After` | `10` | `30` |
| `S4_IAM_MAX_STALENESS_SECS` | How long a cluster node keeps checking the logins, admin sessions and S3 keys of IAM users after most nodes of the cluster last agreed with its copy of them, in seconds; after that it answers them `503` with `Retry-After` until they agree again. `0` keeps it checking them however long it is cut off. Root and the S3 credentials of the environment are not affected | `30` | `10` |

## Erasure Coding (Enterprise Edition)

Only meaningful on an erasure-coded pool (`S4_POOL_TYPE=ec`). See
[Erasure Coding](../04-features/erasure-coding.md).

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_EC_NODE_TOPOLOGY` | Failure-domain labels by pool-node name: `node:zone=...,rack=...,host=...,disk_group=...;...`. Once a set's layout is recorded, a label change no longer moves its slots. Keep it identical on every node, and do not change it while the pool still has nodes of an older release, see [Slot layouts are recorded](../04-features/erasure-coding.md#slot-layouts-are-recorded-labels-do-not-move-them) | unset | `node-1:zone=z1,rack=r1,host=h1,disk_group=d1` |
| `S4_EC_TOPOLOGY_POLICY` | `strict` refuses to start on partial labels; `warn` starts with degraded topology health | `strict` | `warn` |
| `S4_EC_LRC_GROUP_DOMAIN` | Failure-domain level the members of an LRC local group are spread over: `off`, `rack`, `zone`, `host`. Applies to LRC sets added after it is set, which are laid out so that every group is in distinct domains; `S4_EC_TOPOLOGY_POLICY` decides whether nodes that cannot meet that are refused (`strict`) or give a degraded set (`warn`). Existing sets keep their layout. An unknown value stops startup. See [LRC group level](../04-features/erasure-coding.md#lrc-group-level) | `off` | `rack` |
| `S4_EC_CODEC_ENGINE` | Codec engine: `auto`, `isal`, `pure`. `auto` uses ISA-L when it was built in and the CPU supports it. `isal` refuses to start when it cannot be provided. Both engines produce identical bytes | `auto` | `isal` |
| `S4_EC_TIERING_ENABLED` | Auto-tiering gate | `false` | `true` |
| `S4_EC_TIERING_DEFER_NEW_WRITES` | Keep new writes on RF=3 and let auto-tiering encode them once cold (requires `S4_EC_TIERING_ENABLED=true`) | `false` | `true` |
| `S4_EC_TIERING_PROMOTE_AFTER_READS` | Reads within the window that bring an object back to RF=3; `0` disables automatic reverse tiering | `0` | `5` |
| `S4_EC_PROMOTED_GC_GRACE_SECS` | How long a promoted object's shards are kept after readers move to its RF=3 copy | `3600` | `7200` |
| `S4_EC_TOMBSTONE_GC_WORKER_ENABLED` | Whether this node releases the shards of deleted objects on a schedule. Off leaves the shards of every deleted erasure-coded object on disk until an operator runs the sweep by hand | `true` | `false` |
| `S4_EC_TOMBSTONE_GC_WORKER_INTERVAL_SECS` | How often that sweep runs. Nothing waits on it — the object is already gone to every client — so it is deliberately slower than the anti-entropy tick | `300` | `60` |
| `S4_EC_TOMBSTONE_GC_SCAN_BUDGET` | Manifests one sweep walks before it stops and leaves the rest to the next cycle. The sweep looks for deleted objects among every manifest the node holds, so its cost is the walk, not the findings; a budget makes each cycle a fixed slice and successive cycles cover the keyspace. A full round takes `manifests / budget` cycles, which at the defaults is hours against a 7-day delete grace | `10000` | `50000` |
| `S4_EC_TOMBSTONE_RETIRE_GRACE_SECS` | Extra grace after `S4_EC_GC_GRACE_SECS` before a tombstone is removed from every metadata node of the pool at once. It gives each shard owner a sweep of its own in which to release its shards; an owner that has not swept by then keeps shards no manifest names, which the orphan sweep collects instead | `3600` | `7200` |
| `S4_EC_MULTI_SET_ENABLED` | Allow more than one erasure set in a pool. With it off, every new object goes to the pool's default set and behaviour is identical to EC v1 | `false` | `true` |
| `S4_EC_PLACEMENT_STRATEGY` | How a new object picks its erasure set: `round_robin` or `free_space`. Only meaningful with `S4_EC_MULTI_SET_ENABLED=true` | `round_robin` | `free_space` |
| `S4_EC_SET_FULL_THRESHOLD` | With multi-set placement enabled, used-space ratio at which a set stops accepting new EC placement. A successful RF=3 write still returns `200`; subsequent encoding requires space and enabled auto-tiering. See [capacity and replicated fallback](../04-features/erasure-coding.md#planning-capacity) | `0.9` | `0.85` |
| `S4_EC_CAPACITY_MAX_AGE_SECS` | How old a node capacity report may be before placement stops believing it. Past this age the set counts as unmeasured and `free_space` places as `round_robin` does | `300` | `120` |
| `S4_EC_SET_REFRESH_SECS` | How often a node re-reads the pool's erasure-set list. An operator adds a set on one node; this is the worst-case lag before the others serve its objects. Also the tick on which a node refreshes its own presence record, which is what the downtime above is measured against | `30` | `10` |
| `S4_EC_LONG_OFFLINE_REJOIN_POLICY` | What a node that was away longer than `S4_MAX_REJOIN_DOWNTIME_DAYS` may do: `needs_bootstrap` refuses erasure-coded reads until its shards are rebuilt, `require_admin_approval` waits for an explicit operator approval | `needs_bootstrap` | `require_admin_approval` |
| `S4_EC_REJOIN_GATE_ENABLED` | Whether a node held back by the rejoin verdict actually stops serving erasure-coded reads. With it off the verdict is still reached and still reported in pool health and metrics, and nothing is refused | `true` | `false` |
| `S4_EC_MINIMAL_READ_ENABLED` | Whether a read that serves bytes pulls only the `k` data shards it assembles from, instead of every shard of the chunk. On: a healthy `GET` moves `k/n` of what it used to and a short range costs one shard rather than a whole chunk. Off: the EC v1 read, which fetches and verifies all `n` on every read. Per node and reversible at any moment — nothing on disk depends on it, so a pool may run with it set either way on any of its nodes. Finding corruption in a parity shard belongs to the scrubber either way, see [Reading only what is needed](../04-features/erasure-coding.md#reading-only-what-is-needed) | `true` | `false` |
| `S4_EC_SCRUB_MEDIA_FAILURE_RATIO` | Share of one scrub pass that may fail on the medium — a detached volume, an exhausted descriptor table, an index that stopped answering — before the pass stops and reports the disk as suspect instead of judging shards one by one. Such reads condemn nothing: the shard stays with its owner, uncounted as corruption and unrepaired, and the next pass asks again. Only bytes that were read and found to differ from their recorded hash are corruption | `0.25` | `0.5` |
| `S4_EC_SMALL_PLACEMENT_NEGATIVE_TTL_SECS` | How long a node remembers that an object has no replicated-small placement record. Every object the hot path still holds answers "no EC manifest", so without this memory each of their reads would pay a quorum `HEAD` and a placement resolve that can only miss. `0` turns the memory off and restores a resolve per read | `60` | `300` |
| `S4_EC_PACKED_SEGMENTS_ENABLED` | Gather objects below `S4_EC_MIN_OBJECT_SIZE` into large segments and erasure code the segment, instead of keeping each object at RF=3. Off by default: existing segments need the unpacker before the feature can be switched back off | `false` | `true` |
| `S4_EC_PACKED_SEGMENT_TARGET_BYTES` | Size a segment grows to before it is sealed and encoded. Allowed range is eight times `S4_EC_MIN_OBJECT_SIZE` up to 256 MiB | `67108864` | `134217728` |
| `S4_EC_PACKED_SEGMENT_MAX_AGE_SECS` | How long a segment waits for more objects before it is sealed anyway. Bounds how long the first object in a segment stays at RF=3 cost | `300` | `900` |
| `S4_EC_PACKED_SEGMENT_MAX_OBJECTS` | Upper bound on the objects in one segment. Bounds the segment index, the repack cost and the atomic layout switch | `4096` | `2048` |
| `S4_EC_PACKED_SEGMENT_MAX_OPEN` | Segments kept open per erasure set. Appends inside one segment are serialized, so this is how wide small-object writes run in parallel | `4` | `8` |
| `S4_EC_PACKED_SEGMENT_REPACK_DEAD_RATIO` | Fraction of a segment that must belong to deleted objects before it is repacked. Below it a repack reads and re-encodes more than it gives back | `0.5` | `0.6` |
| `S4_EC_PACKED_SEGMENT_REPACK_MIN_DEAD_BYTES` | Dead space a segment must hold before a repack is worth an encode at all. Stops a small, highly fragmented segment from costing more work than it returns | `8388608` | `33554432` |
| `S4_EC_PACKED_SEGMENT_RETIRE_GRACE_SECS` | How long a repacked segment is kept intact after its objects move to their replacement, so that reads which started before the switch finish on it. The shards themselves then wait out `S4_EC_GC_GRACE_SECS` as any tombstoned object's do | `3600` | `7200` |

With packing on, a small object is placed in a segment at write time and its bytes stay on their RF=3
replicas until the segment is sealed and erasure coded. Durability is therefore never lower than it
would be without packing, and reads are unaffected. Once the segment is encoded and every object in
it has been read back out of EC, the RF=3 copies are released and the space saving is realised.

Deleting an object inside an encoded segment does not free its bytes: they sit inside a container
that was encoded as a whole. The space comes back through repacking — a background pass that moves a
fragmented segment's surviving objects into a fresh segment and retires the old one — and the two
thresholds above decide when that work is worth doing. A segment holding an object under Object Lock
is not repacked until the hold expires; the wait is visible as
`s4_ec_packed_repack_blocked_total` rather than reported as an error.


Each node measures the filesystem holding its data directory and broadcasts the result with its
gossip metadata, on the metadata interval. A node that cannot measure its filesystem reports
nothing rather than reporting itself as full: `free_space` then spreads objects evenly instead of
refusing to place them.

## Licensing (Enterprise Edition)

| Variable | Description | Default | Example |
|----------|-------------|---------|---------|
| `S4_LICENSE_KEY` | Enterprise license key string | None (runs as CE) | `eyJ…` |
| `S4_LICENSE_FILE` | Path to a file holding the license key | None | `/etc/s4/license.key` |

## Size Format

Variables that take a size — `S4_MAX_UPLOAD_SIZE`, `S4_SELECT_MAX_MEMORY` — accept
human-readable suffixes:

- `GB` or `G` — gigabytes
- `MB` or `M` — megabytes
- `KB` or `K` — kilobytes
- No suffix — bytes

Examples: `5GB`, `100MB`, `1024KB`, `5368709120`

## Example: Development Setup

```bash
export S4_ACCESS_KEY_ID=myaccesskey
export S4_SECRET_ACCESS_KEY=mysecretkey
export S4_DATA_DIR=/tmp/s4-data

./target/release/s4-server
```

## Example: Production Setup

```bash
export S4_BIND=0.0.0.0:9000
export S4_DATA_DIR=/var/lib/s4
export S4_ROOT_PASSWORD=your-strong-password
export S4_JWT_SECRET_FILE=/etc/s4/jwt_secret  # created once: openssl rand -hex 32 > /etc/s4/jwt_secret
export S4_TLS_CERT=/etc/ssl/certs/s4.pem
export S4_TLS_KEY=/etc/ssl/private/s4-key.pem
export S4_MAX_UPLOAD_SIZE=10GB

./target/release/s4-server
```

## Optional Configuration File

You can also use a `config.toml` file:

```toml
[server]
bind = "0.0.0.0:9000"

[storage]
data_path = "/var/lib/s4/volumes"
metadata_path = "/var/lib/s4/metadata_db"

[tuning]
volume_size_mb = 1024    # 1GB — maximum size of each append-only volume file
strict_sync = true       # fsync after every write
```
