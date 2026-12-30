# Private networks with etcd

This experimental mode runs storage nodes against an external etcd v3 cluster.
It needs no Inner Ring, chain RPC endpoint, blocks, contracts, GAS or notary.
Storage nodes still use their wallets to sign NeoFS messages. Object payloads
remain on ordinary storage shards. Clients use the existing NeoFS gRPC API.

## Choose the trust model first

Use this mode only for a new network where **all storage node operators are
trusted to administer the network**. Every storage node can write the entire
catalog. Direct writes with an etcd client certificate bypass the NeoFS API,
including its ownership checks. Enable client certificate verification on the
servers and give each node a separate certificate with read and write access
only to the network prefix `/neofs/v1/<magic>/`. Keep these credentials off
clients and S3 gateways. If using the private Console, provision a separate
identity for its catalog and network administration operations.

Use an odd number of etcd members on separate hosts. Three members tolerate
one outage. Keep clocks synchronized. Loss of quorum prevents new catalog
commits and can interrupt object access that requires ACL or placement reads.
A timeout can leave the result of a write uncertain. Read back the affected
record and revision before retrying.

## Configure a fresh node

Start with a storage node configuration, remove `fschain` and `metadata`, and
add the following section. Preserve the node wallet, advertised addresses,
gRPC endpoints and storage settings. Give each node a unique wallet and
fresh persistent state and shard directories.

```yaml
control_plane:
  endpoints:
    - https://catalog1.example.org:2379
    - https://catalog2.example.org:2379
    - https://catalog3.example.org:2379
  ca: /etc/neofs/etcd/ca.crt
  cert: /etc/neofs/etcd/node.crt
  key: /etc/neofs/etcd/node.key
  magic: 42
  epoch_duration: 1h
  cleanup_threshold: 3
  object_grace_period: 60s
  max_object_size: 8388608
  tombstone_lifetime: 604800
  max_request_bytes: 1572864
```

For a disposable local test, omit all three TLS paths and use
`endpoints: ["http://127.0.0.1:2379"]`. Plain HTTP requires a loopback IP.
Use a unique, nonzero network magic. The first node establishes the parameters.
All nodes must agree on magic, whole-second epoch duration, cleanup
threshold, maximum object size in bytes and tombstone lifetime in seconds.
Restart to change endpoints.

A joining node becomes selectable at the next epoch. On a network with no
containers, a new node makes the next tick due within five seconds. Joins
in that window share a tick. Once a container exists, new candidates wait for
the scheduled boundary. Any storage node may advance the shared clock.
One etcd transaction wins. After extended downtime the clock advances one
epoch to give survivors a chance to heartbeat.

Registrations, removals and state changes publish a new netmap version.
An ordinary heartbeat reuses the current version. The catalog retains the
current map and ten preceding versions. The default `cleanup_threshold`
is three. A candidate last seen at epoch 8 survives epoch 11 and expires
at epoch 12. Set the threshold to zero to disable stale-candidate cleanup.
NetworkInfo reports a one-second unit for SDK epoch calculations.

## Object reads and policy changes

The node uses the same default cache lifetimes as the upstream node.
These settings are local to each storage node. Restart the node after changes.

| `control_plane` setting | Default | Effect |
|---|---|---|
| `cache_ttl` | `15s` | Reuse a confirmed container and eACL revision for object requests. |
| `quota_ttl` | `10m` | Reuse confirmed quota data for the same container and owner. |
| `object_grace_period` | `60s` | Bound both caches and permit follower reads during a quorum outage. |
| `max_request_bytes` | `1572864` | The etcd servers' `--max-request-bytes`; bounds the [netmap size](#netmap-size). |

A container, eACL or deletion change invalidates cached policies as soon as the
node sees its revision. Writes elsewhere in etcd, such as usage reports or user
logins, leave them cached. The node learns which is which from a watch of those
keys. While that watch is down, compacted or behind, any newer revision
invalidates, so a broken watch costs reads and never freshness. That requires a
server which delivers every event: **use etcd 3.4.36, 3.5.18, 3.6 or newer on
every member.** Older releases misorder progress notifications or lose watch
events around compaction, which can leave a revoked eACL cached.

Any policy change invalidates all cached policies of the node, not only those of
the changed container. Cached quota limits are still invalidated by every newer
revision. A second watch covers usage reports, the owner index and quota
limits: summed usage is rebuilt only when one of those or the netmap changes.

The node checks the catalog at least once a second during normal epoch polling.
Confirmation of an unchanged revision renews its lifetime. Catalog mutations
still require quorum. NetworkInfo reports the locally applied epoch and map.

**A change on another node can take time to reach this node.** A previously
allowed object operation may succeed after a policy change, or a new quota
may take effect late. For fresh authorization on each new request, set
`object_grace_period: 0s` and omit both TTLs. This disables follower reads
and defaults both TTLs to zero. Explicit positive TTLs enable caching even
with follower reads disabled. Concurrent requests can share a quorum check
when they arrive before the node sends it.

With a positive grace period, cached reads are bounded by the shorter of
their TTL and the grace period. After a transient quorum failure a reachable
follower can supply metadata for the rest of the grace period. Its catalog
identity must match and its revision must be at least the last one observed
by the node. Only a successful quorum read refreshes the window. A cached
absence or a follower response alone cannot authorize garbage collection.

## Remove a node

Check that the remaining nodes can satisfy the placement policies and that
objects have sufficient copies before retiring a node. Use the private
Console to decommission its public key. The Console removes the candidate
and writes `network/blocked/<hex>` under the network prefix in the same
transaction. The suffix is the lowercase hex of the compressed public key.
The marker prevents registration and heartbeat updates even after restart.
The published map changes at the next epoch.

Stop the retired node and revoke its etcd access. The marker alone cannot
prevent a process with catalog write permission from changing the catalog.
Decommissioning does not erase the node's local data.

## Storage quotas

The private Console can set user and container limits in bytes. Storage nodes
charge all uploads to the container owner, including uploads by another user.
They count physical storage across the current netmap, including replicas and
erasure-coded fragments. The smaller remaining allowance applies independently
to each limit. Crossing a soft limit logs a warning. Exceeding a hard limit
rejects the upload with `QuotaExceeded`. The per-object size limit still applies.

The catalog stores both limits in a JSON object such as
`{"soft":8000000,"hard":10000000}` under `quotas/users/<ownerID>` or
`quotas/containers/<cid>` relative to the network prefix. IDs use their standard
NeoFS text encoding. A missing record means unlimited storage. A zero value
disables that particular limit. Deleting a container removes its quota.

Each participating storage node checks its usage every five seconds and keeps
its report under a 20-second etcd lease. It writes the report only when usage
changed and otherwise just renews the lease. An empty report explicitly
records zero usage.

A small change can stay unpublished for up to five minutes. With N nodes in
the network map, each node holds back at most 1/2N of the bytes left before
the next soft or hard limit, so all nodes together hide at most half of the
bytes that were left one reporting interval ago. Without a quota on the container or its owner only the five minute bound
applies, so usage shown elsewhere can lag by that much. Exceeding a limit
takes uploads of more than half of the remaining bytes within one interval,
or a failure to publish.

The node checks each chunk against the remaining physical bytes locally.
A newer observed revision invalidates cached limits.
With the defaults, the 60-second grace period bounds quota reuse during
an outage. In strict mode a new PUT confirms its access policy against
quorum first. An upload in progress can share a quota refresh for up to
five seconds at the same revision, independently of how often nodes report.

Quota checks do not reserve capacity. Reports lag writes, so concurrent
uploads can temporarily exceed a hard limit.
If accounting is unavailable, the node logs a warning and continues the
upload, as on the original backend. Missing, expired or unreadable reports
can therefore allow overages. Enforcement resumes when complete reports
are available. The node still checks ownership, eACLs and placement. A
known hard-limit violation is rejected before the chunk goes to storage.
Monitor quota warnings and the leases on `usage/<hex>/current`.

## Production etcd settings

The catalog must stay small and fast. Run the cluster with at least:

```sh
etcd --auto-compaction-mode=periodic --auto-compaction-retention=5m \
  --quota-backend-bytes=8589934592 ...
```

* **Compaction.** etcd keeps every old value until compaction and turns
  read-only when its backend quota is full. Keep five minutes of history. One
  hour is reasonable only with headroom-gated usage reporting, where nodes
  postpone reports that cannot affect a quota, and measured growth that stays
  well inside the quota. Storage nodes restart their watches after compaction.
* **Quota.** 8 GiB instead of the 2 GiB default.
* **Defragmentation.** Compaction frees pages inside the file only. Defragment
  one member at a time, waiting for it to be healthy again, and the leader
  last. A member does not serve requests while it defragments.
* **Disks.** Give each member a dedicated NVMe device.
* **Placement.** Keep the quorum inside one region, on separate failure
  domains. Never stretch it over a WAN: with a positive `object_grace_period`,
  an object read waits only 750 ms for quorum before falling back to a follower.
* **Alerts.** Alert when `etcd_mvcc_db_total_size_in_bytes` exceeds 60% of
  `etcd_server_quota_backend_bytes`, and when the 99th percentile of
  `etcd_disk_wal_fsync_duration_seconds` exceeds 10 ms. Also watch for leader
  changes.

### Netmap size

The whole netmap is one value, published in one transaction, so it must fit in
the etcd request limit (`--max-request-bytes`, 1.5 MiB by default). Storage
nodes warn when the projected transaction exceeds 60% of the limit. Above 80%
they refuse new candidates and larger node attributes. Should a map grow that
far anyway, epochs keep advancing, removals and state changes are still
published, and additions and larger attributes stay pending until they fit. If
you change the etcd flag, set `control_plane.max_request_bytes` to the same
value on every node.

Above 80%, a node which expired, for example during a long outage, counts as
new: its registration is refused and a starting node exits with a bootstrap
error. To recover, remove other nodes or shorten their attributes, or raise the
etcd limit and `max_request_bytes`, then start the node again.

## Container names

New containers may name a domain of one label, or two as in
`<bucket>.<namespace>`, plus a single-label zone. A label is 1 to 63 ASCII
letters, digits or inner hyphens. Other names, including S3 bucket names with
underscores or several dots, are rejected. Existing containers are unaffected.

## Compatibility and recovery

* Direct ECDSA owners, supported session tokens, container domains, eACLs,
  object placement and replication use the usual NeoFS API. Bucket names
  are unique within the catalog. Clients can narrow an all-owners container
  list with the gRPC metadata key `neofs-container-domain`. Always check the
  returned descriptor because older servers ignore the filter.
* Contract witnesses, NNS identities, payment and balance services, reputation,
  chain metadata and Inner Ring administration are unavailable.
* Use a fresh signed container revision to restore an earlier eACL. A legacy
  payload-only signature can retry the current table but cannot restore a
  superseded table. Deleting a container permanently retires its ID.
* Back up etcd together with node state and shards. Test restores offline.
  Monitor backend size and request limits. Deletion markers are retained indefinitely.
  Compaction of etcd history alone cannot reclaim these keys.
* The node records the catalog identity on first startup. Do not reset it,
  attach existing shards to a new network, or point running nodes at restored
  snapshots. A stale snapshot can lack current ACLs and containers. Stop the
  entire network before coordinated recovery.
* There is no chain importer or reverse migration. Keep the old deployment
  isolated with its original data and configuration for rollback. Switching
  traffic back will omit any writes made only to the new network.

## Run integration tests

Run these commands from the repository root against a disposable local etcd.
The tests use temporary namespaces and start a separate three-member cluster
for the quorum test. The two storage node processes use temporary wallets and
shards. Without the environment variables the integration cases skip. The
`pkg/controlplane` tests fail instead when `CI` or `NEOFS_TEST_REQUIRE_ETCD` is
set.

```sh
export NEOFS_TEST_ETCD=http://127.0.0.1:2379
go test -count=1 -run 'TestDecommissionedPeer|Quota' ./pkg/controlplane ./pkg/services/object/put
export NEOFS_TEST_ETCD_BIN="$(command -v etcd)"
go build -race -o "$PWD/bin/neofs-node-race" ./cmd/neofs-node
NEOFS_TEST_NODE="$PWD/bin/neofs-node-race" go test -race -count=1 ./pkg/controlplane ./internal/chainlesstest
```
