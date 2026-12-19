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
  max_object_size: 8388608
  tombstone_lifetime: 604800
```

For a disposable local test, omit all three TLS paths and use
`endpoints: ["http://127.0.0.1:2379"]`. Plain HTTP requires a loopback IP.
Use a unique, nonzero network magic. The first node establishes the parameters.
All nodes must agree on magic, whole-second epoch duration, maximum object
size in bytes and tombstone lifetime in seconds. Restart to change endpoints.

A joining node becomes selectable at the next epoch. Use a shorter interval
such as `10s` for local tests. Each node can advance the shared clock. An etcd
transaction publishes one immutable netmap per epoch with version equal to
the epoch. Candidates expire after three epochs without a heartbeat.
NetworkInfo reports a one-second unit for SDK epoch calculations.

## Object access during a catalog outage

By default, the node requires a quorum for current container and eACL
lookups. It retries stalled read-only transactions within their original
deadline. The network information RPC reports the epoch applied locally
by the storage node. Catalog mutations still require quorum.

On a trusted network that can tolerate delayed policy changes, set
`control_plane.object_grace_period` to a positive duration such as `60s`
on each storage node. Omit the setting or set it to `0s` for strict reads.
Restart the node to change it.

During that window a node can serve objects using a reachable etcd
member's locally applied state after a transient quorum read failure.
The catalog identity must match. The member must have applied at least
the revision already observed by this node. Only a successful quorum read
refreshes the window. An isolated node cannot extend it by continuing to
read its local member. An absent container on a follower cannot authorize
garbage collection. A configured quota still requires live accounting.

**Policy changes can take up to the grace period to reach an isolated
node.** This includes revocation, container deletion, ownership changes
and newly imposed quotas. Previously permitted reads, uploads and object
deletes might still succeed during that time. Keep the default if immediate
revocation is required. The setting does not help when all etcd endpoints
are unreachable or when placement cannot be satisfied.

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

Each participating storage node publishes a usage report every five seconds
with a 20-second etcd lease. An empty report explicitly records zero usage.
Reports lag writes, so concurrent uploads can temporarily exceed a hard limit.
When any limit applies, an empty netmap or a missing, expired or corrupt report
from any current member prevents uploads until accounting recovers. Check
the active netmap, the node's `publish storage usage` warnings and the lease on
`usage/<hex>/current`. With both quotas disabled, uploads skip report reads
but still need a catalog member to confirm the limits.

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
  Monitor backend size and request limits. The full netmap must fit in one
  etcd transaction. Map history and deletion markers are retained indefinitely.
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
shards. Without the environment variables the integration cases skip.

```sh
export NEOFS_TEST_ETCD=http://127.0.0.1:2379
go test -count=1 -run 'TestDecommissionedPeer|Quota' ./pkg/controlplane ./pkg/services/object/put
export NEOFS_TEST_ETCD_BIN="$(command -v etcd)"
go build -race -o "$PWD/bin/neofs-node-race" ./cmd/neofs-node
NEOFS_TEST_NODE="$PWD/bin/neofs-node-race" go test -race -count=1 ./pkg/controlplane ./internal/chainlesstest
```
