# Private networks with etcd

This experimental mode runs storage nodes against an external etcd v3 cluster.
It needs no Inner Ring, chain RPC endpoint, blocks, contracts, GAS or notary.
Storage nodes still use their wallets to sign NeoFS messages. Object payloads
remain on ordinary storage shards. Clients use the existing NeoFS gRPC API.

## Choose the trust model first

Use this mode only for a new network where **all storage node operators are
trusted to administer the network**. Every storage node can write the entire
catalog. Direct writes with an etcd client certificate bypass the NeoFS API,
including its ownership checks. Restrict etcd connectivity to storage nodes,
enable client certificate verification on the servers and give each node a
separate certificate with read and write access only to the network prefix
`/neofs/v1/<magic>/`. Keep these credentials off clients and gateways.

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

## Compatibility and recovery

* Direct ECDSA owners, supported session tokens, container domains, eACLs,
  object placement and replication use the usual NeoFS API. Bucket names
  are unique within the catalog. Clients can narrow an all-owners container
  list with the gRPC metadata key `neofs-container-domain`. Always check the
  returned descriptor because older servers ignore the filter.
* Contract witnesses, NNS identities, payment and balance services, reputation,
  aggregate quotas, chain metadata and Inner Ring administration are unavailable.
  **User and container quotas are unlimited.** Enforce capacity limits outside
  this mode. The single-object limit still applies.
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
export NEOFS_TEST_ETCD_BIN="$(command -v etcd)"
go build -race -o "$PWD/bin/neofs-node-race" ./cmd/neofs-node
NEOFS_TEST_NODE="$PWD/bin/neofs-node-race" go test -race -count=1 ./pkg/controlplane ./internal/chainlesstest
```
