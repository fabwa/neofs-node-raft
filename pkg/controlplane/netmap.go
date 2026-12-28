package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// ErrPeerNotFound means the peer has left the network or missed its heartbeats.
var ErrPeerNotFound = errors.New("netmap candidate not found")

const (
	identityKey       = "network/id"
	clockKey          = "network/clock"
	peerPrefix        = "network/peers/"
	peerChange        = "network/changed"
	maxCleanupBatch   = 64 // reserve room for clock and map writes in the same etcd transaction
	previousSnapshots = 10 // netmap contract DefaultSnapshotCount
)

// NetworkSettings holds the parameters all nodes must agree on when joining.
type NetworkSettings struct {
	Magic             uint32
	Duration          time.Duration
	MaxObjectSize     uint64
	TombstoneLifetime uint64
	CleanupThreshold  uint64
}

type epochClock struct {
	NetworkSettings
	Epoch   uint64
	Next    time.Time
	Version uint64
	// First epoch of each retained map, oldest to newest.
	MapEpochs []uint64
}

// An oversized map would fail at etcd's request limit on every attempt to
// publish it. Warn early and refuse to grow while there is still room.
const (
	defaultMaxRequestBytes = 1536 * 1024 // etcd --max-request-bytes default
	netMapWarnPercent      = 60
	netMapRejectPercent    = 80
	// Room for the clock, the cleanup of expired peers and encoding overhead
	// of the transaction that publishes a map.
	tickOverhead = 16 * 1024
)

// ErrNetMapTooLarge means the netmap cannot grow within the etcd request limit.
var ErrNetMapTooLarge = errors.New("netmap too large for an etcd transaction")

// nodesSize is the encoded size of a map's nodes. It leaves out the epoch and
// version, which grow by a byte now and then without the map growing.
func nodesSize(nodes []netmap.NodeInfo) int {
	return len(snapshot(0, 0, nodes))
}

// withoutGrowth applies to the current map only those changes of the next one
// which add nothing: departed nodes leave, states change, and entries are
// replaced by ones no larger. New nodes and larger entries have to wait.
func withoutGrowth(current, next []netmap.NodeInfo) []netmap.NodeInfo {
	candidates := make(map[string]netmap.NodeInfo, len(next))
	for _, n := range next {
		candidates[string(n.PublicKey())] = n
	}
	var res []netmap.NodeInfo
	for _, old := range current {
		n, ok := candidates[string(old.PublicKey())]
		if !ok {
			continue
		}
		if nodesSize([]netmap.NodeInfo{n}) > nodesSize([]netmap.NodeInfo{old}) {
			switch {
			case n.IsMaintenance():
				old.SetMaintenance()
			case n.IsOnline():
				old.SetOnline()
			}
			n = old
		}
		res = append(res, n)
	}
	return res
}

// admitNetMap checks the projected size of the transaction publishing a map
// of mapBytes which replaces one of previousBytes. Shrinking is always allowed.
func (s *Store) admitNetMap(mapBytes, previousBytes, nodes int) bool {
	size := mapBytes + tickOverhead
	percent := size * 100 / s.maxRequestBytes
	if percent < netMapWarnPercent {
		return true
	}
	fields := []zap.Field{zap.Int("projected_bytes", size), zap.Int("max_request_bytes", s.maxRequestBytes),
		zap.Int("nodes", nodes)}
	if percent >= netMapRejectPercent && mapBytes > previousBytes {
		s.log.Error("refusing netmap growth close to the etcd request limit, remove nodes or shorten their attributes", fields...)
		return false
	}
	s.log.Warn("netmap is approaching the etcd request limit", fields...)
	return true
}

// admitPeer projects the netmap with node added to or replaced in the
// candidates. Concurrent registrations can overshoot; Tick checks again.
func (s *Store) admitPeer(ctx context.Context, clock epochClock, node netmap.NodeInfo) error {
	res, err := s.get(ctx, s.prefix+peerPrefix, clientv3.WithPrefix())
	if err != nil {
		return err
	}
	nodes := []netmap.NodeInfo{node}
	var previous []netmap.NodeInfo
	for _, kv := range res.Kvs {
		var p candidate
		if err := json.Unmarshal(kv.Value, &p); err != nil {
			return err
		}
		if p.expired(clock) {
			continue
		}
		previous = append(previous, p.Node)
		if !bytes.Equal(p.Node.PublicKey(), node.PublicKey()) {
			nodes = append(nodes, p.Node)
		}
	}
	if !s.admitNetMap(nodesSize(nodes), nodesSize(previous), len(nodes)) {
		return ErrNetMapTooLarge
	}
	return nil
}

func (s *Store) snapshotKey(version uint64) string {
	return s.prefix + "network/maps/" + strconv.FormatUint(version, 10)
}

func snapshot(epoch, version uint64, nodes []netmap.NodeInfo) string {
	var m netmap.NetMap
	m.SetEpoch(epoch)
	m.SetVersion(version)
	m.SetNodes(nodes)
	return string(protoencoding.Marshal(m))
}

// initNetwork initializes the shared schedule once. A joining node must agree
// on network settings and must not reset the epoch or postpone a pending tick.
func (s *Store) initNetwork(ctx context.Context) error {
	if s.settings.Duration <= 0 {
		return errors.New("epoch duration must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	id := uuid.NewString()
	clock := epochClock{
		NetworkSettings: s.settings,
		Epoch:           1,
		MapEpochs:       []uint64{0},
		Next:            time.Now().UTC().Add(s.settings.Duration),
	}
	data, err := json.Marshal(clock)
	if err != nil {
		return err
	}
	// Match the node's container cache capacity.
	const objectCacheSize = 10_000
	s.objectReads.cache, err = lru.New[string, *clientv3.TxnResponse](objectCacheSize)
	if err != nil {
		return err
	}
	key := s.prefix + clockKey
	res, err := s.kv.Txn(ctx).If(
		clientv3.Compare(clientv3.Version(key), "=", 0),
		clientv3.Compare(clientv3.Version(s.prefix+identityKey), "=", 0),
	).Then(clientv3.OpPut(key, string(data)),
		clientv3.OpPut(s.prefix+identityKey, id),
		clientv3.OpPut(s.snapshotKey(0), snapshot(0, 0, nil))).
		Else(clientv3.OpGet(key), clientv3.OpGet(s.prefix+identityKey)).Commit()
	if err != nil {
		return err
	}
	if res.Succeeded {
		s.id = id
		return nil
	}
	settings := res.Responses[0].GetResponseRange().Kvs
	identity := res.Responses[1].GetResponseRange().Kvs
	if len(settings) != 1 || len(identity) != 1 || len(identity[0].Value) == 0 {
		return errors.New("incomplete control plane state")
	}
	var existing epochClock
	if err := json.Unmarshal(settings[0].Value, &existing); err != nil {
		return err
	}
	if len(existing.MapEpochs) == 0 {
		return errors.New("missing netmap history")
	}
	if existing.NetworkSettings != s.settings {
		return fmt.Errorf("incompatible network settings: have %+v, requested %+v", existing.NetworkSettings, s.settings)
	}
	s.id = string(identity[0].Value)
	return nil
}

// readNetwork reads the clock and any requested candidate records at one revision.
func (s *Store) readNetwork(ctx context.Context, ops ...clientv3.Op) (epochClock, *clientv3.TxnResponse, error) {
	res, err := s.read(ctx, append([]clientv3.Op{clientv3.OpGet(s.prefix + clockKey)}, ops...)...)
	if err != nil {
		return epochClock{}, nil, err
	}
	clock, err := decodeClock(res)
	return clock, res, err
}

func decodeClock(res *clientv3.TxnResponse) (epochClock, error) {
	var clock epochClock
	kvs := res.Responses[0].GetResponseRange().Kvs
	if len(kvs) == 0 {
		return clock, errors.New("network not initialized")
	}
	if err := json.Unmarshal(kvs[0].Value, &clock); err != nil {
		return clock, err
	}
	return clock, nil
}

// Epoch returns the current committed epoch.
func (s *Store) Epoch() (uint64, error) {
	ctx, cancel := s.request()
	defer cancel()
	clock, _, err := s.readNetwork(ctx)
	return clock.Epoch, err
}

// NetMap returns the latest committed snapshot.
func (s *Store) NetMap() (*netmap.NetMap, error) {
	ctx, cancel := s.request()
	defer cancel()
	clock, _, err := s.readNetwork(ctx)
	if err != nil {
		return nil, err
	}
	return s.readMap(ctx, clock.Version, clock.Epoch)
}

// GetNetMapByEpoch returns the version in force during the requested epoch.
func (s *Store) GetNetMapByEpoch(epoch uint64) (*netmap.NetMap, error) {
	ctx, cancel := s.request()
	defer cancel()
	clock, _, err := s.readNetwork(ctx)
	if err != nil {
		return nil, err
	}
	if epoch <= clock.Epoch {
		version := clock.Version
		for _, start := range slices.Backward(clock.MapEpochs) {
			if start <= epoch {
				return s.readMap(ctx, version, epoch)
			}
			version--
		}
	}
	return nil, fmt.Errorf("netmap for epoch %d not found", epoch)
}

func (s *Store) readMap(ctx context.Context, version, epoch uint64) (*netmap.NetMap, error) {
	m, err := s.readVersion(ctx, version)
	if err != nil {
		return nil, err
	}
	if m.Epoch() > epoch {
		return nil, fmt.Errorf("inconsistent netmap for epoch %d", epoch)
	}
	m.SetEpoch(epoch)
	return m, nil
}

func (s *Store) readVersion(ctx context.Context, version uint64, opts ...clientv3.OpOption) (*netmap.NetMap, error) {
	res, err := s.get(ctx, s.snapshotKey(version), opts...)
	if err != nil {
		return nil, err
	}
	if len(res.Kvs) == 0 {
		return nil, fmt.Errorf("netmap version %d not found", version)
	}
	var m netmap.NetMap
	if err := protoencoding.Unmarshal(res.Kvs[0].Value, &m); err != nil {
		return nil, err
	}
	if m.Version() != version {
		return nil, fmt.Errorf("inconsistent netmap for version %d", version)
	}
	return &m, nil
}

type candidate struct {
	Seen uint64
	Node netmap.NodeInfo
}

func (c candidate) expired(clock epochClock) bool {
	return clock.CleanupThreshold > 0 && clock.Epoch > c.Seen && clock.Epoch-c.Seen > clock.CleanupThreshold
}

// GetPeer returns the candidate record, including changes pending publication.
func (s *Store) GetPeer(key []byte) (netmap.NodeInfo, error) {
	ctx, cancel := s.request()
	defer cancel()
	clock, res, err := s.readNetwork(ctx, clientv3.OpGet(s.prefix+peerPrefix+hex.EncodeToString(key)))
	if err != nil {
		return netmap.NodeInfo{}, err
	}
	peers := res.Responses[1].GetResponseRange().Kvs
	if len(peers) == 0 {
		return netmap.NodeInfo{}, ErrPeerNotFound
	}
	var p candidate
	if err := json.Unmarshal(peers[0].Value, &p); err != nil {
		return netmap.NodeInfo{}, err
	}
	if p.expired(clock) {
		return netmap.NodeInfo{}, ErrPeerNotFound
	}
	return p.Node, nil
}

// AddPeer registers a new online candidate or updates its endpoints and attributes.
func (s *Store) AddPeer(node netmap.NodeInfo) error {
	node.SetOnline()
	var checked netmap.NodeInfo
	if err := checked.FromProtoMessage(node.ProtoMessage()); err != nil {
		return err
	}
	checked.SortAttributes()
	return s.changePeer(checked.PublicKey(), &checked, protonetmap.NodeInfo_ONLINE)
}

// UpdatePeerState refreshes an existing candidate's heartbeat, or removes
// the candidate if state is nil, zero or offline.
func (s *Store) UpdatePeerState(key []byte, state *big.Int) error {
	if state == nil || state.Sign() == 0 {
		return s.changePeer(key, nil, protonetmap.NodeInfo_OFFLINE)
	}
	if !state.IsInt64() || state.Sign() < 0 || state.Int64() > int64(protonetmap.NodeInfo_MAINTENANCE) {
		return fmt.Errorf("invalid peer state %s", state)
	}
	return s.changePeer(key, nil, protonetmap.NodeInfo_State(state.Int64()))
}

func (s *Store) changePeer(key []byte, node *netmap.NodeInfo, state protonetmap.NodeInfo_State) error {
	ctx, cancel := s.request()
	defer cancel()
	k := s.prefix + peerPrefix + hex.EncodeToString(key)
	blocked := s.prefix + "network/blocked/" + hex.EncodeToString(key)
	for {
		clock, res, err := s.readNetwork(ctx, clientv3.OpGet(k), clientv3.OpGet(blocked))
		if err != nil {
			return err
		}
		if res.Responses[2].GetResponseRange().Count != 0 {
			return errors.New("storage node was decommissioned")
		}
		var (
			p   candidate
			rev int64
		)
		peers := res.Responses[1].GetResponseRange().Kvs
		if len(peers) != 0 {
			rev = peers[0].ModRevision
			if err := json.Unmarshal(peers[0].Value, &p); err != nil {
				return err
			}
		}
		// Registrations repeat often. Only measure the map if this one grows it.
		if node != nil && (rev == 0 || p.expired(clock) || len(protoencoding.Marshal(*node)) > len(protoencoding.Marshal(p.Node))) {
			if err := s.admitPeer(ctx, clock, *node); err != nil {
				return err
			}
		}
		op := clientv3.OpDelete(k)
		changed := true
		if state != protonetmap.NodeInfo_OFFLINE {
			if node != nil {
				p.Node = *node
			} else if rev == 0 || p.expired(clock) {
				return ErrPeerNotFound
			} else {
				changed = p.Node.ProtoMessage().State != state
			}
			switch state {
			case protonetmap.NodeInfo_ONLINE:
				p.Node.SetOnline()
			case protonetmap.NodeInfo_MAINTENANCE:
				p.Node.SetMaintenance()
			default:
				return fmt.Errorf("invalid peer state %d", state)
			}
			p.Seen = clock.Epoch
			data, err := json.Marshal(p)
			if err != nil {
				return err
			}
			op = clientv3.OpPut(k, string(data))
		}
		// Like the netmap contract, flag all registrations and removals,
		// but only flag a heartbeat if it changes the state.
		ops := []clientv3.Op{op}
		if changed {
			ops = append(ops, clientv3.OpPut(s.prefix+peerChange, ""))
		}
		// Until the first container exists the contract advances the epoch
		// on registration. Make the next tick due immediately, coalescing
		// concurrent registrations instead of waiting an entire epoch.
		// Only a new candidate does this. Nodes register again on each epoch
		// until they are in the map, which would otherwise advance epochs nonstop.
		if due := time.Now().UTC().Add(joinDelay); node != nil && rev == 0 && due.Before(clock.Next) {
			clock.Next = due
			data, err := json.Marshal(clock)
			if err != nil {
				return err
			}
			empty := clientv3.Compare(clientv3.Version(s.prefix+containerPrefix).WithPrefix(), "=", 0)
			ops = append(ops, clientv3.OpTxn([]clientv3.Cmp{empty},
				[]clientv3.Op{clientv3.OpPut(s.prefix+clockKey, string(data))}, nil))
		}
		written, err := s.kv.Txn(ctx).If(
			s.matchesNetwork(),
			clientv3.Compare(clientv3.Version(blocked), "=", 0),
			clientv3.Compare(clientv3.ModRevision(k), "=", rev),
			clientv3.Compare(clientv3.ModRevision(s.prefix+clockKey), "<", res.Header.Revision+1),
		).Then(ops...).Commit()
		if err != nil || written.Succeeded {
			return err
		}
	}
}

// joinDelay spaces the early epochs of an empty network. Without it nodes which
// expire and register again keep the epochs advancing as fast as they tick.
const joinDelay = 5 * time.Second

func collectPeers(res *clientv3.TxnResponse, clock epochClock) ([]netmap.NodeInfo, []clientv3.Op, bool, error) {
	var expired bool
	var nodes []netmap.NodeInfo
	var cleanup []clientv3.Op
	// etcd's default range order on hex-encoded keys is binary key order.
	for _, kv := range res.Responses[1].GetResponseRange().Kvs {
		var p candidate
		if err := json.Unmarshal(kv.Value, &p); err != nil {
			return nil, nil, false, err
		}
		if p.expired(clock) {
			// Deferred cleanup must not trigger another map change.
			expired = expired || clock.Epoch-p.Seen-1 == clock.CleanupThreshold
			// Limit cleanup to stay within the default etcd transaction size.
			// Additional expired entries are invisible and swept next epoch.
			if len(cleanup) < maxCleanupBatch {
				cleanup = append(cleanup, clientv3.OpDelete(string(kv.Key)))
			}
			continue
		}
		nodes = append(nodes, p.Node)
	}
	return nodes, cleanup, expired, nil
}

// Tick advances the epoch and publishes a new map only on a membership change.
// Every node may call Tick. The clock and map advance in a single transaction.
func (s *Store) Tick(ctx context.Context, now time.Time) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	for {
		clock, _, err := s.readNetwork(ctx)
		if err != nil || now.Before(clock.Next) {
			return clock.Epoch, err
		}
		clock, res, err := s.readNetwork(ctx, clientv3.OpGet(s.prefix+peerPrefix, clientv3.WithPrefix()), clientv3.OpGet(s.prefix+peerChange))
		if err != nil || now.Before(clock.Next) {
			return clock.Epoch, err
		}
		clock.Epoch++
		clock.Next = clock.Next.Add(clock.Duration)
		if !clock.Next.After(now) {
			// Avoid a burst of missed epochs expiring every node after downtime.
			clock.Next = now.UTC().Add(clock.Duration)
		}
		nodes, ops, expired, err := collectPeers(res, clock)
		if err != nil {
			return clock.Epoch, err
		}
		if expired || res.Responses[2].GetResponseRange().Count != 0 {
			var current []netmap.NodeInfo
			if clock.Version != 0 {
				m, err := s.readVersion(ctx, clock.Version)
				if err != nil {
					return clock.Epoch, err
				}
				current = m.Nodes()
			}
			publish, pending := true, false
			if !s.admitNetMap(nodesSize(nodes), nodesSize(current), len(nodes)) {
				// Removals must not wait for the map to fit. Publish them and
				// keep the rest pending, with the epochs going either way.
				nodes = withoutGrowth(current, nodes)
				publish = snapshot(0, 0, nodes) != snapshot(0, 0, current)
				pending = true
			}
			if pending {
				ops = append(ops, clientv3.OpPut(s.prefix+peerChange, ""))
			} else {
				ops = append(ops, clientv3.OpDelete(s.prefix+peerChange))
			}
			if publish {
				clock.Version++
				clock.MapEpochs = append(clock.MapEpochs, clock.Epoch)
				ops = append(ops, clientv3.OpPut(s.snapshotKey(clock.Version), snapshot(clock.Epoch, clock.Version, nodes)))
				if clock.Version > previousSnapshots {
					clock.MapEpochs = clock.MapEpochs[1:]
					ops = append(ops, clientv3.OpDelete(s.snapshotKey(clock.Version-previousSnapshots-1)))
				}
			}
		}
		data, err := json.Marshal(clock)
		if err != nil {
			return clock.Epoch, err
		}
		ops = append(ops, clientv3.OpPut(s.prefix+clockKey, string(data)))
		written, err := s.kv.Txn(ctx).If(
			s.matchesNetwork(),
			clientv3.Compare(clientv3.ModRevision(s.prefix+clockKey), "<", res.Header.Revision+1),
			// The marker covers removals. Check the range as well to avoid
			// racing a heartbeat that keeps a candidate from expiring.
			clientv3.Compare(clientv3.ModRevision(s.prefix+peerPrefix).WithPrefix(), "<", res.Header.Revision+1),
			clientv3.Compare(clientv3.ModRevision(s.prefix+peerChange), "<", res.Header.Revision+1),
		).Then(ops...).Commit()
		if err != nil || written.Succeeded {
			return clock.Epoch, err
		}
	}
}
