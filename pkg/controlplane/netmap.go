package controlplane

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	clientv3 "go.etcd.io/etcd/client/v3"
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

type networkSettings struct {
	Magic             uint32
	Duration          time.Duration
	MaxObjectSize     uint64
	TombstoneLifetime uint64
	CleanupThreshold  uint64
}

type epochClock struct {
	networkSettings
	Epoch   uint64
	Next    time.Time
	Version uint64
	// First epoch of each retained map, oldest to newest.
	MapEpochs []uint64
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
func (s *Store) initNetwork(ctx context.Context, duration time.Duration) error {
	if duration <= 0 {
		return errors.New("epoch duration must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	id := uuid.NewString()
	clock := epochClock{
		networkSettings: networkSettings{
			Magic: s.magic, Duration: duration,
			MaxObjectSize: s.maxObjectSize, TombstoneLifetime: s.tombstoneLifetime,
			CleanupThreshold: s.cleanupThreshold,
		},
		Epoch: 1, MapEpochs: []uint64{0}, Next: time.Now().UTC().Add(duration),
	}
	data, err := json.Marshal(clock)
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
	if existing.networkSettings != clock.networkSettings {
		return fmt.Errorf("incompatible network settings: have %+v, requested %+v", existing.networkSettings, clock.networkSettings)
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
		for i := len(clock.MapEpochs) - 1; i >= 0; i-- {
			if clock.MapEpochs[i] <= epoch {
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

// NetmapByVersion returns an immutable snapshot at its first epoch.
func (s *Store) NetmapByVersion(version uint64) (*netmap.NetMap, error) {
	ctx, cancel := s.request()
	defer cancel()
	return s.readVersion(ctx, version)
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
		if now := time.Now().UTC(); node != nil && now.Before(clock.Next) {
			clock.Next = now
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

// GetCandidates lists live registrations in ascending public key order.
func (s *Store) GetCandidates() ([]netmap.NodeInfo, error) {
	ctx, cancel := s.request()
	defer cancel()
	clock, res, err := s.readNetwork(ctx, clientv3.OpGet(s.prefix+peerPrefix, clientv3.WithPrefix()))
	if err != nil {
		return nil, err
	}
	nodes, _, _, err := collectPeers(res, clock)
	return nodes, err
}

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
			clock.Version++
			clock.MapEpochs = append(clock.MapEpochs, clock.Epoch)
			ops = append(ops, clientv3.OpDelete(s.prefix+peerChange),
				clientv3.OpPut(s.snapshotKey(clock.Version), snapshot(clock.Epoch, clock.Version, nodes)))
			if clock.Version > previousSnapshots {
				clock.MapEpochs = clock.MapEpochs[1:]
				ops = append(ops, clientv3.OpDelete(s.snapshotKey(clock.Version-previousSnapshots-1)))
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
