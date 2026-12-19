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
	identityKey  = "network/id"
	clockKey     = "network/clock"
	peerPrefix   = "network/peers/"
	peerChange   = "network/changed"
	peerLifetime = 3 // epochs since last registration or heartbeat
)

type networkSettings struct {
	Magic             uint32
	Duration          time.Duration
	MaxObjectSize     uint64
	TombstoneLifetime uint64
}

type epochClock struct {
	networkSettings
	Epoch uint64
	Next  time.Time
}

func (s *Store) snapshotKey(epoch uint64) string {
	return s.prefix + "network/maps/" + strconv.FormatUint(epoch, 10)
}

func snapshot(epoch uint64, nodes []netmap.NodeInfo) string {
	var m netmap.NetMap
	m.SetEpoch(epoch)
	m.SetVersion(epoch)
	m.SetNodes(nodes)
	return string(protoencoding.Marshal(m))
}

// initNetwork initializes the shared schedule once. A joining node must agree
// on network settings and must not reset the epoch or postpone a pending tick.
func (s *Store) initNetwork(ctx context.Context, duration time.Duration) error {
	if duration <= 0 {
		return errors.New("epoch duration must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id := uuid.NewString()
	clock := epochClock{
		networkSettings: networkSettings{
			Magic: s.magic, Duration: duration,
			MaxObjectSize: s.maxObjectSize, TombstoneLifetime: s.tombstoneLifetime,
		},
		Epoch: 1, Next: time.Now().UTC().Add(duration),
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
		clientv3.OpPut(s.snapshotKey(0), snapshot(0, nil)),
		clientv3.OpPut(s.snapshotKey(1), snapshot(1, nil))).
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
	epoch, err := s.Epoch()
	if err != nil {
		return nil, err
	}
	return s.GetNetMapByEpoch(epoch)
}

// NetmapByVersion returns a historical snapshot by its version.
func (s *Store) NetmapByVersion(version uint64) (*netmap.NetMap, error) {
	return s.GetNetMapByEpoch(version)
}

// GetNetMapByEpoch reads an immutable snapshot. The snapshot is a separate
// key, so compacting etcd's revision history does not remove older maps.
func (s *Store) GetNetMapByEpoch(epoch uint64) (*netmap.NetMap, error) {
	ctx, cancel := s.request()
	defer cancel()
	res, err := s.get(ctx, s.snapshotKey(epoch))
	if err != nil {
		return nil, err
	}
	if len(res.Kvs) == 0 {
		return nil, fmt.Errorf("netmap for epoch %d not found", epoch)
	}
	var m netmap.NetMap
	if err := protoencoding.Unmarshal(res.Kvs[0].Value, &m); err != nil {
		return nil, err
	}
	if m.Epoch() != epoch || m.Version() != epoch {
		return nil, fmt.Errorf("inconsistent netmap for epoch %d", epoch)
	}
	return &m, nil
}

type candidate struct {
	Seen uint64
	Node netmap.NodeInfo
}

func (c candidate) expired(epoch uint64) bool {
	return epoch >= c.Seen && epoch-c.Seen >= peerLifetime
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
	if p.expired(clock.Epoch) {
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
		if state != protonetmap.NodeInfo_OFFLINE {
			if node != nil {
				p.Node = *node
			} else if rev == 0 || p.expired(clock.Epoch) {
				return ErrPeerNotFound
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
		// The change marker also detects deletes and new registrations racing
		// with a tick, without requiring one comparison per netmap entry.
		written, err := s.kv.Txn(ctx).If(
			s.matchesNetwork(),
			clientv3.Compare(clientv3.Version(blocked), "=", 0),
			clientv3.Compare(clientv3.ModRevision(k), "=", rev),
			clientv3.Compare(clientv3.ModRevision(s.prefix+clockKey), "<", res.Header.Revision+1),
		).Then(op, clientv3.OpPut(s.prefix+peerChange, "")).Commit()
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
	nodes, _, err := collectPeers(res, clock.Epoch)
	return nodes, err
}

func collectPeers(res *clientv3.TxnResponse, epoch uint64) ([]netmap.NodeInfo, []clientv3.Op, error) {
	var nodes []netmap.NodeInfo
	var cleanup []clientv3.Op
	// etcd's default range order on hex-encoded keys is binary key order.
	for _, kv := range res.Responses[1].GetResponseRange().Kvs {
		var p candidate
		if err := json.Unmarshal(kv.Value, &p); err != nil {
			return nil, nil, err
		}
		if p.expired(epoch) {
			// Limit cleanup to stay within the default etcd transaction size.
			// Additional expired entries are invisible and swept next epoch.
			if len(cleanup) < 64 {
				cleanup = append(cleanup, clientv3.OpDelete(string(kv.Key)))
			}
			continue
		}
		nodes = append(nodes, p.Node)
	}
	return nodes, cleanup, nil
}

// Tick publishes a new immutable map when the shared deadline is reached.
// Every node may call Tick. The clock and map advance in a single transaction.
func (s *Store) Tick(ctx context.Context, now time.Time) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		clock, _, err := s.readNetwork(ctx)
		if err != nil || now.Before(clock.Next) {
			return clock.Epoch, err
		}
		clock, res, err := s.readNetwork(ctx, clientv3.OpGet(s.prefix+peerPrefix, clientv3.WithPrefix()))
		if err != nil || now.Before(clock.Next) {
			return clock.Epoch, err
		}
		clock.Epoch++
		clock.Next = clock.Next.Add(clock.Duration)
		if !clock.Next.After(now) {
			// Avoid a burst of missed epochs expiring every node after downtime.
			clock.Next = now.UTC().Add(clock.Duration)
		}
		nodes, ops, err := collectPeers(res, clock.Epoch)
		if err != nil {
			return clock.Epoch, err
		}
		data, err := json.Marshal(clock)
		if err != nil {
			return clock.Epoch, err
		}
		ops = append(ops, clientv3.OpPut(s.snapshotKey(clock.Epoch), snapshot(clock.Epoch, nodes)),
			clientv3.OpPut(s.prefix+clockKey, string(data)))
		written, err := s.kv.Txn(ctx).If(
			s.matchesNetwork(),
			clientv3.Compare(clientv3.ModRevision(s.prefix+clockKey), "<", res.Header.Revision+1),
			clientv3.Compare(clientv3.ModRevision(s.prefix+peerChange), "<", res.Header.Revision+1),
		).Then(ops...).Commit()
		if err != nil || written.Succeeded {
			return clock.Epoch, err
		}
	}
}
