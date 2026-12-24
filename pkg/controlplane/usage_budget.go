package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.etcd.io/etcd/api/v3/mvccpb"
	etcd "go.etcd.io/etcd/client/v3"
)

// usageMaxAge bounds how long a changed report can be postponed.
const usageMaxAge = 5 * time.Minute

// quotaBatchSize keeps read transactions below etcd's default operation limit.
const quotaBatchSize = 128

// usageTotals is the published usage of every node in one netmap version,
// as of one catalog revision.
type usageTotals struct {
	rev        int64
	version    uint64
	nodes      map[string]map[cid.ID]uint64
	containers map[cid.ID]uint64
	users      map[user.ID]uint64
}

// headroom is the number of bytes left before the next limit that has not
// been crossed yet. Zero limits are disabled.
func (q quota) headroom(used uint64) uint64 {
	if q.Soft != 0 && used < q.Soft && (q.Hard == 0 || q.Soft < q.Hard) {
		return q.Soft - used
	}
	return remainingQuota(q.Hard, used)
}

// withinBudget reports whether the difference between the published and the
// current usage of one node may stay unpublished.
//
// Every limit leaves some headroom above the published usage. Each of the N
// nodes may keep at most headroom/2N bytes to itself, so all of them together
// hide no more than half of it. Nodes publish as soon as they exceed their
// share, and the shares shrink as usage approaches the limit. This needs no
// assumption about upload bandwidth.
//
// Upload checks see only published usage, so a limit can now be exceeded if
// more than half of the remaining headroom is uploaded across the network
// within one reporting interval, instead of all of it. s.usage.mu is held.
func (s *Store) withinBudget(ctx context.Context, published map[cid.ID]uint64, usage []ContainerUsage) (bool, error) {
	changed := maps.Clone(published)
	if changed == nil {
		changed = make(map[cid.ID]uint64)
	}
	for _, u := range usage {
		old := changed[u.ID]
		if old == u.Bytes {
			delete(changed, u.ID)
		} else {
			changed[u.ID] = max(old, u.Bytes) - min(old, u.Bytes)
		}
	}

	// Leave time to publish if the budget cannot be established.
	ctx, cancel := context.WithTimeout(ctx, requestTimeout/2)
	defer cancel()
	quotaPrefix := s.prefix + "quotas/"
	res, err := s.read(ctx, etcd.OpGet(s.prefix+clockKey), etcd.OpGet(quotaPrefix, etcd.WithPrefix(), etcd.WithCountOnly()))
	if err != nil {
		return false, err
	}
	if res.Responses[1].GetResponseRange().Count == 0 || len(changed) == 0 {
		return true, nil
	}
	rev := res.Header.Revision

	// Read only the quotas which the changed containers count towards.
	owners := make(map[cid.ID]user.ID, len(changed))
	var keys []string
	for id := range changed {
		keys = append(keys, quotaPrefix+"containers/"+id.String())
		owner, err := s.containerOwner(ctx, id)
		if errors.Is(err, apistatus.ErrContainerNotFound) {
			continue // A removed container is charged to nobody.
		}
		if err != nil {
			// Postponing is never required, so any doubt publishes.
			return false, err
		}
		owners[id] = owner
		keys = append(keys, quotaPrefix+"users/"+owner.String())
	}
	slices.Sort(keys)
	quotas := make(map[string]quota)
	for batch := range slices.Chunk(slices.Compact(keys), quotaBatchSize) {
		ops := make([]etcd.Op, len(batch))
		for i, k := range batch {
			ops[i] = etcd.OpGet(k, etcd.WithRev(rev))
		}
		found, err := s.read(ctx, ops...)
		if err != nil {
			return false, err
		}
		for _, r := range found.Responses {
			for _, kv := range r.GetResponseRange().Kvs {
				q, err := readQuota([]*mvccpb.KeyValue{kv})
				if err != nil {
					return false, err
				}
				quotas[strings.TrimPrefix(string(kv.Key), quotaPrefix)] = q
			}
		}
	}
	if len(quotas) == 0 {
		return true, nil
	}

	totals, err := s.usageTotals(ctx, res)
	if err != nil {
		return false, err
	}
	shares := 2 * uint64(max(1, len(totals.nodes)))
	// A user limit covers the combined changes of all containers of the user.
	perUser := make(map[user.ID]uint64)
	for id, diff := range changed {
		bucket, limited := quotas["containers/"+id.String()]
		owner, known := owners[id]
		var account quota
		var charged bool
		if known {
			account, charged = quotas["users/"+owner.String()]
		}
		if !limited && !charged {
			continue
		}
		used := totals.containers[id]
		var total uint64
		if charged {
			if total, err = s.userTotal(ctx, totals, owner); err != nil {
				return false, err
			}
		}
		if limited && diff > bucket.headroom(used)/shares {
			return false, nil
		}
		if charged {
			perUser[owner] = addUsage(perUser[owner], diff)
			if perUser[owner] > account.headroom(total)/shares {
				return false, nil
			}
		}
	}
	return true, nil
}

func (s *Store) containerOwner(ctx context.Context, id cid.ID) (user.ID, error) {
	if owner, ok := s.usage.owners[id]; ok {
		return owner, nil
	}
	c, _, err := s.Objects(0).loadContainer(ctx, id)
	if err != nil {
		return user.ID{}, err
	}
	if s.usage.owners == nil {
		s.usage.owners = make(map[cid.ID]user.ID)
	}
	s.usage.owners[id] = c.Owner()
	return c.Owner(), nil
}

// usageTotals returns network-wide usage at the revision of res, which must
// start with the clock. Only reports written since the last call are read
// again. An expired report stays counted, which only shrinks the headroom.
func (s *Store) usageTotals(ctx context.Context, res *etcd.TxnResponse) (*usageTotals, error) {
	clock, err := decodeClock(res)
	if err != nil {
		return nil, err
	}
	rev := res.Header.Revision
	t := s.usage.totals
	var stale []string
	if t != nil && t.version == clock.Version {
		if t.rev == rev {
			return t, nil
		}
		prefix := s.prefix + "usage/"
		changed, err := s.get(ctx, prefix, etcd.WithPrefix(), etcd.WithKeysOnly(),
			etcd.WithMinModRev(t.rev+1), etcd.WithRev(rev))
		if err != nil {
			return nil, err
		}
		for _, kv := range changed.Kvs {
			node, ok := strings.CutSuffix(strings.TrimPrefix(string(kv.Key), prefix), "/current")
			if _, member := t.nodes[node]; ok && member {
				stale = append(stale, node)
			}
		}
	} else {
		m, err := s.readVersion(ctx, clock.Version, etcd.WithRev(rev))
		if err != nil {
			return nil, err
		}
		t = &usageTotals{version: clock.Version, nodes: make(map[string]map[cid.ID]uint64),
			containers: make(map[cid.ID]uint64), users: make(map[user.ID]uint64)}
		for _, n := range m.Nodes() {
			node := hex.EncodeToString(n.PublicKey())
			t.nodes[node] = nil
			stale = append(stale, node)
		}
	}
	// A failed refresh must not leave partial totals behind.
	s.usage.totals = nil
	for _, node := range stale {
		usage := make(map[cid.ID]uint64)
		if err := s.readNodeUsage(ctx, rev, node, usage); err != nil {
			return nil, fmt.Errorf("node %s: %w", node, err)
		}
		for id, n := range t.nodes[node] {
			t.containers[id] -= min(t.containers[id], n)
		}
		for id, n := range usage {
			t.containers[id] = addUsage(t.containers[id], n)
		}
		t.nodes[node] = usage
	}
	clear(t.users)
	t.rev = rev
	s.usage.totals = t
	return t, nil
}

func (s *Store) userTotal(ctx context.Context, t *usageTotals, owner user.ID) (uint64, error) {
	if total, ok := t.users[owner]; ok {
		return total, nil
	}
	var total uint64
	_, err := s.walkContainerIDs(ctx, s.ownerPrefix(owner), t.rev, containerPageSize, func(id cid.ID) error {
		total = addUsage(total, t.containers[id])
		return nil
	})
	if err != nil {
		return 0, err
	}
	t.users[owner] = total
	return total, nil
}
