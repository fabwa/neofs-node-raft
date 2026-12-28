package controlplane

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	etcd "go.etcd.io/etcd/client/v3"
)

// The revision floor is shared by all object requests on a node. A follower
// must have applied at least the last revision observed here. Only a quorum
// read can establish freshness, measured from the start of the request.
type revisionFloor struct {
	mu        sync.Mutex
	revision  int64
	confirmed time.Time
}

func (f *revisionFloor) snapshot() (int64, time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.revision, f.confirmed
}

func (f *revisionFloor) observe(rev int64, started time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revision = max(f.revision, rev)
	if started.After(f.confirmed) {
		f.confirmed = started
	}
}

func (f *revisionFloor) accept(rev int64, grace time.Duration) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rev < f.revision || time.Since(f.confirmed) >= grace {
		return false
	}
	f.revision = rev
	return true
}

// ObjectSource provides the metadata needed to serve objects. It deliberately
// has no methods for catalog mutations or authoritative deletion decisions.
type ObjectSource struct {
	store *Store
	grace time.Duration

	// CacheTTL bounds reuse of a confirmed catalog revision. A container or
	// eACL change observed by the node invalidates cached policies before the
	// TTL expires, any newer revision does so for everything else.
	CacheTTL time.Duration
}

// Objects permits bounded follower reads during outages when grace is positive.
// A partition can hide concurrent policy changes for up to grace.
func (s *Store) Objects(grace time.Duration) ObjectSource {
	return ObjectSource{store: s, grace: grace}
}

func (o ObjectSource) read(ctx context.Context, keys ...string) (*etcd.TxnResponse, bool, error) {
	if o.grace <= 0 {
		r, err := o.store.readObject(ctx, keys, o.CacheTTL)
		return r, false, err
	}
	// Ask a leaderless member to fail promptly instead of waiting for
	// the entire per-request timeout on every metadata lookup.
	const quorumReadBudget = 750 * time.Millisecond
	call, done := context.WithTimeout(etcd.WithRequireLeader(ctx), quorumReadBudget)
	r, err := o.store.readObject(call, keys, min(o.grace, o.CacheTTL))
	done()
	if err == nil || ctx.Err() != nil || !transientReadError(err) {
		return r, false, err
	}

	// All ranges, including the identity comparison, share one transaction.
	// Never use a follower response to extend the outage window.
	ops := make([]etcd.Op, len(keys))
	for i, k := range keys {
		ops[i] = etcd.OpGet(k, etcd.WithSerializable())
	}
	r, err = o.store.read(ctx, ops...)
	if err != nil {
		return nil, false, err
	}
	if !o.store.floor.accept(r.Header.Revision, o.grace) {
		return nil, false, errors.New("no sufficiently recent catalog revision")
	}
	return r, true, nil
}

// Get resolves the descriptor. Absence on a follower must never trigger GC.
func (o ObjectSource) Get(id cid.ID) (container.Container, error) {
	ctx, cancel := o.store.request()
	defer cancel()
	descriptor, _, err := o.loadContainer(ctx, id)
	return descriptor, err
}

// Mutations use a zero-grace view to authorize against a committed revision.
func (o ObjectSource) loadContainer(ctx context.Context, id cid.ID) (container.Container, int64, error) {
	response, local, err := o.read(ctx, o.store.containerKey(id))
	if err != nil {
		return container.Container{}, 0, err
	}
	return decodeContainer(response, local)
}

// GetPolicy reads both parts of the container access policy in one transaction.
func (o ObjectSource) GetPolicy(id cid.ID) (container.Container, []byte, error) {
	ctx, cancel := o.store.request()
	defer cancel()
	response, local, err := o.read(ctx, o.store.containerKey(id), o.store.tableKey(id))
	if err != nil {
		return container.Container{}, nil, err
	}
	descriptor, _, err := decodeContainer(response, local)
	if err != nil {
		return container.Container{}, nil, err
	}
	if records := response.Responses[1].GetResponseRange().Kvs; len(records) != 0 {
		return descriptor, bytes.Clone(records[0].Value), nil
	}
	return descriptor, nil, nil
}

func decodeContainer(response *etcd.TxnResponse, local bool) (container.Container, int64, error) {
	var descriptor container.Container
	records := response.Responses[0].GetResponseRange().Kvs
	if len(records) == 0 {
		if local {
			return descriptor, 0, errors.New("container unavailable on catalog follower")
		}
		return descriptor, 0, apistatus.ErrContainerNotFound
	}
	err := descriptor.Unmarshal(records[0].Value)
	return descriptor, records[0].ModRevision, err
}

// GetEACL reads the table and, when fallback is enabled, confirms that its
// container still exists at the same revision. A missing container on a
// follower must never be mistaken for a container with no eACL.
func (o ObjectSource) GetEACL(id cid.ID) (eacl.Table, error) {
	ctx, cancel := o.store.request()
	defer cancel()
	keys := []string{o.store.tableKey(id)}
	if o.grace > 0 {
		keys = append(keys, o.store.containerKey(id))
	}
	response, _, err := o.read(ctx, keys...)
	if err != nil {
		return eacl.Table{}, err
	}
	if o.grace > 0 && len(response.Responses[1].GetResponseRange().Kvs) == 0 {
		return eacl.Table{}, errors.New("container unavailable during eACL lookup")
	}
	records := response.Responses[0].GetResponseRange().Kvs
	if len(records) == 0 {
		return eacl.Table{}, apistatus.ErrEACLNotFound
	}
	return eacl.Unmarshal(records[0].Value)
}
