package controlplane

import (
	"context"
	"errors"
	"sync"
	"time"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	"github.com/nspcc-dev/neofs-sdk-go/user"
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
}

// Objects permits bounded follower reads during outages when grace is positive.
// A partition can hide concurrent policy changes for up to grace.
func (s *Store) Objects(grace time.Duration) ObjectSource {
	return ObjectSource{store: s, grace: grace}
}

func (o ObjectSource) read(ctx context.Context, keys ...string) (*etcd.TxnResponse, bool, error) {
	ops := make([]etcd.Op, len(keys))
	for i, k := range keys {
		ops[i] = etcd.OpGet(k)
	}
	if o.grace <= 0 {
		r, err := o.store.read(ctx, ops...)
		return r, false, err
	}
	// Ask a leaderless member to fail promptly instead of waiting for
	// the entire per-request timeout on every metadata lookup.
	call, done := context.WithTimeout(etcd.WithRequireLeader(ctx), 750*time.Millisecond)
	r, err := o.store.read(call, ops...)
	done()
	if err == nil || ctx.Err() != nil || !transientReadError(err) {
		return r, false, err
	}

	// All ranges, including the identity comparison, share one transaction.
	// Never use a follower response to extend the outage window.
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
	s := o.store
	if o.grace <= 0 {
		return s.Get(id)
	}
	var c container.Container
	ctx, cancel := s.request()
	defer cancel()
	r, local, err := o.read(ctx, s.containerKey(id))
	if err != nil {
		return c, err
	}
	kvs := r.Responses[0].GetResponseRange().Kvs
	if len(kvs) == 0 {
		if local {
			return c, errors.New("container unavailable on catalog follower")
		}
		return c, apistatus.ErrContainerNotFound
	}
	err = c.Unmarshal(kvs[0].Value)
	return c, err
}

// GetEACL checks that the container still exists at the same revision as
// the table. Deleting a container also removes its eACL.
func (o ObjectSource) GetEACL(id cid.ID) (eacl.Table, error) {
	s := o.store
	if o.grace <= 0 {
		return s.GetEACL(id)
	}
	ctx, cancel := s.request()
	defer cancel()
	r, _, err := o.read(ctx, s.tableKey(id), s.containerKey(id))
	if err != nil {
		return eacl.Table{}, err
	}
	if len(r.Responses[1].GetResponseRange().Kvs) == 0 {
		return eacl.Table{}, errors.New("container unavailable during eACL lookup")
	}
	kvs := r.Responses[0].GetResponseRange().Kvs
	if len(kvs) == 0 {
		return eacl.Table{}, apistatus.ErrEACLNotFound
	}
	return eacl.Unmarshal(kvs[0].Value)
}

// EnforceContainerOwnerQuotas preserves the catalog's upload policy.
func (o ObjectSource) EnforceContainerOwnerQuotas() bool { return true }

// AvailableQuotasLeft reports unavailable accounting when a partition prevents
// checking leased usage reports. The upload validator logs the error and proceeds.
func (o ObjectSource) AvailableQuotasLeft(id cid.ID, owner user.ID) (uint64, uint64, error) {
	ctx, cancel := o.store.request()
	defer cancel()
	return o.availableQuotasLeft(ctx, id, owner)
}
