package controlplane

import (
	"context"
	"strings"
	"sync"
	"time"

	etcd "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
)

const (
	// progressBudget bounds how long a cache lookup waits for a watch to
	// reach the revision the node has observed. After that the lookup
	// treats the entry as stale and reads the catalog.
	progressBudget = 100 * time.Millisecond
	// The server drops progress requests while a watcher is catching up.
	progressRetry = 10 * time.Millisecond
	watchRetry    = time.Second
)

// revisionTracker follows one key range of the catalog to tell whether it
// changed between two revisions, so that writes elsewhere, which also advance
// the etcd revision, can leave caches alone.
//
// It never guesses. While the watch is down, compacted or behind, unchanged
// reports false and callers fall back to comparing etcd revisions. It relies on
// every event arriving before a progress notification which covers it. Older
// servers misorder the two or lose events around compaction, so this needs
// etcd 3.4.36, 3.5.18, 3.6 or newer.
type revisionTracker struct {
	// The range covers all keys under the prefixes from through to,
	// relative to the network prefix.
	from, to string
	once     sync.Once

	mu sync.Mutex
	// Context of the established watch, nil otherwise. Progress requests
	// must use it to reach the same stream.
	watch context.Context
	// Revision of the latest change in the range, or where the watch began:
	// nothing is known about older revisions.
	changed int64
	// All changes up to this revision have been received.
	seen      int64
	advanced  chan struct{} // closed and replaced on every watch response
	requested time.Time
	// Set when a lookup ran out of budget, so that a stalled watch does not
	// delay every later one. The next response clears it.
	stalled bool
}

// start follows the range until the store's context ends.
func (t *revisionTracker) start(s *Store) {
	t.once.Do(func() { go t.run(s) })
}

func (t *revisionTracker) run(s *Store) {
	for {
		err := t.follow(s)
		if s.ctx.Err() != nil {
			return
		}
		s.log.Warn("resuming catalog revision watch", zap.String("range", t.from), zap.Error(err))
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(watchRetry):
		}
	}
}

// follow watches from the current quorum revision until the watch fails.
// Starting over after a compaction forgets everything older.
func (t *revisionTracker) follow(s *Store) error {
	call, cancel := context.WithTimeout(s.ctx, requestTimeout)
	r, err := s.read(call, etcd.OpGet(s.prefix+identityKey, etcd.WithCountOnly()))
	cancel()
	if err != nil {
		return err
	}
	return t.watchFrom(s, r.Header.Revision)
}

func (t *revisionTracker) watchFrom(s *Store, rev int64) error {
	// A separate gRPC stream: the server answers progress requests only once
	// all watchers of a stream are in sync. A member without a leader must
	// cancel the watch.
	ctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(etcd.WithRequireLeader(s.ctx), "neofs-watch", s.prefix+t.from))
	defer cancel()
	defer t.stop()
	responses := s.kv.Watch(ctx, s.prefix+t.from, etcd.WithRange(etcd.GetPrefixRangeEnd(s.prefix+t.to)),
		etcd.WithRev(rev+1), etcd.WithCreatedNotify())
	for r := range responses {
		if err := r.Err(); err != nil {
			return err
		}
		t.apply(ctx, rev, r)
	}
	return ctx.Err()
}

func (t *revisionTracker) apply(ctx context.Context, start int64, r etcd.WatchResponse) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r.Created {
		t.watch, t.changed, t.seen = ctx, start, start
	}
	if t.advanced != nil {
		close(t.advanced)
	}
	t.stalled = false
	t.advanced = make(chan struct{})
	// Events arrive in order, one revision is never split.
	for _, e := range r.Events {
		t.changed = max(t.changed, e.Kv.ModRevision)
		t.seen = max(t.seen, e.Kv.ModRevision)
	}
	// The header of an event response may be ahead of the events sent.
	if r.IsProgressNotify() {
		t.seen = max(t.seen, r.Header.Revision)
	}
}

func (t *revisionTracker) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.watch = nil
}

// unchanged reports whether the range is known to be identical at revisions
// a and b. It asks a lagging watch for progress.
func (t *revisionTracker) unchanged(ctx context.Context, s *Store, a, b int64) bool {
	low, high := min(a, b), max(a, b)
	budget := time.NewTimer(progressBudget)
	defer budget.Stop()
	for {
		t.mu.Lock()
		watch, advanced := t.watch, t.advanced
		known, current, stalled := watch != nil && low >= t.changed, t.seen >= high, t.stalled
		ask := known && !current && time.Since(t.requested) >= progressRetry
		if ask {
			t.requested = time.Now()
		}
		t.mu.Unlock()
		if !known || current {
			return known
		}
		if ask {
			call, cancel := context.WithTimeout(watch, progressRetry)
			_ = s.kv.RequestProgress(call) // Failure only means no reuse.
			cancel()
		}
		if stalled {
			return false
		}
		select {
		case <-advanced:
		case <-time.After(progressRetry):
		case <-budget.C:
			t.mu.Lock()
			t.stalled = t.advanced == advanced
			t.mu.Unlock()
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// policyUnchanged reports whether a cached lookup of the given keys, made at
// revision a, still holds at revision b. Only container descriptors and eACL
// tables are tracked; everything else, such as quota limits, is not.
func (s *Store) policyUnchanged(ctx context.Context, key string, a, b int64) bool {
	for k := range strings.SplitSeq(key, "\x00") {
		if !strings.HasPrefix(k, s.prefix+containerPrefix) && !strings.HasPrefix(k, s.prefix+eaclPrefix) {
			return false
		}
	}
	return s.policy.unchanged(ctx, s, a, b)
}
