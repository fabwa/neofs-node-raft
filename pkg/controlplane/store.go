// Package controlplane provides the replicated catalog for private NeoFS networks.
package controlplane

import (
	"context"
	"errors"
	"fmt"
	"time"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	requestTimeout      = 5 * time.Second
	readAttemptTimeout  = 300 * time.Millisecond
	quorumReadRetries   = 3
	followerReadRetries = 10
)

// Store scopes all network state to one etcd namespace. The caller owns the client.
type Store struct {
	objectReads objectReads
	quotaUsage  quotaUsageCache
	usage       usageReports
	floor       revisionFloor
	// Containers, eACLs and deletion markers.
	policy revisionTracker
	// Owner index, quota limits and usage reports. Only followed once quota
	// accounting is needed, to spare other nodes the report traffic.
	accounting      revisionTracker
	following       bool
	log             *zap.Logger
	maxRequestBytes int
	ctx             context.Context
	kv              *clientv3.Client
	prefix          string
	id              string
	settings        NetworkSettings
}

func (s *Store) request() (context.Context, context.CancelFunc) {
	return context.WithTimeout(s.ctx, requestTimeout)
}

var errNetworkChanged = errors.New("control plane identity changed")

// Compare the identity in the same transaction as the operation. In particular,
// the policer may garbage collect objects on a container-not-found response.
func (s *Store) matchesNetwork() clientv3.Cmp {
	return clientv3.Compare(clientv3.Value(s.prefix+identityKey), "=", s.id)
}

func transientReadError(err error) bool {
	return status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, rpctypes.ErrNoLeader) ||
		errors.Is(err, rpctypes.ErrLeaderChanged) || errors.Is(err, rpctypes.ErrTimeoutDueToConnectionLost)
}

// read retries only range operations. A stalled endpoint can remain connected
// throughout a partition. Leave time for the client's round-robin balancer to
// select another endpoint without extending the caller's deadline.
func (s *Store) read(ctx context.Context, ops ...clientv3.Op) (*clientv3.TxnResponse, error) {
	local := false
	for _, op := range ops {
		if !op.IsGet() {
			return nil, errors.New("expected a read-only catalog transaction")
		}
		local = local || op.IsSerializable()
	}
	started := time.Now()
	// Give even a half-live cluster several chances to reach a responsive
	// endpoint. Keep a final full-budget attempt for slow quorum reads.
	retries := 0
	if len(s.kv.Endpoints()) > 1 {
		retries = quorumReadRetries
		if local {
			retries = followerReadRetries
		}
	}
	for i := 0; ; i++ {
		call := ctx
		var cancel context.CancelFunc
		if i < retries {
			call, cancel = context.WithTimeout(ctx, readAttemptTimeout)
		}
		r, err := s.kv.Txn(call).If(s.matchesNetwork()).Then(ops...).Commit()
		if cancel != nil {
			cancel()
			if ctx.Err() == nil && transientReadError(err) {
				continue
			}
		}
		if err != nil {
			return nil, err
		}
		if !r.Succeeded {
			return nil, errNetworkChanged
		}
		if !local {
			s.floor.observe(r.Header.Revision, started)
		}
		return r, nil
	}
}

func (s *Store) get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	r, err := s.read(ctx, clientv3.OpGet(key, opts...))
	if err != nil {
		return nil, err
	}
	return (*clientv3.GetResponse)(r.Responses[0].GetResponseRange()), nil
}

// Option adjusts a store's local behavior.
type Option func(*Store)

// WithLogger reports catalog health problems to log.
func WithLogger(log *zap.Logger) Option {
	return func(s *Store) { s.log = log }
}

// WithMaxRequestBytes sets the request limit of the etcd servers, their
// --max-request-bytes. Zero keeps the default.
func WithMaxRequestBytes(n int) Option {
	return func(s *Store) {
		if n > 0 {
			s.maxRequestBytes = n
		}
	}
}

// ConfigureRequestLimit lets an etcd client send requests as large as servers
// with the given --max-request-bytes accept. The client refuses to send more
// than 2 MiB on its own, which would stop a larger netmap from ever being
// published. Receiving is unlimited by default and stays so.
func ConfigureRequestLimit(c *clientv3.Config, maxRequestBytes int) {
	const (
		clientDefault = 2 * 1024 * 1024
		grpcOverhead  = 256 * 1024
	)
	if maxRequestBytes > clientDefault-grpcOverhead {
		c.MaxCallSendMsgSize = maxRequestBytes + grpcOverhead
	}
}

func newStore(ctx context.Context, kv *clientv3.Client, prefix string, settings NetworkSettings) *Store {
	return &Store{
		ctx:             ctx,
		kv:              kv,
		prefix:          prefix,
		settings:        settings,
		log:             zap.NewNop(),
		maxRequestBytes: defaultMaxRequestBytes,
		// "eacls/" sorts right after "containers/" and "deleted/".
		policy:     revisionTracker{from: containerPrefix, to: eaclPrefix},
		accounting: revisionTracker{from: ownerIndexPrefix, to: usagePrefix},
	}
}

// Open creates the network on first use, or verifies the parameters stored
// by its first member. The magic number scopes both keys and request signatures.
func Open(ctx context.Context, kv *clientv3.Client, settings NetworkSettings, opts ...Option) (*Store, error) {
	s := newStore(ctx, kv, fmt.Sprintf("/neofs/v1/%d/", settings.Magic), settings)
	for _, o := range opts {
		o(s)
	}
	if err := s.initNetwork(ctx); err != nil {
		return nil, err
	}
	s.following = true
	s.policy.start(s)
	return s, nil
}

// walkContainerIDs scans an ID index at one revision. Revision zero pins
// the first page's revision so a watcher can resume immediately after it.
func (s *Store) walkContainerIDs(ctx context.Context, prefix string, revision, pageSize int64, visit func(cid.ID) error) (int64, error) {
	end := clientv3.GetPrefixRangeEnd(prefix)
	for start := prefix; ; {
		pageCtx, cancel := context.WithTimeout(ctx, requestTimeout)
		page, err := s.get(pageCtx, start, clientv3.WithRange(end), clientv3.WithLimit(pageSize),
			clientv3.WithKeysOnly(), clientv3.WithRev(revision))
		cancel()
		if err != nil {
			return 0, err
		}
		if revision == 0 {
			revision = page.Header.Revision
		}
		for _, kv := range page.Kvs {
			id, err := cid.DecodeString(string(kv.Key[len(prefix):]))
			if err != nil {
				return 0, err
			}
			if err := visit(id); err != nil {
				return 0, err
			}
		}
		if !page.More {
			return revision, nil
		}
		start = string(page.Kvs[len(page.Kvs)-1].Key) + "\x00"
	}
}

// FollowDeletions replays durable deletion markers before watching new ones.
// Restarting after compaction is safe because removing local data is idempotent.
func (s *Store) FollowDeletions(ctx context.Context, remove func(context.Context, cid.ID) error) error {
	const deletionPageSize = 512
	prefix := s.prefix + deletionPrefix
	rev, err := s.walkContainerIDs(ctx, prefix, 0, deletionPageSize, func(id cid.ID) error {
		return remove(ctx, id)
	})
	if err != nil {
		return err
	}
	watch, cancel := context.WithCancel(ctx)
	defer cancel()
	for r := range s.kv.Watch(watch, prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
		if err := r.Err(); err != nil {
			return err
		}
		for _, e := range r.Events {
			if e.Type == clientv3.EventTypePut {
				if string(e.Kv.Value) != s.id {
					return errNetworkChanged
				}
				// Reject older follower reads before starting local removal.
				s.floor.observe(e.Kv.ModRevision, time.Time{})
				id, err := cid.DecodeString(string(e.Kv.Key[len(prefix):]))
				if err != nil {
					return fmt.Errorf("decode deletion marker: %w", err)
				}
				if err := remove(ctx, id); err != nil {
					return err
				}
			}
		}
	}
	return ctx.Err()
}

// NetworkID identifies a catalog independently of its configurable magic.
func (s *Store) NetworkID() string { return s.id }

// MaxObjectSize is the negotiated object size limit in bytes.
func (s *Store) MaxObjectSize() uint64 { return s.settings.MaxObjectSize }

// TombstoneLifetime is the retention interval in seconds.
func (s *Store) TombstoneLifetime() uint64 { return s.settings.TombstoneLifetime }
