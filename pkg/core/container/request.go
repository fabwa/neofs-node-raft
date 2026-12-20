package containercore

import (
	"context"
	"sync"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
)

// PolicySource reads the descriptor and optional extended ACL at one revision.
// Keep the table encoded until the ACL checker needs it.
type PolicySource interface {
	GetPolicy(cid.ID) (container.Container, []byte, error)
}

type policyKey struct{}

type requestPolicy struct {
	src   PolicySource
	once  sync.Once
	id    cid.ID
	cnr   container.Container
	table []byte
	err   error
}

// WithPolicySource scopes a single catalog read to one object RPC. A PUT
// stream is opened before the first message identifies the container.
func WithPolicySource(ctx context.Context, src PolicySource) context.Context {
	if src == nil {
		return ctx
	}
	return context.WithValue(ctx, policyKey{}, &requestPolicy{src: src})
}

func policyFor(ctx context.Context, id cid.ID) *requestPolicy {
	p, _ := ctx.Value(policyKey{}).(*requestPolicy)
	if p != nil {
		p.once.Do(func() {
			p.id = id
			p.cnr, p.table, p.err = p.src.GetPolicy(id)
		})
		// A nested operation can refer to another container.
		if p.id != id {
			return nil
		}
	}
	return p
}

// Get returns the request's descriptor, falling back to src outside its scope.
func Get(ctx context.Context, src Source, id cid.ID) (container.Container, error) {
	if p := policyFor(ctx, id); p != nil {
		return p.cnr, p.err
	}
	return src.Get(id)
}

// GetEACL returns the table from the same revision as Get.
func GetEACL(ctx context.Context, src EACLSource, id cid.ID) (eacl.Table, error) {
	if p := policyFor(ctx, id); p != nil {
		if p.err != nil {
			return eacl.Table{}, p.err
		}
		if p.table == nil {
			return eacl.Table{}, apistatus.ErrEACLNotFound
		}
		return eacl.Unmarshal(p.table)
	}
	return src.GetEACL(id)
}
