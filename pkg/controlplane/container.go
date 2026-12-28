package controlplane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	pc "github.com/nspcc-dev/neofs-sdk-go/proto/container"
	enc "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	etcd "go.etcd.io/etcd/client/v3"
)

var minContainerAPIVersion = version.New(2, 22)

const (
	containerPrefix   = "containers/"
	deletionPrefix    = "deleted/"
	eaclPrefix        = "eacls/"
	ownerIndexPrefix  = "owners/"
	usagePrefix       = "usage/"
	containerPageSize = 1024
)

func (s *Store) containerKey(id cid.ID) string { return s.prefix + containerPrefix + id.String() }
func (s *Store) tableKey(id cid.ID) string     { return s.prefix + eaclPrefix + id.String() }
func (s *Store) ownerKey(owner user.ID, id cid.ID) string {
	return s.ownerPrefix(owner) + id.String()
}
func (s *Store) ownerPrefix(owner user.ID) string {
	return s.prefix + ownerIndexPrefix + owner.String() + "/"
}
func (s *Store) replayKey(id cid.ID, data []byte) string {
	return fmt.Sprintf("%sused/%s/%x", s.prefix, id, sha256.Sum256(data))
}
func (s *Store) domainKey(c container.Container) string {
	d := c.ReadDomain()
	if d.Name() == "" {
		return ""
	}
	return s.prefix + "names/" + strings.ToLower(d.Name()+"."+d.Zone())
}

// A DNS label. Names are indexed in lower case, so either case is accepted.
var domainLabel = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`).MatchString

// validateDomain rejects malformed names in the name index. The key joins name and zone
// with a dot, and the Console writes buckets of a non-default namespace as
// "<bucket>.<namespace>" in the default "container" zone. So a name is one or
// two labels and the zone exactly one: otherwise name "a" in zone "b.container"
// would claim the entry of bucket "a" in namespace "b".
//
// A two-label name stays ambiguous by design: a raw gRPC client may register
// "photos.team" and so take the name of bucket "photos" in namespace "team".
// The node cannot tell them apart; the Console and the S3 gateway are expected
// to refuse dots in user bucket names.
//
// Only new containers are checked, existing ones stay usable and removable.
func validateDomain(c container.Container) error {
	d := c.ReadDomain()
	if d.Name() == "" {
		return nil
	}
	labels := strings.Split(d.Name(), ".")
	if len(labels) > 2 || slices.ContainsFunc(labels, func(l string) bool { return !domainLabel(l) }) {
		return fmt.Errorf("invalid container domain name %q: expected <label> or <bucket>.<namespace>", d.Name())
	}
	if !domainLabel(d.Zone()) {
		return fmt.Errorf("invalid container domain zone %q: expected a single label", d.Zone())
	}
	return nil
}

// ResolveContainer looks up a fully qualified name registered with the catalog.
func (s *Store) ResolveContainer(name string) (cid.ID, error) {
	ctx, cancel := s.request()
	defer cancel()
	resp, err := s.get(ctx, s.prefix+"names/"+strings.ToLower(name))
	if err != nil {
		return cid.ID{}, err
	}
	if len(resp.Kvs) == 0 {
		return cid.ID{}, apistatus.ErrContainerNotFound
	}
	return cid.DecodeString(string(resp.Kvs[0].Value))
}

// Get returns the latest committed container descriptor.
func (s *Store) Get(id cid.ID) (container.Container, error) {
	return s.Objects(0).Get(id)
}

// List returns the owner's containers, or all containers for a zero ID.
func (s *Store) List(owner user.ID) ([]cid.ID, error) {
	prefix := s.prefix + containerPrefix
	if !owner.IsZero() {
		prefix = s.ownerPrefix(owner)
	}
	ctx, cancel := s.request()
	defer cancel()
	var ids []cid.ID
	_, err := s.walkContainerIDs(ctx, prefix, 0, containerPageSize, func(id cid.ID) error {
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// Put reserves the original descriptor hash forever. Later updates increment
// Revision without changing that ID.
func (s *Store) Put(ctx context.Context, c container.Container, pub, sig, token []byte, t *eacl.Table, eaclPub, eaclSig, original []byte) (cid.ID, error) {
	if c.Revision() != 0 || c.Version().Compare(minContainerAPIVersion) < 0 {
		return cid.ID{}, errors.New("invalid new container revision or version")
	}
	policy := c.PlacementPolicy()
	if len(policy.ECRules()) > 0 && policy.NumberOfReplicas() > 0 {
		return cid.ID{}, errors.New("mixed REP and EC placement is unsupported")
	}
	if err := policy.Verify(); err != nil {
		return cid.ID{}, err
	}
	for k, v := range c.Attributes() {
		switch k {
		case "__NEOFS__NAME", "__NEOFS__ZONE":
		case lockAttribute, "S3_TAGS", "S3_SETTINGS", "S3_NOTIFICATIONS", "CORS":
			if err := validateAttribute(container.Container{}, k, v); err != nil {
				return cid.ID{}, err
			}
		default:
			if strings.HasPrefix(k, "__NEOFS__") {
				return cid.ID{}, fmt.Errorf("unsupported system attribute %q", k)
			}
		}
	}
	if err := validateDomain(c); err != nil {
		return cid.ID{}, err
	}
	raw := c.Marshal()
	id := cid.NewFromMarshalledContainer(raw)
	var table []byte
	if t != nil {
		if err := validateTable(c, id, *t); err != nil {
			return cid.ID{}, err
		}
		table = t.Marshal()
	}
	a := containerAuth{pub, sig, token, original}
	if err := a.verifyPut(ctx, s, c, raw, table, eaclPub, eaclSig); err != nil {
		return cid.ID{}, err
	}
	m := c.ProtoMessage()
	m.Revision = 1
	var checked container.Container
	if err := checked.FromProtoMessage(m); err != nil {
		return cid.ID{}, err
	}
	key := s.containerKey(id)
	conds := []etcd.Cmp{s.matchesNetwork(),
		etcd.Compare(etcd.Version(key), "=", 0),
		etcd.Compare(etcd.Version(s.prefix+deletionPrefix+id.String()), "=", 0),
	}
	ops := []etcd.Op{etcd.OpPut(key, string(enc.MarshalMessage(m))), etcd.OpPut(s.ownerKey(c.Owner(), id), "")}
	if t != nil {
		ops = append(ops, etcd.OpPut(s.tableKey(id), string(table)), etcd.OpPut(s.replayKey(id, table), ""))
	}
	if name := s.domainKey(c); name != "" {
		conds = append(conds, etcd.Compare(etcd.Version(name), "=", 0))
		ops = append(ops, etcd.OpPut(name, id.String()))
	}
	resp, err := s.kv.Txn(ctx).If(conds...).Then(ops...).Commit()
	if err != nil {
		return cid.ID{}, err
	}
	s.floor.observe(resp.Header.Revision, time.Time{})
	if !resp.Succeeded {
		return cid.ID{}, errors.New("container ID already used or name unavailable")
	}
	return id, nil
}

// Delete removes the descriptor, indexes and ACL in one commit.
func (s *Store) Delete(ctx context.Context, id cid.ID, pub, sig, token, original []byte) error {
	c, rev, err := s.Objects(0).loadContainer(ctx, id)
	if err != nil {
		return err
	}
	a := containerAuth{pub, sig, token, original}
	if err := a.verifyDelete(ctx, s, c, id); err != nil {
		return err
	}
	if err := checkUnlocked(c); err != nil {
		return err
	}
	ops := []etcd.Op{
		etcd.OpDelete(s.containerKey(id)),
		etcd.OpDelete(s.ownerKey(c.Owner(), id)),
		etcd.OpDelete(s.tableKey(id)),
		etcd.OpDelete(s.prefix + "quotas/containers/" + id.String()),
		etcd.OpPut(s.prefix+deletionPrefix+id.String(), s.id),
		etcd.OpDelete(s.prefix+"used/"+id.String()+"/", etcd.WithPrefix()),
	}
	if name := s.domainKey(c); name != "" {
		ops = append(ops, etcd.OpDelete(name))
	}
	return s.commitContainer(ctx, id, rev, nil, ops...)
}

// commitContainer serializes all mutations against the exact descriptor read
// for authorization. Legacy updates do not sign a revision, so remember their
// signed payload to prevent a replay from reverting subsequent changes.
func (s *Store) commitContainer(ctx context.Context, id cid.ID, rev int64, legacy []byte, ops ...etcd.Op) error {
	conds := []etcd.Cmp{s.matchesNetwork(), etcd.Compare(etcd.ModRevision(s.containerKey(id)), "=", rev)}
	if legacy != nil {
		k := s.replayKey(id, legacy)
		conds = append(conds, etcd.Compare(etcd.Version(k), "=", 0))
		ops = append(ops, etcd.OpPut(k, ""))
	}
	r, err := s.kv.Txn(ctx).If(conds...).Then(ops...).Commit()
	if err != nil {
		return err
	}
	s.floor.observe(r.Header.Revision, time.Time{})
	if !r.Succeeded {
		return apistatus.NewContainerRevisionMismatch("container changed or request already applied")
	}
	return nil
}

func (s *Store) updateContainer(ctx context.Context, id cid.ID, rev int64, m *pc.Container, legacy []byte, ops ...etcd.Op) error {
	m.Revision++
	var c container.Container
	if err := c.FromProtoMessage(m); err != nil {
		return err
	}
	return s.commitContainer(ctx, id, rev, legacy, append(ops, etcd.OpPut(s.containerKey(id), string(enc.MarshalMessage(m))))...)
}

// GetEACL returns the current extended ACL.
func (s *Store) GetEACL(id cid.ID) (eacl.Table, error) {
	return s.Objects(0).GetEACL(id)
}

func validateTable(c container.Container, id cid.ID, t eacl.Table) error {
	if !c.BasicACL().Extendable() {
		return errors.New("container basic ACL forbids extension")
	}
	if t.GetCID() != id || t.Version().Compare(minContainerAPIVersion) < 0 {
		return errors.New("invalid eACL ID or version")
	}
	for _, record := range t.Records() {
		if !utf8.ValidString(record.Comment()) || strings.ContainsRune(record.Comment(), 0) {
			return errors.New("invalid eACL comment")
		}
		for _, target := range record.Targets() {
			if target.Role() == eacl.RoleSystem {
				return errors.New("cannot modify system access")
			}
		}
		for _, filter := range record.Filters() {
			switch filter.Matcher() {
			case eacl.MatchStringEqual, eacl.MatchStringNotEqual:
			case eacl.MatchNotPresent:
				if filter.Value() != "" {
					return errors.New("absence filter has a value")
				}
			case eacl.MatchNumGT, eacl.MatchNumGE, eacl.MatchNumLT, eacl.MatchNumLE:
				if _, ok := new(big.Int).SetString(filter.Value(), 10); !ok {
					return errors.New("invalid numeric filter")
				}
			default:
				return errors.New("unsupported eACL matcher")
			}
		}
	}
	return nil
}

// PutEACL replaces the ACL and increments the descriptor revision atomically.
func (s *Store) PutEACL(ctx context.Context, t eacl.Table, pub, sig, token, original []byte) error {
	id := t.GetCID()
	c, rev, err := s.Objects(0).loadContainer(ctx, id)
	if err != nil {
		return err
	}
	if err := validateTable(c, id, t); err != nil {
		return err
	}
	data := t.Marshal()
	a := containerAuth{pub, sig, token, original}
	modern, err := a.verifyEACL(ctx, s, c, id, data)
	if err != nil {
		return err
	}
	put := etcd.OpPut(s.tableKey(id), string(data))
	if modern {
		// Current requests can also carry a legacy signature over the table.
		// A fresh signed revision can restore it, a payload-only signature cannot.
		return s.updateContainer(ctx, id, rev, c.ProtoMessage(), nil, put, etcd.OpPut(s.replayKey(id, data), ""))
	}
	err = s.updateContainer(ctx, id, rev, c.ProtoMessage(), data, put)
	if !errors.Is(err, apistatus.ErrContainerRevisionMismatch) {
		return err
	}

	// A retry after a lost response is a no-op if the table is still current.
	current, readErr := s.get(ctx, s.tableKey(id))
	if readErr != nil {
		return readErr
	}
	if len(current.Kvs) > 0 && bytes.Equal(current.Kvs[0].Value, data) {
		return nil
	}
	return err
}

func checkUnlocked(c container.Container) error {
	until, err := c.GetLockUntil()
	if err != nil {
		return err
	}
	if until.After(time.Now()) {
		return errors.New("container locked")
	}
	return nil
}
