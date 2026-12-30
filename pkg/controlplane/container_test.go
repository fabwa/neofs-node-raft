package controlplane

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	service "github.com/nspcc-dev/neofs-node/pkg/services/container"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	"github.com/nspcc-dev/neofs-sdk-go/container/acl"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	pc "github.com/nspcc-dev/neofs-sdk-go/proto/container"
	enc "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	ps "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	v2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var (
	_ service.Contract         = (*Store)(nil)
	_ containercore.Source     = (*Store)(nil)
	_ containercore.EACLSource = (*Store)(nil)
)

func catalogContainer(t *testing.T, owner user.ID) container.Container {
	t.Helper()
	var p netmap.PlacementPolicy
	require.NoError(t, p.DecodeString("REP 1"))
	var c container.Container
	c.Init()
	c.SetOwner(owner)
	c.SetBasicACL(acl.PrivateExtended)
	c.SetPlacementPolicy(p)
	return c
}

func catalogSign(t *testing.T, u usertest.UserSigner, b []byte) []byte {
	t.Helper()
	sig, err := u.RFC6979.Sign(b)
	require.NoError(t, err)
	return sig
}

func TestCatalogLifecycle(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	owner, other := usertest.User(), usertest.User()
	c := catalogContainer(t, owner.ID)
	var d container.Domain
	d.SetName("archive")
	c.WriteDomain(d)
	id := cid.NewFromMarshalledContainer(c.Marshal())
	put := func(u usertest.UserSigner) (cid.ID, error) {
		return s.Put(ctx, c, u.PublicKeyBytes, catalogSign(t, u, c.Marshal()), nil, nil, nil, nil, nil)
	}
	_, err := put(other)
	require.EqualError(t, err, "container signer is not the owner")
	got, err := put(owner)
	require.NoError(t, err)
	require.Equal(t, id, got)
	_, err = put(owner)
	require.EqualError(t, err, "container ID already used or name unavailable")
	got, err = s.ResolveContainer("archive.container")
	require.NoError(t, err)
	require.Equal(t, id, got)
	for _, userID := range []user.ID{owner.ID, {}} {
		list, err := s.List(userID)
		require.NoError(t, err)
		require.Equal(t, []cid.ID{id}, list)
	}
	list, err := s.List(other.ID)
	require.NoError(t, err)
	require.Empty(t, list)
	_, err = s.GetEACL(id)
	require.ErrorIs(t, err, apistatus.ErrEACLNotFound)
	table := eacl.NewTableForContainer(id, nil)
	set := func(u usertest.UserSigner) error {
		return s.PutEACL(ctx, table, u.PublicKeyBytes, catalogSign(t, u, table.Marshal()), nil, nil)
	}
	require.EqualError(t, set(other), "container signer is not the owner")
	require.NoError(t, set(owner))
	require.NoError(t, set(owner)) // retry leaves the revision unchanged
	read, err := s.GetEACL(id)
	require.NoError(t, err)
	require.Equal(t, table.Marshal(), read.Marshal())
	stored, err := s.Get(id)
	require.NoError(t, err)
	require.EqualValues(t, 2, stored.Revision())
	require.EqualError(t, s.Delete(ctx, id, other.PublicKeyBytes, catalogSign(t, other, id[:]), nil, nil),
		"container signer is not the owner")
	require.NoError(t, s.Delete(ctx, id, owner.PublicKeyBytes, catalogSign(t, owner, id[:]), nil, nil))
	_, err = s.Get(id)
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
	_, err = s.GetEACL(id)
	require.ErrorIs(t, err, apistatus.ErrEACLNotFound)
	_, err = s.ResolveContainer("archive.container")
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
	list, err = s.List(owner.ID)
	require.NoError(t, err)
	require.Empty(t, list)
	_, err = put(owner)
	require.EqualError(t, err, "container ID already used or name unavailable")
}

func catalogMeta() *ps.RequestMetaHeader {
	return &ps.RequestMetaHeader{Version: version.New(2, 29).ProtoMessage(), ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix())}
}

func TestCatalogSignedWrites(t *testing.T) {
	s := catalogStore(t)
	ctx := t.Context()
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id := cid.NewFromMarshalledContainer(c.Marshal())
	table := eacl.NewTableForContainer(id, nil)
	putSignedContainer(t, s, owner, c, table)
	stored, err := s.Get(id)
	require.NoError(t, err)
	require.EqualValues(t, 1, stored.Revision())
	_, err = s.GetEACL(id)
	require.NoError(t, err)
	results := make(chan error, 2)
	for _, val := range []string{`{"a":"1"}`, `{"b":"2"}`} {
		update := &pc.SetAttributeV2Request{
			Body:       &pc.SetAttributeV2Request_Body{ContainerId: id.ProtoMessage(), ContainerRevision: 1, Attribute: "S3_TAGS", Value: val},
			MetaHeader: catalogMeta(),
		}
		vh, err := neofscrypto.SignRequest(owner.RFC6979, update, uint64(s.settings.Magic), pc.ContainerService_SetAttributeV2_FullMethodName, nil)
		require.NoError(t, err)
		update.VerifyHeader = vh
		raw, err := proto.Marshal(update)
		require.NoError(t, err)
		sig := vh.RequestSignature
		go func() {
			results <- s.SetAttribute(ctx, id, "S3_TAGS", val, update.MetaHeader.ValidUntilTime, sig.Key, sig.Sign, nil, raw)
		}()
	}
	first, second := <-results, <-results
	require.NotEqual(t, first == nil, second == nil, "first %v, second %v", first, second)
	if first == nil {
		first = second
	}
	require.ErrorIs(t, first, apistatus.ErrContainerRevisionMismatch)
	stored, err = s.Get(id)
	require.NoError(t, err)
	require.EqualValues(t, 2, stored.Revision())
	require.NotEmpty(t, stored.Attribute("S3_TAGS"))
	until := catalogMeta().ValidUntilTime
	data := enc.MarshalMessage(&pc.RemoveAttributeRequest_Body_Parameters{ContainerId: id.ProtoMessage(), Attribute: "S3_TAGS", ValidUntil: until})
	require.NoError(t, s.RemoveAttribute(ctx, id, "S3_TAGS", until, owner.PublicKeyBytes, catalogSign(t, owner, data), nil, nil))
	stored, err = s.Get(id)
	require.NoError(t, err)
	require.Empty(t, stored.Attribute("S3_TAGS"))
	require.EqualValues(t, 3, stored.Revision())
}

func TestCatalogSession(t *testing.T) {
	owner, delegate, other := usertest.User(), usertest.User(), usertest.User()
	now := time.Now()
	session := func(container cid.ID, verb v2.Verb) []byte {
		t.Helper()
		token := v2.Token{Lifetime: v2.NewLifetime(now.Add(-time.Minute), now.Add(-time.Minute), now.Add(time.Hour))}
		require.NoError(t, token.AddSubject(v2.NewTargetUser(delegate.ID)))
		op, err := v2.NewContext(container, []v2.Verb{verb})
		require.NoError(t, err)
		require.NoError(t, token.AddContext(op))
		require.NoError(t, token.Sign(owner.RFC6979))
		return token.Marshal()
	}
	c := catalogContainer(t, owner.ID)
	id := cid.NewFromMarshalledContainer(c.Marshal())
	s := new(Store)

	put := containerAuth{pub: delegate.PublicKeyBytes, sig: catalogSign(t, delegate, c.Marshal()), token: session(cid.ID{}, v2.VerbContainerPut)}
	require.NoError(t, put.verifyPut(t.Context(), s, c, c.Marshal(), nil, nil, nil))

	// Deletion signs the container ID. The signature is valid in every case
	// below, so only the session can be the reason for a refusal.
	remove := func(token []byte) error {
		a := containerAuth{pub: delegate.PublicKeyBytes, sig: catalogSign(t, delegate, id[:]), token: token}
		return a.verifyDelete(t.Context(), s, c, id)
	}
	require.NoError(t, remove(session(id, v2.VerbContainerDelete)))
	require.EqualError(t, remove(put.token), "unauthorized container session v2")
	wrong := cid.NewFromMarshalledContainer([]byte("other"))
	require.EqualError(t, remove(session(wrong, v2.VerbContainerDelete)), "unauthorized container session v2")

	put.pub, put.sig = other.PublicKeyBytes, catalogSign(t, other, c.Marshal())
	require.EqualError(t, put.verifyPut(t.Context(), s, c, c.Marshal(), nil, nil, nil), "unauthorized container session signer")
}

func TestCatalogLegacySessionAndLock(t *testing.T) {
	s := catalogStore(t)
	owner, delegate := usertest.User(), usertest.User()
	var tok session.Container
	tok.SetID(uuid.New())
	tok.SetAuthKey(delegate.RFC6979.Public())
	tok.SetExp(100)
	tok.ForVerb(session.VerbContainerPut)
	require.NoError(t, tok.Sign(owner.RFC6979))
	c := catalogContainer(t, owner.ID)
	c.SetLockUntil(time.Now().Add(time.Hour))
	ctx := t.Context()
	id, err := s.Put(ctx, c, delegate.PublicKeyBytes, catalogSign(t, delegate, c.Marshal()), tok.Marshal(), nil, nil, nil, nil)
	require.NoError(t, err)
	require.ErrorContains(t, s.Delete(ctx, id, owner.PublicKeyBytes, catalogSign(t, owner, id[:]), nil, nil), "locked")
	require.EqualError(t, validateAttribute(c, lockAttribute, ""), "container locked")
	require.EqualError(t, validateAttribute(c, lockAttribute, "1"), "invalid or non-increasing lock deadline")
	require.EqualError(t, validateAttribute(c, "__NEOFS__NAME", "new"), "attribute is immutable")
}

func putSignedContainer(t *testing.T, s *Store, owner usertest.UserSigner, c container.Container, table eacl.Table) {
	t.Helper()
	ctx := t.Context()
	req := &pc.PutRequest{Body: &pc.PutRequest_Body{Container: c.ProtoMessage(), Eacl: table.ProtoMessage()}, MetaHeader: catalogMeta()}
	vh, err := neofscrypto.SignRequest(owner.RFC6979, req, uint64(s.settings.Magic), pc.ContainerService_Put_FullMethodName, nil)
	require.NoError(t, err)
	req.VerifyHeader = vh
	sig := vh.RequestSignature
	raw, err := proto.Marshal(req)
	require.NoError(t, err)
	_, err = s.Put(ctx, c, sig.Key, sig.Sign, nil, nil, nil, nil, raw)
	require.EqualError(t, err, "inconsistent container creation request")
	_, err = s.Put(ctx, c, sig.Key, sig.Sign, nil, &table, nil, nil, raw)
	require.NoError(t, err)
}

func TestCatalogEACLReplay(t *testing.T) {
	s := catalogStore(t)
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id := cid.NewFromMarshalledContainer(c.Marshal())
	initial := eacl.NewTableForContainer(id, nil)
	updated := eacl.NewTableForContainer(id, []eacl.Record{
		eacl.ConstructRecord(eacl.ActionDeny, eacl.OperationGet, []eacl.Target{eacl.NewTargetByRole(eacl.RoleOthers)}),
	})
	putSignedContainer(t, s, owner, c, initial)
	legacy := func(table eacl.Table) error {
		return s.PutEACL(t.Context(), table, owner.PublicKeyBytes, catalogSign(t, owner, table.Marshal()), nil, nil)
	}
	modern := func(table eacl.Table, rev uint64) error {
		req := &pc.SetExtendedACLRequest{
			Body:       &pc.SetExtendedACLRequest_Body{Eacl: table.ProtoMessage(), ContainerRevision: rev},
			MetaHeader: catalogMeta(),
		}
		vh, err := neofscrypto.SignRequest(owner.RFC6979, req, uint64(s.settings.Magic), pc.ContainerService_SetExtendedACL_FullMethodName, nil)
		require.NoError(t, err)
		req.VerifyHeader = vh
		raw, err := proto.Marshal(req)
		require.NoError(t, err)
		sig := vh.RequestSignature
		return s.PutEACL(t.Context(), table, sig.Key, sig.Sign, nil, raw)
	}
	require.NoError(t, legacy(initial))
	require.NoError(t, modern(updated, 1))
	require.ErrorIs(t, modern(updated, 1), apistatus.ErrContainerRevisionMismatch)
	require.NoError(t, legacy(updated))
	require.ErrorIs(t, legacy(initial), apistatus.ErrContainerRevisionMismatch)
	require.NoError(t, modern(initial, 2))
	require.ErrorIs(t, legacy(updated), apistatus.ErrContainerRevisionMismatch)
	current, err := s.GetEACL(id)
	require.NoError(t, err)
	require.Equal(t, initial.Marshal(), current.Marshal())
	stored, err := s.Get(id)
	require.NoError(t, err)
	require.EqualValues(t, 3, stored.Revision())
}

func TestObjectRequestPolicy(t *testing.T) {
	t.Run("strict", func(t *testing.T) { testObjectRequestPolicy(t, 0) })
	t.Run("bounded", func(t *testing.T) { testObjectRequestPolicy(t, time.Minute) })
}

func testObjectRequestPolicy(t *testing.T, grace time.Duration) {
	s := catalogStore(t)
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id, err := s.Put(t.Context(), c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	require.NoError(t, err)

	src := s.Objects(grace)
	first := containercore.WithPolicySource(t.Context(), src)
	descriptor, err := containercore.Get(first, src, id)
	require.NoError(t, err)
	require.EqualValues(t, 1, descriptor.Revision())

	table := eacl.NewTableForContainer(id, nil)
	require.NoError(t, s.PutEACL(t.Context(), table, owner.PublicKeyBytes, catalogSign(t, owner, table.Marshal()), nil, nil))

	// The revision check and the subsequent ACL check must agree.
	_, err = containercore.GetEACL(first, src, id)
	require.ErrorIs(t, err, apistatus.ErrEACLNotFound)
	second := containercore.WithPolicySource(t.Context(), src)
	read, err := containercore.GetEACL(second, src, id)
	require.NoError(t, err)
	require.Equal(t, table.Marshal(), read.Marshal())
	descriptor, err = containercore.Get(second, src, id)
	require.NoError(t, err)
	require.EqualValues(t, 2, descriptor.Revision())

	// Callers own the returned bytes. A mutation must not affect the next RPC.
	_, encoded, err := src.GetPolicy(id)
	require.NoError(t, err)
	clear(encoded)
	_, encoded, err = src.GetPolicy(id)
	require.NoError(t, err)
	require.Equal(t, table.Marshal(), encoded)

	other := cid.NewFromMarshalledContainer([]byte("other"))
	_, err = containercore.Get(second, src, other)
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
	_, err = containercore.GetEACL(second, s, other)
	require.ErrorIs(t, err, apistatus.ErrEACLNotFound)

	require.NoError(t, s.Delete(t.Context(), id, owner.PublicKeyBytes, catalogSign(t, owner, id[:]), nil, nil))
	third := containercore.WithPolicySource(t.Context(), src)
	_, err = containercore.Get(third, src, id)
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
	_, err = containercore.GetEACL(third, src, id)
	require.ErrorIs(t, err, apistatus.ErrContainerNotFound)
}

// Another storage node can commit an eACL before this node observes its revision.
func TestObjectPolicyCache(t *testing.T) {
	ctx := t.Context()
	s := catalogStore(t)
	peer := newStore(ctx, s.kv, s.prefix, s.settings)
	require.NoError(t, peer.initNetwork(ctx))
	owner := usertest.User()
	c := catalogContainer(t, owner.ID)
	id, err := s.Put(ctx, c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
	require.NoError(t, err)

	src := s.Objects(time.Minute)
	src.CacheTTL = 15 * time.Second
	check := func(rev uint64, acl []byte) {
		t.Helper()
		cnr, table, err := src.GetPolicy(id)
		require.NoError(t, err)
		require.EqualValues(t, rev, cnr.Revision())
		require.Equal(t, acl, table)
	}
	check(1, nil)
	table := eacl.NewTableForContainer(id, nil)
	put := func() {
		t.Helper()
		require.NoError(t, peer.PutEACL(ctx, table, owner.PublicKeyBytes, catalogSign(t, owner, table.Marshal()), nil, nil))
	}
	put()
	check(1, nil)
	// The node's regular epoch poll observes the new revision before expiry.
	_, err = s.Tick(ctx, time.Now())
	require.NoError(t, err)
	check(2, table.Marshal())

	table = eacl.NewTableForContainer(id, []eacl.Record{
		eacl.ConstructRecord(eacl.ActionDeny, eacl.OperationGet, []eacl.Target{eacl.NewTargetByRole(eacl.RoleOthers)}),
	})
	put()
	check(2, eacl.NewTableForContainer(id, nil).Marshal())
	// Without a poll, expiry alone must force a quorum check.
	s.floor.mu.Lock()
	s.floor.confirmed = time.Now().Add(-src.CacheTTL)
	s.floor.mu.Unlock()
	check(3, table.Marshal())
}

func TestContainerDomainValidation(t *testing.T) {
	s := catalogStore(t)
	put := func(name, zone string) error {
		owner := usertest.User()
		c := catalogContainer(t, owner.ID)
		c.SetAttribute("__NEOFS__NAME", name)
		c.SetAttribute("__NEOFS__ZONE", zone)
		_, err := s.Put(t.Context(), c, owner.PublicKeyBytes, catalogSign(t, owner, c.Marshal()), nil, nil, nil, nil, nil)
		return err
	}
	for _, name := range []string{"photos", "photos.team-a", "Photos.b", "access-box-storage", strings.Repeat("a", 63)} {
		require.NoError(t, put(name, "container"), name)
	}
	require.NoError(t, put("other", "zone"))
	// Console namespaces stay resolvable.
	_, err := s.ResolveContainer("photos.team-a.container")
	require.NoError(t, err)

	for _, name := range []string{".a", "a.", "a..b", "a.b.c", "a b", "a_b", "-a", "a-", "a/b", "ä", strings.Repeat("a", 64)} {
		require.ErrorContains(t, put(name, "container"), "invalid container domain name", name)
	}
	// This would claim the name of bucket "a" in namespace "b".
	require.ErrorContains(t, put("a", "b.container"), "invalid container domain zone")
}
