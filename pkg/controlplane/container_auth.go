package controlplane

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"time"

	icrypto "github.com/nspcc-dev/neofs-node/internal/crypto"
	"github.com/nspcc-dev/neofs-node/pkg/services/util"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	pc "github.com/nspcc-dev/neofs-sdk-go/proto/container"
	enc "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	v2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
)

// The API verifies request integrity, but the catalog must also bind the
// signer to the owner or to an authorized session key.
type containerAuth struct {
	pub, sig, token, original []byte
}

type noNames struct{}

func (noNames) HasUser(string, user.ID) (bool, error) {
	return false, errors.New("NNS session subjects are unsupported")
}

func (a containerAuth) authorize(ctx context.Context, s *Store, owner user.ID, id cid.ID, verb session.ContainerVerb, op v2.Verb) error {
	var key neofsecdsa.PublicKeyRFC6979
	if len(a.pub) != key.MaxEncodedSize() {
		return errors.New("expected a compressed ECDSA public key")
	}
	if err := key.Decode(a.pub); err != nil {
		return fmt.Errorf("container signer: %w", err)
	}
	signer := user.NewFromECDSAPublicKey(ecdsa.PublicKey(key))
	if len(a.token) == 0 {
		if signer != owner {
			return errors.New("container signer is not the owner")
		}
		return nil
	}
	var token v2.Token
	if token.Unmarshal(a.token) == nil {
		if err := token.Validate(noNames{}); err != nil {
			return err
		}
		if err := icrypto.AuthenticateTokenV2(&token, nil); err != nil {
			return err
		}
		if token.OriginalIssuer() != owner || !token.ValidAt(time.Now()) || !token.AssertContainer(op, id) {
			return errors.New("unauthorized container session v2")
		}
		ok, err := token.AssertAuthority(signer, noNames{})
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("unauthorized container session signer")
		}
		return nil
	}
	var legacy session.Container
	if err := legacy.Unmarshal(a.token); err != nil {
		return err
	}
	if err := icrypto.AuthenticateToken(&legacy, nil); err != nil {
		return err
	}
	clock, _, err := s.readNetwork(ctx)
	if err != nil {
		return err
	}
	if legacy.Issuer() != owner || !legacy.ValidAt(clock.Epoch) || !legacy.AssertVerb(verb) ||
		(!id.IsZero() && !legacy.AppliedTo(id)) || !legacy.AssertAuthKey(&key) {
		return errors.New("unauthorized container session")
	}
	return nil
}

func (a containerAuth) verifyLegacy(data []byte) error {
	if !neofscrypto.NewSignatureFromRawKey(neofscrypto.ECDSA_DETERMINISTIC_SHA256, a.pub, a.sig).Verify(data) {
		return errors.New("invalid container payload signature")
	}
	return nil
}

// Since 2.29 the owner's signature covers the full request, including the
// method, network magic and session. Older clients sign the payload separately.
func verifyContainerRequest[B enc.Message](s *Store, a containerAuth, req neofscrypto.SignedRequest[B], method string, legacy []byte) error {
	mh := req.GetMetaHeader()
	if !util.NewSignatureSchemeRequest(mh) {
		if legacy == nil {
			return errors.New("missing signed container request")
		}
		return a.verifyLegacy(legacy)
	}
	if err := util.VerifyRequestValidityTime(time.Now(), mh); err != nil {
		return err
	}
	sig := req.GetVerifyHeader().GetRequestSignature()
	if sig == nil || !bytes.Equal(sig.Key, a.pub) || !bytes.Equal(sig.Sign, a.sig) {
		return errors.New("inconsistent container signature")
	}
	var token []byte
	if mh.SessionTokenV2 != nil {
		if mh.SessionToken != nil {
			return errors.New("ambiguous session")
		}
		token = enc.MarshalMessage(mh.SessionTokenV2)
	} else if mh.SessionToken != nil {
		token = enc.MarshalMessage(mh.SessionToken)
	}
	if !bytes.Equal(token, a.token) {
		return errors.New("inconsistent container session")
	}
	return neofscrypto.VerifyRequest(req, uint64(s.settings.Magic), method, nil)
}

func checkRevision(c container.Container, rev uint64) error {
	if c.Revision() != rev {
		return apistatus.NewContainerRevisionMismatch(fmt.Sprintf("requested %d, current %d", rev, c.Revision()))
	}
	return nil
}

func (a containerAuth) verifyPut(ctx context.Context, s *Store, c container.Container, data, table, eaclPub, eaclSig []byte) error {
	if err := a.authorize(ctx, s, c.Owner(), cid.ID{}, session.VerbContainerPut, v2.VerbContainerPut); err != nil {
		return err
	}
	var req pc.PutRequest
	if len(a.original) > 0 {
		if err := enc.UnmarshalMessage(a.original, &req); err != nil {
			return err
		}
		body := req.GetBody()
		if !bytes.Equal(enc.MarshalMessage(body.GetContainer()), data) ||
			(body.GetEacl() != nil) != (table != nil) ||
			!bytes.Equal(enc.MarshalMessage(body.GetEacl()), table) {
			return errors.New("inconsistent container creation request")
		}
	}
	if err := verifyContainerRequest(s, a, &req, pc.ContainerService_Put_FullMethodName, data); err != nil {
		return err
	}
	if table == nil {
		return nil
	}
	if !util.NewSignatureSchemeRequest(req.MetaHeader) {
		a.pub, a.sig = eaclPub, eaclSig
		if err := a.verifyLegacy(table); err != nil {
			return err
		}
	}
	if len(a.token) > 0 {
		var t v2.Token
		if t.Unmarshal(a.token) != nil {
			return errors.New("initial eACL requires a v2 session")
		}
	}
	return a.authorize(ctx, s, c.Owner(), cid.ID{}, session.VerbContainerSetEACL, v2.VerbContainerSetEACL)
}

func (a containerAuth) verifyDelete(ctx context.Context, s *Store, c container.Container, id cid.ID) error {
	if err := a.authorize(ctx, s, c.Owner(), id, session.VerbContainerDelete, v2.VerbContainerDelete); err != nil {
		return err
	}
	var req pc.DeleteRequest
	if len(a.original) > 0 {
		if err := enc.UnmarshalMessage(a.original, &req); err != nil {
			return err
		}
		if !bytes.Equal(req.GetBody().GetContainerId().GetValue(), id[:]) {
			return errors.New("inconsistent deletion request")
		}
	}
	return verifyContainerRequest(s, a, &req, pc.ContainerService_Delete_FullMethodName, id[:])
}

func (a containerAuth) verifyEACL(ctx context.Context, s *Store, c container.Container, id cid.ID, data []byte) (bool, error) {
	if err := a.authorize(ctx, s, c.Owner(), id, session.VerbContainerSetEACL, v2.VerbContainerSetEACL); err != nil {
		return false, err
	}
	var req pc.SetExtendedACLRequest
	if len(a.original) > 0 {
		if err := enc.UnmarshalMessage(a.original, &req); err != nil {
			return false, err
		}
		if !bytes.Equal(enc.MarshalMessage(req.GetBody().GetEacl()), data) {
			return false, errors.New("inconsistent eACL request")
		}
		// SetExtendedACL carries the signed container revision from API 2.27.
		v := req.MetaHeader.GetVersion()
		if v.GetMajor() > 2 || (v.GetMajor() == 2 && v.GetMinor() >= 27) {
			if err := checkRevision(c, req.Body.ContainerRevision); err != nil {
				return false, err
			}
		}
	}
	return util.NewSignatureSchemeRequest(req.MetaHeader), verifyContainerRequest(s, a, &req, pc.ContainerService_SetExtendedACL_FullMethodName, data)
}
