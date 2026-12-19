package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	pc "github.com/nspcc-dev/neofs-sdk-go/proto/container"
	enc "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	v2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
)

const lockAttribute = "__NEOFS__LOCK_UNTIL"

// SetAttribute updates a mutable attribute.
func (s *Store) SetAttribute(ctx context.Context, id cid.ID, attr, val string, until uint64, pub, sig, token, original []byte) error {
	if val == "" {
		return errors.New("empty attribute value")
	}
	return s.changeAttribute(ctx, id, attr, val, until, containerAuth{pub, sig, token, original})
}

// RemoveAttribute removes a mutable attribute if it exists.
func (s *Store) RemoveAttribute(ctx context.Context, id cid.ID, attr string, until uint64, pub, sig, token, original []byte) error {
	return s.changeAttribute(ctx, id, attr, "", until, containerAuth{pub, sig, token, original})
}

func (s *Store) changeAttribute(ctx context.Context, id cid.ID, attr, val string, until uint64, a containerAuth) error {
	if uint64(time.Now().Unix()) >= until {
		return errors.New("expired container attribute request")
	}
	c, rev, err := s.Objects(0).loadContainer(ctx, id)
	if err != nil {
		return err
	}
	legacy, err := a.verifyAttribute(ctx, s, c, id, attr, val, until)
	if err != nil {
		return err
	}
	if err = validateAttribute(c, attr, val); err != nil {
		return err
	}
	m := c.ProtoMessage()
	i := slices.IndexFunc(m.Attributes, func(p *pc.Container_Attribute) bool { return p.Key == attr })
	if val == "" {
		if i < 0 {
			if legacy != nil {
				return s.commitContainer(ctx, id, rev, legacy)
			}
			return nil
		}
		m.Attributes = slices.Delete(m.Attributes, i, i+1)
	} else if i >= 0 {
		m.Attributes[i].Value = val
	} else {
		m.Attributes = append(m.Attributes, &pc.Container_Attribute{Key: attr, Value: val})
	}
	return s.updateContainer(ctx, id, rev, m, legacy)
}

func (a containerAuth) verifyAttribute(ctx context.Context, s *Store, c container.Container, id cid.ID, attr, val string, until uint64) ([]byte, error) {
	if val == "" {
		if err := a.authorize(ctx, s, c.Owner(), id, session.VerbContainerRemoveAttribute, v2.VerbContainerRemoveAttribute); err != nil {
			return nil, err
		}
		if len(a.original) == 0 {
			data := enc.MarshalMessage(&pc.RemoveAttributeRequest_Body_Parameters{ContainerId: id.ProtoMessage(), Attribute: attr, ValidUntil: until})
			return data, a.verifyLegacy(data)
		}
		var req pc.RemoveAttributeV2Request
		if err := enc.UnmarshalMessage(a.original, &req); err != nil {
			return nil, err
		}
		b := req.GetBody()
		if !bytes.Equal(b.GetContainerId().GetValue(), id[:]) || b.Attribute != attr || req.MetaHeader.GetValidUntilTime() != until {
			return nil, errors.New("inconsistent attribute removal request")
		}
		if err := checkRevision(c, b.ContainerRevision); err != nil {
			return nil, err
		}
		return nil, verifyContainerRequest(s, a, &req, pc.ContainerService_RemoveAttributeV2_FullMethodName, nil)
	}
	if err := a.authorize(ctx, s, c.Owner(), id, session.VerbContainerSetAttribute, v2.VerbContainerSetAttribute); err != nil {
		return nil, err
	}
	if len(a.original) == 0 {
		data := enc.MarshalMessage(&pc.SetAttributeRequest_Body_Parameters{ContainerId: id.ProtoMessage(), Attribute: attr, Value: val, ValidUntil: until})
		return data, a.verifyLegacy(data)
	}
	var req pc.SetAttributeV2Request
	if err := enc.UnmarshalMessage(a.original, &req); err != nil {
		return nil, err
	}
	b := req.GetBody()
	if !bytes.Equal(b.GetContainerId().GetValue(), id[:]) || b.Attribute != attr || b.Value != val || req.MetaHeader.GetValidUntilTime() != until {
		return nil, errors.New("inconsistent attribute update request")
	}
	if err := checkRevision(c, b.ContainerRevision); err != nil {
		return nil, err
	}
	return nil, verifyContainerRequest(s, a, &req, pc.ContainerService_SetAttributeV2_FullMethodName, nil)
}

func validateAttribute(c container.Container, attr, val string) error {
	switch attr {
	case lockAttribute:
		if val == "" {
			return checkUnlocked(c)
		}
		prev, err := c.GetLockUntil()
		if err != nil {
			return err
		}
		until, err := strconv.ParseInt(val, 10, 64)
		if err != nil || until <= 0 || until <= prev.Unix() {
			return errors.New("invalid or non-increasing lock deadline")
		}
	case "CORS":
		if val != "" {
			var rules []struct {
				AllowedMethods, AllowedOrigins, AllowedHeaders, ExposeHeaders []string
				MaxAgeSeconds                                                 uint64
			}
			if json.Unmarshal([]byte(val), &rules) != nil || rules == nil {
				return errors.New("invalid CORS policy")
			}
			for _, r := range rules {
				if len(r.AllowedMethods) == 0 || len(r.AllowedOrigins) == 0 {
					return errors.New("invalid CORS rule")
				}
				for _, method := range r.AllowedMethods {
					switch method {
					case "HEAD", "GET", "PUT", "DELETE", "POST":
					default:
						return errors.New("invalid CORS method")
					}
				}
				for _, items := range [][]string{r.AllowedHeaders, r.AllowedOrigins} {
					for _, item := range items {
						if item == "" || strings.Count(item, "*") > 1 {
							return errors.New("invalid CORS origin or header")
						}
					}
				}
				if slices.Contains(r.ExposeHeaders, "") || slices.Contains(r.ExposeHeaders, "*") {
					return errors.New("invalid CORS exposed header")
				}
			}
		}
	case "S3_TAGS":
		if val != "" {
			var tags map[string]string
			if json.Unmarshal([]byte(val), &tags) != nil || tags == nil {
				return errors.New("invalid S3 tags")
			}
			for k, v := range tags {
				if k == "" || v == "" {
					return errors.New("empty tag key or value")
				}
			}
		}
	case "S3_SETTINGS", "S3_NOTIFICATIONS":
		if val != "" {
			var obj map[string]json.RawMessage
			if json.Unmarshal([]byte(val), &obj) != nil || obj == nil {
				return errors.New("invalid S3 attributes")
			}
		}
	default:
		return errors.New("attribute is immutable")
	}
	return nil
}
