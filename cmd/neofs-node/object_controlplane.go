package main

import (
	"math"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
)

// Private networks have no on-chain quota accounting. The per-object size
// limit still applies independently of these aggregate limits.
type unlimitedQuotas struct{}

func (unlimitedQuotas) AvailableQuotasLeft(cid.ID, user.ID) (uint64, uint64, error) {
	return math.MaxUint64, math.MaxUint64, nil
}
