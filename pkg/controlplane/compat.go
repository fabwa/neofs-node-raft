package controlplane

import (
	"errors"

	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	"github.com/nspcc-dev/neo-go/pkg/util"
)

// The API validators also accept identities that require contract execution.
// Reject these explicitly. There is no alternate interpretation of an N3 signature.
var errRequiresChain = errors.New("contract execution and NNS are unavailable on an etcd network")

// InvokeContainedScript rejects requests that need an N3 witness.
func (*Store) InvokeContainedScript(*transaction.Transaction, *block.Header, *trigger.Type, *bool) (*result.Invoke, error) {
	return nil, errRequiresChain
}

// HasUserInNNS rejects name-based user resolution.
func (*Store) HasUserInNNS(string, util.Uint160) (bool, error) { return false, errRequiresChain }

// GetEpochBlock rejects historic contract execution by epoch.
func (*Store) GetEpochBlock(uint64) (uint32, error) { return 0, errRequiresChain }

// GetEpochBlockByTime rejects historic contract execution by time.
func (*Store) GetEpochBlockByTime(uint32) (uint32, error) { return 0, errRequiresChain }
