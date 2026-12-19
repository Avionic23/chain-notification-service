package events

import "math"

// BlockReason says why a block is (re)published.
type BlockReason string

const (
	BlockNew    BlockReason = "new"    // first time: the scanner reached it
	BlockReorg  BlockReason = "reorg"  // the canonical block changed; ReorgID says which reorg
	BlockReplay BlockReason = "replay" // republished on purpose (backfill, bug fix)
)

const (
	BlockVersion = 1
	// BlockType is the message type (mq.Message.Type) of a BlockEvent.
	BlockType = "block.v1"
)

// BlockEvent asks the block service to process one block. The scanner only
// knows the number; the block service fetches the block itself.
type BlockEvent struct {
	V      int         `json:"v"`
	Chain  string      `json:"chain"` // CAIP-2, e.g. "eip155:1"
	Number uint64      `json:"number"`
	Reason BlockReason `json:"reason"`
	// Expected hash, when the producer knows it (reorg/replay of a known block).
	// The block service fetches by hash then, so it cannot process a different fork.
	Hash string `json:"hash,omitempty"`
	// reorg_events.id; set only with Reason reorg.
	ReorgID int64 `json:"reorg_id,omitempty"`
}

// Validate checks the event against the v1 contract. Errors wrap ErrInvalid.
func (e BlockEvent) Validate() error { return wrapInvalid(e.validate()) }

func (e BlockEvent) validate() error {
	if e.V != BlockVersion {
		return invalid("v: unsupported version %d (want %d)", e.V, BlockVersion)
	}
	if err := checkChain(e.Chain); err != nil {
		return err
	}
	if e.Number > math.MaxInt64 { // stored as BIGINT
		return invalid("number: %d out of range", e.Number)
	}
	switch e.Reason {
	case BlockNew, BlockReplay:
		if e.ReorgID != 0 {
			return invalid("reorg_id: only allowed with reason %q", BlockReorg)
		}
	case BlockReorg:
		if e.ReorgID <= 0 {
			return invalid("reorg_id: required with reason %q", BlockReorg)
		}
	default:
		return invalid("reason: unknown %q", e.Reason)
	}
	if e.Hash != "" {
		if err := checkHash(e.Chain, "hash", e.Hash); err != nil {
			return err
		}
	}
	return nil
}
