package events

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"notification-service/internal/chain"
)

// TransferKind is what moved.
type TransferKind string

const (
	TransferNative TransferKind = "native" // the chain's own coin (ETH, SOL, BTC)
	TransferToken  TransferKind = "token"  // fungible token (ERC-20, SPL)
	TransferNFT    TransferKind = "nft"    // non-fungible (ERC-721, ERC-1155, Metaplex)
)

const (
	TransferBatchVersion = 1
	// TransferBatchType is the message type (mq.Message.Type) of a TransferBatch.
	TransferBatchType = "transfers.v1"
)

// TransferBatch carries every transfer of one block; a block without
// transfers publishes no batch. The consumer picks the ones that touch a
// watched address. One message per block keeps the block's facts in one
// place and lets the consumer insert them in one transaction.
//
// v1 is final: the block service processes only blocks its chain considers
// final (the scanner follows a "finalized" or "safe" head), so a batch is
// never corrected or withdrawn. Reporting transfers earlier, with
// corrections after a reorg, would be a new version.
type TransferBatch struct {
	V           int        `json:"v"`
	Chain       string     `json:"chain"` // CAIP-2
	BlockNumber uint64     `json:"block_number"`
	BlockHash   string     `json:"block_hash"`
	BlockTime   time.Time  `json:"block_time"`
	Transfers   []Transfer `json:"transfers"`
}

// Transfer is one movement of value, in the chain's canonical forms
// (lowercase 0x-hex on EVM). Optional fields are "" when absent; the
// consumer stores them as NULL.
type Transfer struct {
	// Deterministic and built only from facts that survive reorgs and
	// redeliveries (no block hash or number), prefixed with the chain. The
	// dedup key in user_transactions. On EVM it is built by EVMNativeEventID
	// or EVMLogEventID, and starts with "<chain>:<tx_id>:".
	EventID string       `json:"event_id"`
	TxID    string       `json:"tx_id"` // tx hash / signature
	Kind    TransferKind `json:"kind"`
	From    string       `json:"from,omitempty"` // "" when the chain has no single sender (UTXO); required on EVM
	To      string       `json:"to"`
	Asset   string       `json:"asset,omitempty"`    // token contract / mint; "" for native
	TokenID string       `json:"token_id,omitempty"` // NFT id where the chain has one (decimal on EVM)
	// Raw units (wei, lamports, sats) as a decimal string: uint256 does not fit
	// any Go integer or JSON number safely. "1" for an ERC-721 transfer.
	Value string `json:"value"`
	// Chain-specific facts for display only (log index, token standard,
	// instruction index, memo). A JSON object, or omitted.
	Details json.RawMessage `json:"details,omitempty"`
}

// EVMNativeEventID is the event id of a transaction's own value transfer
// (tx.value > 0): "<chain>:<txHash>:native".
func EVMNativeEventID(chainID, txHash string) string {
	return chainID + ":" + txHash + ":native"
}

// EVMLogEventID is the event id of a transfer emitted as a log (ERC-20,
// ERC-721, ERC-1155): "<chain>:<txHash>:log:<i>", where i is the log's
// position in its transaction's receipt (0 for the tx's first log).
//
// Not the log's logIndex, which counts across the whole block: if the
// transaction is included in another block after a reorg, logIndex changes
// and the same transfer would get a new id. Its position in the receipt
// stays the same. (The block-wide logIndex can go into Details.)
func EVMLogEventID(chainID, txHash string, i uint) string {
	return chainID + ":" + txHash + ":log:" + strconv.FormatUint(uint64(i), 10)
}

// Validate checks the batch against the v1 contract. Errors wrap ErrInvalid.
func (b TransferBatch) Validate() error { return wrapInvalid(b.validate()) }

func (b TransferBatch) validate() error {
	if b.V != TransferBatchVersion {
		return invalid("v: unsupported version %d (want %d)", b.V, TransferBatchVersion)
	}
	if err := checkChain(b.Chain); err != nil {
		return err
	}
	if b.BlockNumber > math.MaxInt64 { // stored as BIGINT
		return invalid("block_number: %d out of range", b.BlockNumber)
	}
	if err := checkHash(b.Chain, "block_hash", b.BlockHash); err != nil {
		return err
	}
	if b.BlockTime.IsZero() {
		return invalid("block_time: missing")
	}
	if len(b.Transfers) == 0 {
		return invalid("transfers: empty (publish nothing instead)")
	}
	seen := make(map[string]bool, len(b.Transfers))
	for i, t := range b.Transfers {
		if err := t.validate(b.Chain); err != nil {
			return fmt.Errorf("transfers[%d]: %w", i, err)
		}
		if seen[t.EventID] {
			return invalid("transfers[%d]: duplicate event_id %q", i, t.EventID)
		}
		seen[t.EventID] = true
	}
	return nil
}

func (t Transfer) validate(chainID string) error {
	if rest, ok := strings.CutPrefix(t.EventID, chainID+":"); !ok || rest == "" || !textRe.MatchString(t.EventID) {
		return invalid("event_id: %q must start with %q", t.EventID, chainID+":")
	}
	if err := checkHash(chainID, "tx_id", t.TxID); err != nil {
		return err
	}
	// An id that names another transaction would deduplicate the wrong
	// transfers. Non-EVM formats aren't fixed yet, so only EVM is checked.
	if chain.IsEVM(chainID) && !strings.HasPrefix(t.EventID, chainID+":"+t.TxID+":") {
		return invalid("event_id: %q must start with %q", t.EventID, chainID+":"+t.TxID+":")
	}
	if t.From != "" {
		if err := checkAddress(chainID, "from", t.From); err != nil {
			return err
		}
	} else if chain.IsEVM(chainID) {
		return invalid("from: required on %s", chainID)
	}
	if err := checkAddress(chainID, "to", t.To); err != nil {
		return err
	}

	switch t.Kind {
	case TransferNative:
		if t.Asset != "" || t.TokenID != "" {
			return invalid("asset, token_id: must be empty for kind %q", t.Kind)
		}
	case TransferToken, TransferNFT:
		if err := checkAddress(chainID, "asset", t.Asset); err != nil {
			return err
		}
		if t.Kind == TransferToken && t.TokenID != "" {
			return invalid("token_id: must be empty for kind %q", t.Kind)
		}
		// EVM NFTs are identified by (contract, token id); elsewhere (Solana)
		// the mint itself is the NFT and there is no token id.
		if t.Kind == TransferNFT && chain.IsEVM(chainID) && t.TokenID == "" {
			return invalid("token_id: required for kind %q on %s", t.Kind, chainID)
		}
	default:
		return invalid("kind: unknown %q", t.Kind)
	}
	if t.TokenID != "" {
		re := textRe
		if chain.IsEVM(chainID) {
			re = decimalRe
		}
		if !re.MatchString(t.TokenID) {
			return invalid("token_id: %q is not valid on %s", t.TokenID, chainID)
		}
	}

	if !decimalRe.MatchString(t.Value) {
		return invalid("value: %q is not a non-negative decimal integer", t.Value)
	}
	if len(t.Details) > 0 {
		d := bytes.TrimSpace(t.Details)
		if len(d) == 0 || d[0] != '{' || !json.Valid(d) {
			return invalid("details: must be a JSON object")
		}
	}
	return nil
}
