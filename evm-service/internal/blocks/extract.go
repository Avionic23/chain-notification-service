// Package blocks is the EVM block service: it turns each block the scanner
// announces into the transfer events of that block.
package blocks

import (
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"

	"notification-service/evm-service/internal/rpc"
	"notification-service/internal/events"
)

// Transfer(address indexed from, address indexed to, uint256 value) in
// ERC-20, and the same signature with the third argument indexed (tokenId)
// in ERC-721.
var transferTopic = crypto.Keccak256Hash([]byte("Transfer(address,address,uint256)"))

// Extract returns the transfers of b as a batch, or false when b has none.
//
// It reports:
//   - native transfers: a successful transaction with a value
//   - ERC-20 transfers with a non-zero value
//   - ERC-721 transfers
//
// It doesn't report what it can't see or what moves nothing: reverted
// transactions (their value and logs are undone), zero-value token
// transfers (used to plant look-alike addresses in a wallet's history),
// ETH sent by contracts (needs traces) and ERC-1155 transfers (not yet).
// Logs that don't follow the standards are skipped, not errors: any
// contract can emit anything. Whether a token is worth notifying about is
// decided downstream (assets.is_spam), not here.
func Extract(chainID string, b rpc.Block) (events.TransferBatch, bool) {
	var out []events.Transfer
	for _, tx := range b.Txs {
		if tx.Status != types.ReceiptStatusSuccessful {
			continue
		}
		txHash := tx.Hash.Hex()
		if t, ok := nativeTransfer(chainID, txHash, tx); ok {
			out = append(out, t)
		}
		for i, l := range tx.Logs {
			if t, ok := logTransfer(chainID, txHash, uint(i), l); ok {
				out = append(out, t)
			}
		}
	}
	if len(out) == 0 {
		return events.TransferBatch{}, false
	}
	return events.TransferBatch{
		V:           events.TransferBatchVersion,
		Chain:       chainID,
		BlockNumber: b.Number,
		BlockHash:   b.Hash.Hex(),
		BlockTime:   time.Unix(int64(b.Time), 0).UTC(),
		Transfers:   out,
	}, true
}

func nativeTransfer(chainID, txHash string, tx rpc.Tx) (events.Transfer, bool) {
	if tx.Value == nil || tx.Value.Sign() <= 0 {
		return events.Transfer{}, false
	}
	to := tx.ContractAddress // a contract creation sends its value to the new contract
	if tx.To != nil {
		to = *tx.To
	}
	return events.Transfer{
		EventID: events.EVMNativeEventID(chainID, txHash),
		TxID:    txHash,
		Kind:    events.TransferNative,
		From:    address(tx.From),
		To:      address(to),
		Value:   tx.Value.String(),
	}, true
}

// logTransfer decodes an ERC-20 or ERC-721 Transfer log. i is the log's
// position in its receipt (see events.EVMLogEventID).
func logTransfer(chainID, txHash string, i uint, l *types.Log) (events.Transfer, bool) {
	if l == nil || l.Removed || len(l.Topics) < 3 || l.Topics[0] != transferTopic {
		return events.Transfer{}, false
	}
	t := events.Transfer{
		EventID: events.EVMLogEventID(chainID, txHash, i),
		TxID:    txHash,
		Asset:   address(l.Address),
	}
	var ok bool
	if t.From, ok = topicAddress(l.Topics[1]); !ok {
		return events.Transfer{}, false
	}
	if t.To, ok = topicAddress(l.Topics[2]); !ok {
		return events.Transfer{}, false
	}

	var standard string
	switch len(l.Topics) {
	case 3: // ERC-20: the value is the data
		if len(l.Data) != 32 {
			return events.Transfer{}, false
		}
		v := new(big.Int).SetBytes(l.Data)
		if v.Sign() == 0 {
			return events.Transfer{}, false
		}
		t.Kind, t.Value, standard = events.TransferToken, v.String(), "erc20"
	case 4: // ERC-721: the token id is the third topic, no data
		if len(l.Data) != 0 {
			return events.Transfer{}, false
		}
		t.Kind, t.Value, standard = events.TransferNFT, "1", "erc721"
		t.TokenID = l.Topics[3].Big().String()
	default:
		return events.Transfer{}, false
	}
	// The block-wide log index, for display and debugging only.
	t.Details = fmt.Appendf(nil, `{"log_index":%d,"standard":%q}`, l.Index, standard)
	return t, true
}

// topicAddress decodes an indexed address argument: 12 zero bytes, then the
// address. Anything else isn't an address.
func topicAddress(h common.Hash) (string, bool) {
	for _, b := range h[:12] {
		if b != 0 {
			return "", false
		}
	}
	return address(common.BytesToAddress(h[12:])), true
}

// address is the canonical EVM form: lowercase 0x-hex (Hex is checksummed).
func address(a common.Address) string { return strings.ToLower(a.Hex()) }
