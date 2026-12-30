package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

// Blocks for the block service are decoded into this package's own types,
// from only the fields every EVM chain sends, rather than go-ethereum's
// types.Block:
//   - types.Transaction fails to decode transaction types go-ethereum doesn't
//     know (OP-stack deposits, Arbitrum's system transactions), and one such
//     transaction would make the whole block unreadable.
//   - It drops the node's "from", leaving only signature recovery, which
//     needs the chain's signer and fails for unsigned system transactions.
//   - types.Block.Hash recomputes the hash from the header fields go-ethereum
//     knows; on chains with other header fields or hashing it differs from
//     the hash the node, explorers and receipts use. Hash here is the node's.
//
// Logs keep types.Log: they are the same on every EVM chain.

// Block is a block with each transaction joined to its receipt: what the
// block service needs to find a block's transfers.
type Block struct {
	Number     uint64
	Hash       common.Hash // as the node reports it
	ParentHash common.Hash
	Time       uint64 // unix seconds
	Txs        []Tx   // in block order
}

// Tx is a transaction joined with its receipt.
type Tx struct {
	Hash common.Hash
	// The sender as the node reports it, not recovered from the signature:
	// recovery fails for transaction types go-ethereum doesn't know, such as
	// OP-stack deposits.
	From  common.Address
	To    *common.Address // nil for a contract creation
	Value *big.Int        // nil means 0

	// From the receipt.
	Status          uint64         // types.ReceiptStatusSuccessful or Failed
	ContractAddress common.Address // the created contract, for a contract creation
	Logs            []*types.Log   // in receipt order
}

// BlockWithReceipts returns block number with its transactions and their
// receipts. The receipts are asked for by the block's hash, not its number,
// so a reorg between the two calls can't pair the block with another
// block's receipts.
//
// A pair that doesn't fit together anyway (a load balancer mixing nodes, a
// node mid-reorg) is ErrTransient, and both calls are made again. A block or
// receipt missing a required field is a permanent error. The node must offer
// eth_getBlockReceipts (geth, erigon, reth, nethermind, anvil and the large
// providers do); one without it is ErrUnsupported.
func (c *Client) BlockWithReceipts(ctx context.Context, number uint64) (Block, error) {
	return withRetry(ctx, c, fmt.Sprintf("block %d with receipts", number), func(ctx context.Context) (Block, error) {
		var wb wireBlock
		if err := c.call(ctx, &wb, "eth_getBlockByNumber", hexutil.EncodeUint64(number), true); err != nil {
			return Block{}, err
		}
		b, err := wb.block(number)
		if err != nil {
			return Block{}, err
		}
		var wr []wireReceipt
		if err := c.call(ctx, &wr, "eth_getBlockReceipts", b.Hash); err != nil {
			return Block{}, err
		}
		return join(b, wb.Transactions, wr)
	})
}

// call makes a raw JSON-RPC call and decodes its result into out. A null
// result (no such block) is ethereum.NotFound, as ethclient reports it.
func (c *Client) call(ctx context.Context, out any, method string, args ...any) error {
	var raw json.RawMessage
	if err := c.eth.Client().CallContext(ctx, &raw, method, args...); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return fmt.Errorf("%s: %w", method, ethereum.NotFound)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s: decode: %w", method, err)
	}
	return nil
}

// The wire types use pointers so a missing field is told apart from a zero
// value: a node that leaves one out is broken, not reporting zero.

type wireBlock struct {
	Number       *hexutil.Uint64 `json:"number"`
	Hash         *common.Hash    `json:"hash"`
	ParentHash   *common.Hash    `json:"parentHash"`
	Timestamp    *hexutil.Uint64 `json:"timestamp"`
	Transactions []wireTx        `json:"transactions"`
}

type wireTx struct {
	Hash  *common.Hash    `json:"hash"`
	From  *common.Address `json:"from"`
	To    *common.Address `json:"to"` // null for a contract creation
	Value *hexutil.Big    `json:"value"`
}

type wireReceipt struct {
	TransactionHash *common.Hash    `json:"transactionHash"`
	BlockHash       *common.Hash    `json:"blockHash"`
	Status          *hexutil.Uint64 `json:"status"`
	ContractAddress *common.Address `json:"contractAddress"` // null unless a contract creation
	Logs            []*types.Log    `json:"logs"`
}

// block checks the header fields and that the node answered for block want.
func (w wireBlock) block(want uint64) (Block, error) {
	if w.Number == nil || w.Hash == nil || w.ParentHash == nil || w.Timestamp == nil {
		return Block{}, fmt.Errorf("malformed block %d: number, hash, parentHash and timestamp are required", want)
	}
	if got := uint64(*w.Number); got != want {
		return Block{}, inconsistent("asked for block %d, got block %d", want, got)
	}
	return Block{Number: want, Hash: *w.Hash, ParentHash: *w.ParentHash, Time: uint64(*w.Timestamp)}, nil
}

// join pairs each transaction with its receipt, checking that they belong
// together and to the block.
func join(b Block, txs []wireTx, receipts []wireReceipt) (Block, error) {
	if len(receipts) != len(txs) {
		return Block{}, inconsistent("block %d (%s) has %d transactions but %d receipts", b.Number, b.Hash, len(txs), len(receipts))
	}
	b.Txs = make([]Tx, len(txs))
	for i, wt := range txs {
		if wt.Hash == nil || wt.From == nil || wt.Value == nil {
			return Block{}, fmt.Errorf("malformed transaction %d of block %d: hash, from and value are required", i, b.Number)
		}
		wr := receipts[i]
		if wr.TransactionHash == nil || wr.BlockHash == nil || wr.Status == nil {
			// No status: a pre-Byzantium receipt (Ethereum before block
			// 4,370,000), which can't say whether the transaction failed.
			return Block{}, fmt.Errorf("malformed receipt of %s: transactionHash, blockHash and status are required", wt.Hash)
		}
		if *wr.TransactionHash != *wt.Hash {
			return Block{}, inconsistent("receipt %d of block %d is for %s, want %s", i, b.Number, wr.TransactionHash, wt.Hash)
		}
		if *wr.BlockHash != b.Hash {
			return Block{}, inconsistent("receipt of %s is from block %s, want %s", wt.Hash, wr.BlockHash, b.Hash)
		}
		for _, l := range wr.Logs {
			if l == nil || l.TxHash != *wt.Hash {
				return Block{}, inconsistent("receipt of %s has a log of another transaction", wt.Hash)
			}
		}
		tx := Tx{
			Hash:   *wt.Hash,
			From:   *wt.From,
			To:     wt.To,
			Value:  wt.Value.ToInt(),
			Status: uint64(*wr.Status),
			Logs:   wr.Logs,
		}
		if wr.ContractAddress != nil {
			tx.ContractAddress = *wr.ContractAddress
		}
		b.Txs[i] = tx
	}
	return b, nil
}

// inconsistentError marks answers that don't fit together. Asking again
// usually fixes it (another node behind the load balancer, a reorg that
// settled), so kindOf reports ErrTransient.
type inconsistentError struct{ msg string }

func (e inconsistentError) Error() string { return "inconsistent answer: " + e.msg }

func inconsistent(format string, args ...any) error {
	return inconsistentError{fmt.Sprintf(format, args...)}
}
