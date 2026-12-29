package rpc

import (
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// Block is a block with each transaction joined to its receipt: what the
// block service needs to find a block's transfers.
type Block struct {
	Number uint64
	Hash   common.Hash
	Time   uint64 // unix seconds
	Txs    []Tx   // in block order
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
