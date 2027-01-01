package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	gethrpc "github.com/ethereum/go-ethereum/rpc"
)

func hashOf(n int64) common.Hash { return common.BigToHash(big.NewInt(n)) }

var (
	fakeBlockHash = hashOf(0xb10c)
	sender        = common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	receiver      = common.HexToAddress("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	token         = common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")
	newContract   = common.HexToAddress("0xdddddddddddddddddddddddddddddddddddddddd")
)

type object = map[string]any

// fakeBlock is block 5 as a node sends it: a plain transfer, an OP-stack
// deposit (a type go-ethereum can't decode, with no signature) that emits a
// log, and a contract creation that reverted.
func fakeBlock() (object, []object) {
	tx := func(n int64, typ string, to any, value string) object {
		return object{"hash": hashOf(n), "type": typ, "from": sender, "to": to, "value": value, "nonce": "0x0"}
	}
	block := object{
		"number": "0x5", "hash": fakeBlockHash, "parentHash": hashOf(4), "timestamp": "0x6553f100",
		"transactions": []object{
			tx(1, "0x2", receiver, "0xde0b6b3a7640000"),
			tx(2, "0x7e", token, "0x0"),
			tx(3, "0x2", nil, "0x5"),
		},
	}
	receipt := func(n int64, status string, contract any, logs ...object) object {
		if logs == nil {
			logs = []object{}
		}
		return object{"transactionHash": hashOf(n), "blockHash": fakeBlockHash, "blockNumber": "0x5",
			"status": status, "contractAddress": contract, "logs": logs}
	}
	log := object{"address": token, "topics": []common.Hash{hashOf(7)}, "data": "0x01",
		"transactionHash": hashOf(2), "blockHash": fakeBlockHash, "blockNumber": "0x5", "logIndex": "0x3", "transactionIndex": "0x1"}
	return block, []object{
		receipt(1, "0x1", nil),
		receipt(2, "0x1", nil, log),
		receipt(3, "0x0", newContract),
	}
}

// blockNode serves fakeBlock, after modify had its way with it, and counts
// the receipt calls.
func blockNode(t *testing.T, modify func(block object, receipts []object) (any, any)) (*Client, *atomic.Int32) {
	t.Helper()
	var receiptCalls atomic.Int32
	node := newFakeNode(t, func(method string, params []json.RawMessage) reply {
		if r, ok := anvilChainID(method); ok {
			return r
		}
		block, receipts := fakeBlock()
		b, rs := modify(block, receipts)
		switch method {
		case "eth_getBlockByNumber":
			return reply{result: b}
		case "eth_getBlockReceipts":
			receiptCalls.Add(1)
			var asked common.Hash
			if err := json.Unmarshal(params[0], &asked); err != nil || asked != fakeBlockHash {
				return reply{errCode: -32602, errMsg: "receipts asked by " + string(params[0]) + ", want the block hash"}
			}
			return reply{result: rs}
		}
		return reply{errCode: -32601, errMsg: "no " + method}
	})
	c, err := New(context.Background(), node.url, "eip155:31337", fastOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, &receiptCalls
}

func unchanged(block object, receipts []object) (any, any) { return block, receipts }

func TestBlockWithReceipts(t *testing.T) {
	c, _ := blockNode(t, unchanged)
	b, err := c.BlockWithReceipts(context.Background(), 5)
	if err != nil {
		t.Fatal(err)
	}
	if b.Number != 5 || b.Hash != fakeBlockHash || b.ParentHash != hashOf(4) || b.Time != 0x6553f100 || len(b.Txs) != 3 {
		t.Fatalf("block: %+v", b)
	}

	plain, deposit, creation := b.Txs[0], b.Txs[1], b.Txs[2]
	if plain.Hash != hashOf(1) || plain.From != sender || plain.To == nil || *plain.To != receiver ||
		plain.Value.String() != "1000000000000000000" || plain.Status != types.ReceiptStatusSuccessful || len(plain.Logs) != 0 {
		t.Errorf("plain transfer: %+v", plain)
	}
	if deposit.From != sender || len(deposit.Logs) != 1 || deposit.Logs[0].Address != token || deposit.Logs[0].Index != 3 {
		t.Errorf("deposit: %+v", deposit)
	}
	if creation.To != nil || creation.ContractAddress != newContract || creation.Status != types.ReceiptStatusFailed ||
		creation.Value.String() != "5" {
		t.Errorf("contract creation: %+v", creation)
	}
}

// Answers that don't fit together are asked again, then ErrTransient.
func TestBlockWithReceiptsInconsistent(t *testing.T) {
	tests := map[string]func(block object, receipts []object) (any, any){
		"another block": func(block object, receipts []object) (any, any) {
			block["number"] = "0x6"
			return block, receipts
		},
		"a receipt missing": func(block object, receipts []object) (any, any) {
			return block, receipts[:2]
		},
		"receipts out of order": func(block object, receipts []object) (any, any) {
			// Neither has logs, so only the order check can notice.
			receipts[0], receipts[2] = receipts[2], receipts[0]
			return block, receipts
		},
		"a receipt of another block": func(block object, receipts []object) (any, any) {
			receipts[1]["blockHash"] = hashOf(0xbad)
			return block, receipts
		},
		"a log of another transaction": func(block object, receipts []object) (any, any) {
			receipts[1]["logs"].([]object)[0]["transactionHash"] = hashOf(1)
			return block, receipts
		},
	}
	for name, modify := range tests {
		t.Run(name, func(t *testing.T) {
			c, receiptCalls := blockNode(t, modify)
			_, err := c.BlockWithReceipts(context.Background(), 5)
			if !errors.Is(err, ErrTransient) || !strings.Contains(err.Error(), "inconsistent answer") {
				t.Fatalf("got %v, want ErrTransient for an inconsistent answer", err)
			}
			if name != "another block" && receiptCalls.Load() != 3 {
				t.Errorf("receipts asked %d times, want 3 (retried with the block)", receiptCalls.Load())
			}
		})
	}
}

// A field every node sends is missing: retrying gets the same answer.
func TestBlockWithReceiptsMalformed(t *testing.T) {
	tests := map[string]func(block object, receipts []object) (any, any){
		"block without hash": func(block object, receipts []object) (any, any) {
			delete(block, "hash")
			return block, receipts
		},
		"transaction without from": func(block object, receipts []object) (any, any) {
			delete(block["transactions"].([]object)[0], "from")
			return block, receipts
		},
		"receipt without status (pre-Byzantium)": func(block object, receipts []object) (any, any) {
			delete(receipts[0], "status")
			receipts[0]["root"] = hashOf(9)
			return block, receipts
		},
		"value not a quantity": func(block object, receipts []object) (any, any) {
			block["transactions"].([]object)[0]["value"] = 12
			return block, receipts
		},
	}
	for name, modify := range tests {
		t.Run(name, func(t *testing.T) {
			c, _ := blockNode(t, modify)
			_, err := c.BlockWithReceipts(context.Background(), 5)
			if err == nil || isRetryable(err) {
				t.Fatalf("got %v, want a permanent error", err)
			}
		})
	}
}

func TestBlockWithReceiptsNotFound(t *testing.T) {
	for name, modify := range map[string]func(object, []object) (any, any){
		"block":    func(object, []object) (any, any) { return nil, nil },
		"receipts": func(block object, _ []object) (any, any) { return block, nil },
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := blockNode(t, modify)
			if _, err := c.BlockWithReceipts(context.Background(), 5); !errors.Is(err, ErrNotFound) {
				t.Fatalf("got %v, want ErrNotFound", err)
			}
		})
	}
}

func TestBlockWithReceiptsUnsupported(t *testing.T) {
	block, _ := fakeBlock()
	var receiptCalls atomic.Int32
	node := newFakeNode(t, func(method string, _ []json.RawMessage) reply {
		if r, ok := anvilChainID(method); ok {
			return r
		}
		if method == "eth_getBlockReceipts" {
			receiptCalls.Add(1)
			return reply{errCode: -32601, errMsg: "the method eth_getBlockReceipts does not exist/is not available"}
		}
		return reply{result: block}
	})
	c, err := New(context.Background(), node.url, "eip155:31337", fastOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.BlockWithReceipts(context.Background(), 5); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("got %v, want ErrUnsupported", err)
	}
	if receiptCalls.Load() != 1 {
		t.Errorf("receipts asked %d times, want 1 (not retried)", receiptCalls.Load())
	}
}

// Against anvil: a value transfer and a contract creation that emits a log,
// read back from the blocks they landed in.
func TestAnvilBlockWithReceipts(t *testing.T) {
	url := anvilURL(t)
	ctx := context.Background()
	raw, err := gethrpc.DialContext(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var accounts []common.Address
	if err := raw.CallContext(ctx, &accounts, "eth_accounts"); err != nil || len(accounts) < 2 {
		t.Fatalf("anvil accounts: %v, %v", accounts, err)
	}
	from, to := accounts[0], accounts[1]

	send := func(tx object) common.Hash {
		t.Helper()
		var h common.Hash
		if err := raw.CallContext(ctx, &h, "eth_sendTransaction", tx); err != nil {
			t.Fatal(err)
		}
		return h
	}
	transfer := send(object{"from": from, "to": to, "value": "0x1bc16d674ec80000"}) // 2 ETH
	// Init code PUSH1 0 PUSH1 0 LOG0 STOP: emits one empty log, deploys no code.
	creation := send(object{"from": from, "data": "0x60006000a000"})
	if err := raw.CallContext(ctx, nil, "anvil_mine", "0x1"); err != nil {
		t.Fatal(err)
	}

	c, err := New(ctx, url, "eip155:31337", fastRetry)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	find := func(h common.Hash) (Block, Tx) {
		t.Helper()
		var r struct {
			BlockNumber hexutil.Uint64 `json:"blockNumber"`
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			if err := raw.CallContext(ctx, &r, "eth_getTransactionReceipt", h); err == nil && r.BlockNumber != 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s not mined", h)
			}
			time.Sleep(50 * time.Millisecond)
		}
		b, err := c.BlockWithReceipts(ctx, uint64(r.BlockNumber))
		if err != nil {
			t.Fatal(err)
		}
		for _, tx := range b.Txs {
			if tx.Hash == h {
				return b, tx
			}
		}
		t.Fatalf("%s not in block %d", h, b.Number)
		return Block{}, Tx{}
	}

	b, tx := find(transfer)
	if tx.From != from || tx.To == nil || *tx.To != to || tx.Value.String() != "2000000000000000000" ||
		tx.Status != types.ReceiptStatusSuccessful {
		t.Errorf("transfer: %+v", tx)
	}
	parent, err := c.BlockWithReceipts(ctx, b.Number-1)
	if err != nil {
		t.Fatal(err)
	}
	if b.ParentHash != parent.Hash {
		t.Errorf("block %d's parent hash %s, block %d's hash %s", b.Number, b.ParentHash, parent.Number, parent.Hash)
	}

	_, tx = find(creation)
	if tx.To != nil || tx.ContractAddress == (common.Address{}) || tx.Status != types.ReceiptStatusSuccessful ||
		len(tx.Logs) != 1 || tx.Logs[0].Address != tx.ContractAddress {
		t.Errorf("contract creation: %+v", tx)
	}
}
