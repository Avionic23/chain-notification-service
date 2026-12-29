package blocks

import (
	"encoding/json"
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"notification-service/evm-service/internal/rpc"
	"notification-service/internal/events"
)

const chainID = "eip155:1"

var (
	blockHash = common.HexToHash("0xB10C")
	txA       = common.HexToHash("0xA1")
	txB       = common.HexToHash("0xB2")
	// Mixed case on purpose: Hex() checksums addresses, events need lowercase.
	alice   = common.HexToAddress("0xAAAAaaaaAAAAaaaaAAAAaaaaAAAAaaaaAAAAaaaa")
	bob     = common.HexToAddress("0xBBBBbbbbBBBBbbbbBBBBbbbbBBBBbbbbBBBBbbbb")
	usdc    = common.HexToAddress("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48")
	created = common.HexToAddress("0xC0C0c0c0C0C0c0c0C0C0c0c0C0C0c0c0C0C0c0c0")
)

func lower(a common.Address) string { return address(a) }

func addrTopic(a common.Address) common.Hash { return common.BytesToHash(a.Bytes()) }

func word(v int64) []byte { return common.BigToHash(big.NewInt(v)).Bytes() }

// erc20 is an ERC-20 Transfer log; index is its block-wide logIndex.
func erc20(from, to common.Address, value int64, index uint) *types.Log {
	return &types.Log{
		Address: usdc,
		Topics:  []common.Hash{transferTopic, addrTopic(from), addrTopic(to)},
		Data:    word(value),
		Index:   index,
	}
}

func erc721(from, to common.Address, tokenID int64, index uint) *types.Log {
	return &types.Log{
		Address: usdc,
		Topics:  []common.Hash{transferTopic, addrTopic(from), addrTopic(to), common.BigToHash(big.NewInt(tokenID))},
		Index:   index,
	}
}

func ok(tx rpc.Tx) rpc.Tx { tx.Status = types.ReceiptStatusSuccessful; return tx }

func block(txs ...rpc.Tx) rpc.Block {
	return rpc.Block{Number: 21_000_000, Hash: blockHash, Time: 1_766_000_000, Txs: txs}
}

func nativeOf(tx common.Hash, from, to common.Address, value string) events.Transfer {
	return events.Transfer{
		EventID: events.EVMNativeEventID(chainID, tx.Hex()), TxID: tx.Hex(), Kind: events.TransferNative,
		From: lower(from), To: lower(to), Value: value,
	}
}

func tokenOf(tx common.Hash, pos uint, from, to common.Address, value string, logIndex string) events.Transfer {
	return events.Transfer{
		EventID: events.EVMLogEventID(chainID, tx.Hex(), pos), TxID: tx.Hex(), Kind: events.TransferToken,
		From: lower(from), To: lower(to), Asset: lower(usdc), Value: value,
		Details: json.RawMessage(`{"log_index":` + logIndex + `,"standard":"erc20"}`),
	}
}

// extract runs Extract and checks that whatever it returns is a valid batch:
// the consumer rejects invalid ones, so an invalid batch is a lost block.
func extract(t *testing.T, b rpc.Block) []events.Transfer {
	t.Helper()
	batch, found := Extract(chainID, b)
	if !found {
		if !reflect.DeepEqual(batch, events.TransferBatch{}) {
			t.Fatalf("no transfers, but a non-empty batch: %+v", batch)
		}
		return nil
	}
	if err := batch.Validate(); err != nil {
		t.Fatalf("invalid batch: %v\n%+v", err, batch)
	}
	return batch.Transfers
}

func TestExtract(t *testing.T) {
	one := big.NewInt(1e18)
	tests := []struct {
		name string
		b    rpc.Block
		want []events.Transfer
	}{
		{"empty block", block(), nil},
		{"native transfer", block(ok(rpc.Tx{Hash: txA, From: alice, To: &bob, Value: one})),
			[]events.Transfer{nativeOf(txA, alice, bob, "1000000000000000000")}},
		{"self transfer", block(ok(rpc.Tx{Hash: txA, From: alice, To: &alice, Value: one})),
			[]events.Transfer{nativeOf(txA, alice, alice, "1000000000000000000")}},
		{"no value", block(
			ok(rpc.Tx{Hash: txA, From: alice, To: &bob}),
			ok(rpc.Tx{Hash: txB, From: alice, To: &bob, Value: new(big.Int)}),
		), nil},
		{"contract creation with value: to the new contract",
			block(ok(rpc.Tx{Hash: txA, From: alice, Value: big.NewInt(5), ContractAddress: created})),
			[]events.Transfer{nativeOf(txA, alice, created, "5")}},
		{"reverted: neither value nor logs", block(rpc.Tx{
			Hash: txA, From: alice, To: &bob, Value: one, Status: types.ReceiptStatusFailed,
			Logs: []*types.Log{erc20(alice, bob, 7, 0)},
		}), nil},

		{"ERC-20: id from the receipt position, logIndex in details", block(ok(rpc.Tx{
			Hash: txA, From: alice, To: &usdc,
			Logs: []*types.Log{
				{Address: usdc, Topics: []common.Hash{common.HexToHash("0xA99")}, Index: 56}, // Approval or anything else
				erc20(alice, bob, 2_500_000, 57),
			},
		})), []events.Transfer{tokenOf(txA, 1, alice, bob, "2500000", "57")}},
		{"ERC-20 mint and burn", block(ok(rpc.Tx{
			Hash: txA, From: alice, To: &usdc,
			Logs: []*types.Log{erc20(common.Address{}, bob, 3, 0), erc20(bob, common.Address{}, 4, 1)},
		})), []events.Transfer{
			tokenOf(txA, 0, common.Address{}, bob, "3", "0"),
			tokenOf(txA, 1, bob, common.Address{}, "4", "1"),
		}},
		{"ERC-721", block(ok(rpc.Tx{Hash: txA, From: alice, To: &usdc, Logs: []*types.Log{erc721(alice, bob, 42, 9)}})),
			[]events.Transfer{{
				EventID: events.EVMLogEventID(chainID, txA.Hex(), 0), TxID: txA.Hex(), Kind: events.TransferNFT,
				From: lower(alice), To: lower(bob), Asset: lower(usdc), TokenID: "42", Value: "1",
				Details: json.RawMessage(`{"log_index":9,"standard":"erc721"}`),
			}}},
		{"value and logs of one tx, then another tx", block(
			ok(rpc.Tx{Hash: txA, From: alice, To: &bob, Value: big.NewInt(9), Logs: []*types.Log{erc20(alice, bob, 1, 0)}}),
			ok(rpc.Tx{Hash: txB, From: bob, To: &alice, Value: big.NewInt(8)}),
		), []events.Transfer{
			nativeOf(txA, alice, bob, "9"),
			tokenOf(txA, 0, alice, bob, "1", "0"),
			nativeOf(txB, bob, alice, "8"),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extract(t, tt.b)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("transfers:\n got %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

// Logs that don't follow the standards are skipped, and the transfers
// around them are still reported.
func TestExtractSkipsNonStandardLogs(t *testing.T) {
	dirty := common.BytesToHash(append([]byte{1}, make([]byte, 31)...)) // high bytes set: not an address
	bad := map[string]*types.Log{
		"zero value (address poisoning)": erc20(alice, bob, 0, 0),
		"other event":                    {Address: usdc, Topics: []common.Hash{common.HexToHash("0x1"), addrTopic(alice), addrTopic(bob)}, Data: word(1)},
		"no topics":                      {Address: usdc, Data: word(1)},
		"unindexed (pre-standard NFTs)":  {Address: usdc, Topics: []common.Hash{transferTopic}, Data: append(append(word(1), word(2)...), word(3)...)},
		"two topics":                     {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice)}, Data: word(1)},
		"five topics":                    {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice), addrTopic(bob), {}, {}}},
		"ERC-20 short data":              {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice), addrTopic(bob)}, Data: word(1)[:31]},
		"ERC-20 long data":               {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice), addrTopic(bob)}, Data: append(word(1), 0)},
		"ERC-721 with data":              {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice), addrTopic(bob), {}}, Data: word(1)},
		"from not an address":            {Address: usdc, Topics: []common.Hash{transferTopic, dirty, addrTopic(bob)}, Data: word(1)},
		"to not an address":              {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice), dirty}, Data: word(1)},
		"removed":                        {Address: usdc, Topics: []common.Hash{transferTopic, addrTopic(alice), addrTopic(bob)}, Data: word(1), Removed: true},
		"nil":                            nil,
	}
	for name, l := range bad {
		t.Run(name, func(t *testing.T) {
			got := extract(t, block(ok(rpc.Tx{
				Hash: txA, From: alice, To: &usdc,
				Logs: []*types.Log{l, erc20(alice, bob, 1, 1)},
			})))
			want := []events.Transfer{tokenOf(txA, 1, alice, bob, "1", "1")}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("transfers:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func TestExtractBatch(t *testing.T) {
	batch, found := Extract(chainID, block(ok(rpc.Tx{Hash: txA, From: alice, To: &bob, Value: big.NewInt(1)})))
	if !found {
		t.Fatal("no batch")
	}
	want := events.TransferBatch{
		V:           events.TransferBatchVersion,
		Chain:       chainID,
		BlockNumber: 21_000_000,
		BlockHash:   blockHash.Hex(),
		BlockTime:   time.Date(2025, 12, 17, 19, 33, 20, 0, time.UTC),
		Transfers:   batch.Transfers,
	}
	if !reflect.DeepEqual(batch, want) {
		t.Fatalf("batch:\n got %+v\nwant %+v", batch, want)
	}
}

// Whatever a contract emits, Extract never panics and never returns a batch
// the consumer would reject.
func FuzzExtract(f *testing.F) {
	f.Add(uint8(3), []byte{}, word(1), uint64(1))
	f.Add(uint8(4), []byte{1, 2, 3}, []byte{}, uint64(0))
	f.Add(uint8(1), make([]byte, 64), word(0), uint64(1))
	f.Fuzz(func(t *testing.T, topics uint8, topicBytes, data []byte, value uint64) {
		l := &types.Log{Address: usdc, Data: data}
		if topics > 0 {
			l.Topics = append(l.Topics, transferTopic)
		}
		for i := 1; i < int(topics%6); i++ {
			// Mostly valid address topics, unless the fuzzer sets the high bytes.
			h := addrTopic(alice)
			copy(h[:], topicBytes)
			l.Topics = append(l.Topics, h)
		}
		extract(t, block(ok(rpc.Tx{
			Hash: txA, From: alice, To: &bob, Value: new(big.Int).SetUint64(value),
			Logs: []*types.Log{l, l},
		})))
	})
}
