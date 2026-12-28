package events

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

const (
	evmChain = "eip155:1"
	solChain = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
	hash64   = "0x" + "ab" + "00000000000000000000000000000000000000000000000000000000000000"
	txHash   = "0x" + "cd" + "00000000000000000000000000000000000000000000000000000000000000"
	alice    = "0x" + "aa00000000000000000000000000000000000000"
	bob      = "0x" + "bb00000000000000000000000000000000000000"
	usdc     = "0x" + "a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
)

// expectValid runs Validate and checks the outcome; wantErr is a substring of
// the expected error, "" for valid.
func expectValid(t *testing.T, err error, wantErr string) {
	t.Helper()
	if wantErr == "" {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("got nil, want error containing %q", wantErr)
	}
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("error %v does not wrap ErrInvalid", err)
	}
	if !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("error %q does not contain %q", err, wantErr)
	}
}

func TestBlockEventValidate(t *testing.T) {
	valid := func() BlockEvent {
		return BlockEvent{V: BlockVersion, Chain: evmChain, Number: 21_000_000, Reason: BlockNew}
	}
	tests := []struct {
		name    string
		modify  func(*BlockEvent)
		wantErr string
	}{
		{"valid new", func(e *BlockEvent) {}, ""},
		{"valid replay with hash", func(e *BlockEvent) { e.Reason, e.Hash = BlockReplay, hash64 }, ""},
		{"valid reorg", func(e *BlockEvent) { e.Reason, e.ReorgID = BlockReorg, 7 }, ""},
		{"valid non-EVM hash", func(e *BlockEvent) { e.Chain, e.Hash = solChain, "5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnb" }, ""},
		{"block zero", func(e *BlockEvent) { e.Number = 0 }, ""},

		{"version zero", func(e *BlockEvent) { e.V = 0 }, "v: unsupported version 0"},
		{"future version", func(e *BlockEvent) { e.V = 2 }, "v: unsupported version 2"},
		{"empty chain", func(e *BlockEvent) { e.Chain = "" }, "chain"},
		{"chain not CAIP-2", func(e *BlockEvent) { e.Chain = "ethereum" }, "chain"},
		{"number above BIGINT", func(e *BlockEvent) { e.Number = math.MaxInt64 + 1 }, "number"},
		{"empty reason", func(e *BlockEvent) { e.Reason = "" }, "reason"},
		{"unknown reason", func(e *BlockEvent) { e.Reason = "dropped" }, "reason"},
		{"reorg without id", func(e *BlockEvent) { e.Reason = BlockReorg }, "reorg_id: required"},
		{"reorg id on new", func(e *BlockEvent) { e.ReorgID = 3 }, "reorg_id: only allowed"},
		{"uppercase EVM hash", func(e *BlockEvent) { e.Hash = strings.ToUpper(hash64) }, "hash"},
		{"short EVM hash", func(e *BlockEvent) { e.Hash = "0xabc" }, "hash"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := valid()
			tt.modify(&e)
			expectValid(t, e.Validate(), tt.wantErr)
		})
	}
}

func validBatch() TransferBatch {
	return TransferBatch{
		V:           TransferBatchVersion,
		Chain:       evmChain,
		BlockNumber: 21_000_000,
		BlockHash:   hash64,
		BlockTime:   time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC),
		Transfers: []Transfer{
			{EventID: EVMNativeEventID(evmChain, txHash), TxID: txHash, Kind: TransferNative,
				From: alice, To: bob, Value: "1000000000000000000"},
			// The tx's first and second logs; 57 is the first one's logIndex in the block.
			{EventID: EVMLogEventID(evmChain, txHash, 0), TxID: txHash, Kind: TransferToken,
				From: alice, To: bob, Asset: usdc, Value: "2500000",
				Details: json.RawMessage(`{"log_index":57,"standard":"erc20"}`)},
			{EventID: EVMLogEventID(evmChain, txHash, 1), TxID: txHash, Kind: TransferNFT,
				From: alice, To: bob, Asset: usdc, TokenID: "42", Value: "1"},
		},
	}
}

func TestTransferBatchValidate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*TransferBatch)
		wantErr string
	}{
		{"valid", func(b *TransferBatch) {}, ""},
		{"value zero", func(b *TransferBatch) { b.Transfers[0].Value = "0" }, ""},
		{"value uint256 max", func(b *TransferBatch) {
			b.Transfers[0].Value = "115792089237316195423570985008687907853269984665640564039457584007913129639935"
		}, ""},
		{"details omitted", func(b *TransferBatch) { b.Transfers[1].Details = nil }, ""},
		{"non-EVM without from, NFT without token id", func(b *TransferBatch) {
			b.Chain, b.BlockHash = solChain, "5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnb"
			b.Transfers = []Transfer{{
				EventID: solChain + ":sig1:ix:2", TxID: "sig1", Kind: TransferNFT,
				To: "7EYnhQoR9YM3N7UoaKRoA44Uy8JeaZV3qyouov87awMs", Asset: "MintAddr1111", Value: "1",
			}}
		}, ""},

		// batch
		{"unsupported version", func(b *TransferBatch) { b.V = 2 }, "v: unsupported version 2"},
		{"bad chain", func(b *TransferBatch) { b.Chain = "eth" }, "chain"},
		{"block number above BIGINT", func(b *TransferBatch) { b.BlockNumber = math.MaxInt64 + 1 }, "block_number"},
		{"missing block hash", func(b *TransferBatch) { b.BlockHash = "" }, "block_hash"},
		{"missing block time", func(b *TransferBatch) { b.BlockTime = time.Time{} }, "block_time"},
		{"no transfers", func(b *TransferBatch) { b.Transfers = nil }, "transfers: empty"},
		{"duplicate event id", func(b *TransferBatch) { b.Transfers[1].EventID = b.Transfers[0].EventID }, "duplicate event_id"},

		// transfer: identity
		{"event id other chain", func(b *TransferBatch) { b.Transfers[0].EventID = "eip155:8453:" + txHash + ":native" }, "transfers[0]: event_id"},
		{"event id only prefix", func(b *TransferBatch) { b.Transfers[0].EventID = evmChain + ":" }, "event_id"},
		{"event id with space", func(b *TransferBatch) { b.Transfers[0].EventID = evmChain + ":a b" }, "event_id"},
		{"EVM event id of another tx", func(b *TransferBatch) {
			b.Transfers[0].EventID = EVMNativeEventID(evmChain, hash64)
		}, "transfers[0]: event_id"},
		{"EVM event id without the tx", func(b *TransferBatch) { b.Transfers[0].EventID = evmChain + ":native" }, "event_id"},
		{"bad tx id", func(b *TransferBatch) { b.Transfers[0].TxID = "0x123" }, "tx_id"},
		{"unknown kind", func(b *TransferBatch) { b.Transfers[0].Kind = "stake" }, "kind"},

		// transfer: addresses
		{"EVM from missing", func(b *TransferBatch) { b.Transfers[0].From = "" }, "from: required"},
		{"EVM from uppercase", func(b *TransferBatch) { b.Transfers[0].From = strings.ToUpper(alice) }, "from"},
		{"to missing", func(b *TransferBatch) { b.Transfers[0].To = "" }, "to"},
		{"to too short", func(b *TransferBatch) { b.Transfers[0].To = "0xbb" }, "to"},

		// transfer: kind-specific fields
		{"native with asset", func(b *TransferBatch) { b.Transfers[0].Asset = usdc }, "must be empty"},
		{"native with token id", func(b *TransferBatch) { b.Transfers[0].TokenID = "1" }, "must be empty"},
		{"token without asset", func(b *TransferBatch) { b.Transfers[1].Asset = "" }, "transfers[1]: asset"},
		{"token with token id", func(b *TransferBatch) { b.Transfers[1].TokenID = "1" }, "token_id: must be empty"},
		{"EVM NFT without token id", func(b *TransferBatch) { b.Transfers[2].TokenID = "" }, "token_id: required"},
		{"EVM NFT token id not decimal", func(b *TransferBatch) { b.Transfers[2].TokenID = "0x2a" }, "token_id"},

		// transfer: value and details
		{"value empty", func(b *TransferBatch) { b.Transfers[0].Value = "" }, "value"},
		{"value negative", func(b *TransferBatch) { b.Transfers[0].Value = "-1" }, "value"},
		{"value leading zero", func(b *TransferBatch) { b.Transfers[0].Value = "01" }, "value"},
		{"value fractional", func(b *TransferBatch) { b.Transfers[0].Value = "1.5" }, "value"},
		{"value too long for NUMERIC(78)", func(b *TransferBatch) { b.Transfers[0].Value = "1" + strings.Repeat("0", 78) }, "value"},
		{"details array", func(b *TransferBatch) { b.Transfers[1].Details = json.RawMessage(`[1,2]`) }, "details"},
		{"details invalid JSON", func(b *TransferBatch) { b.Transfers[1].Details = json.RawMessage(`{"a":`) }, "details"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := validBatch()
			tt.modify(&b)
			expectValid(t, b.Validate(), tt.wantErr)
		})
	}
}

func TestValidateErrorHasOnePrefix(t *testing.T) {
	b := validBatch()
	b.Transfers[2].From = ""
	err := b.Validate()
	want := "invalid event: transfers[2]: from: required on eip155:1"
	if err == nil || err.Error() != want {
		t.Fatalf("err = %v, want %q", err, want)
	}
}

// The wire format is a contract with other services: renaming a field or
// changing omitempty is a breaking change, so pin it.
func TestTransferBatchJSON(t *testing.T) {
	b := validBatch()
	b.Transfers = b.Transfers[:2]
	got, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"v":1,"chain":"eip155:1","block_number":21000000,"block_hash":"` + hash64 + `",` +
		`"block_time":"2026-12-16T10:00:00Z","transfers":[` +
		`{"event_id":"eip155:1:` + txHash + `:native","tx_id":"` + txHash + `","kind":"native",` +
		`"from":"` + alice + `","to":"` + bob + `","value":"1000000000000000000"},` +
		`{"event_id":"eip155:1:` + txHash + `:log:0","tx_id":"` + txHash + `","kind":"token",` +
		`"from":"` + alice + `","to":"` + bob + `","asset":"` + usdc + `","value":"2500000",` +
		`"details":{"log_index":57,"standard":"erc20"}}]}`
	if string(got) != want {
		t.Fatalf("JSON changed:\n got: %s\nwant: %s", got, want)
	}

	var back TransferBatch
	if err := json.Unmarshal(got, &back); err != nil {
		t.Fatal(err)
	}
	if err := back.Validate(); err != nil {
		t.Fatalf("round-tripped batch invalid: %v", err)
	}
}

// Event ids are stored as dedup keys: changing a format re-notifies every
// transfer already stored under the old one, so pin them.
func TestEVMEventIDs(t *testing.T) {
	if got, want := EVMNativeEventID(evmChain, txHash), "eip155:1:"+txHash+":native"; got != want {
		t.Errorf("native: got %s, want %s", got, want)
	}
	if got, want := EVMLogEventID(evmChain, txHash, 12), "eip155:1:"+txHash+":log:12"; got != want {
		t.Errorf("log: got %s, want %s", got, want)
	}
	// The longest realistic EVM id still fits event_id's 128 characters.
	long := EVMLogEventID("eip155:"+strings.Repeat("9", 32), txHash, math.MaxUint32)
	if !textRe.MatchString(long) {
		t.Errorf("%d-character id %q does not fit event_id", len(long), long)
	}
}

func TestBlockEventJSON(t *testing.T) {
	got, err := json.Marshal(BlockEvent{V: 1, Chain: evmChain, Number: 5, Reason: BlockNew})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"v":1,"chain":"eip155:1","number":5,"reason":"new"}`; string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
