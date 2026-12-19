// Command txgen sends test transfers to a local anvil chain so the pipeline
// has real blocks, transactions and token logs to process.
//
// It deploys the test tokens from contracts/ (unless their addresses are
// given), then sends native ETH, ERC-20 and ERC-721 transfers round-robin to
// the recipients. Defaults match `make seed`: sender anvil account #0,
// recipients the watched dev wallets #1 and #2.
//
//	go run ./cmd/txgen                          # 10 transfers, as fast as possible
//	go run ./cmd/txgen -n 0 -interval 500ms     # one transfer every 500ms until Ctrl-C
//	go run ./cmd/txgen -kinds erc20 -n 100      # only token transfers
//	go run ./cmd/txgen -key 0x59c6...690d -to 0x90f79bf6eb2c4f870365e785982e1f101e93b906
//	                                            # outgoing transfers from watched wallet #1
//
// It refuses to run on any chain other than 31337: the default key is public.
package main

import (
	"context"
	"crypto/ecdsa"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
)

const anvilChainID = 31337

// Anvil's default test mnemonic ("test test ... junk"). Public: never use on a real chain.
const (
	anvilKey0  = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
	anvilAddr1 = "0x70997970c51812dc3a010c7d01b50e0d17dc79c8"
	anvilAddr2 = "0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc"
)

// Gas limits for the generated transfers. Fixed rather than estimated because
// an NFT transfer is sent right after its (still pending) mint, and estimating
// it against the latest state would fail. Anvil charges only the gas used.
const (
	gasNative = 21_000
	gasToken  = 150_000
)

var (
	//go:embed contracts/build/TestERC20.abi
	erc20ABI string
	//go:embed contracts/build/TestERC20.bin
	erc20Bin string
	//go:embed contracts/build/TestERC721.abi
	erc721ABI string
	//go:embed contracts/build/TestERC721.bin
	erc721Bin string
)

const (
	kindNative = "native"
	kindERC20  = "erc20"
	kindERC721 = "erc721"
)

type config struct {
	rpc      string
	key      string
	to       []common.Address
	kinds    []string
	n        int
	interval time.Duration
	erc20    common.Address // zero → deploy
	erc721   common.Address // zero → deploy
}

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "txgen:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "txgen:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("txgen", flag.ContinueOnError)
	var (
		cfg           config
		to, kinds     string
		erc20, erc721 string
	)
	fs.StringVar(&cfg.rpc, "rpc", "http://localhost:8545", "anvil RPC URL")
	fs.StringVar(&cfg.key, "key", anvilKey0, "sender private key (hex); default is anvil account #0")
	fs.StringVar(&to, "to", anvilAddr1+","+anvilAddr2, "comma-separated recipients")
	fs.StringVar(&kinds, "kinds", "native,erc20,erc721", "comma-separated transfer kinds: native, erc20, erc721")
	fs.IntVar(&cfg.n, "n", 10, "number of transfers; 0 = until interrupted")
	fs.DurationVar(&cfg.interval, "interval", 0, "pause between transfers")
	fs.StringVar(&erc20, "erc20", "", "existing TestERC20 address (default: deploy a new one)")
	fs.StringVar(&erc721, "erc721", "", "existing TestERC721 address (default: deploy a new one)")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if cfg.n < 0 {
		return config{}, errors.New("-n must be >= 0")
	}
	if cfg.n == 0 && cfg.interval <= 0 {
		return config{}, errors.New("-n 0 (run forever) needs an -interval")
	}

	for _, a := range splitList(to) {
		if !common.IsHexAddress(a) {
			return config{}, fmt.Errorf("-to: invalid address %q", a)
		}
		cfg.to = append(cfg.to, common.HexToAddress(a))
	}
	if len(cfg.to) == 0 {
		return config{}, errors.New("-to: at least one recipient required")
	}

	cfg.kinds = splitList(kinds)
	if len(cfg.kinds) == 0 {
		return config{}, errors.New("-kinds: at least one kind required")
	}
	for _, k := range cfg.kinds {
		if k != kindNative && k != kindERC20 && k != kindERC721 {
			return config{}, fmt.Errorf("-kinds: unknown kind %q", k)
		}
	}

	for _, f := range []struct {
		name string
		in   string
		out  *common.Address
	}{{"-erc20", erc20, &cfg.erc20}, {"-erc721", erc721, &cfg.erc721}} {
		if f.in == "" {
			continue
		}
		if !common.IsHexAddress(f.in) {
			return config{}, fmt.Errorf("%s: invalid address %q", f.name, f.in)
		}
		*f.out = common.HexToAddress(f.in)
	}
	return cfg, nil
}

func splitList(s string) []string {
	var out []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func run(ctx context.Context, cfg config) error {
	client, err := ethclient.DialContext(ctx, cfg.rpc)
	if err != nil {
		return fmt.Errorf("dial %s: %w", cfg.rpc, err)
	}
	defer client.Close()

	s, err := newSender(ctx, client, cfg.key)
	if err != nil {
		return err
	}
	fmt.Printf("sender %s on chain %s, nonce %d\n", s.from.Hex(), s.chainID, s.nonce)

	erc20, err := abi.JSON(strings.NewReader(erc20ABI))
	if err != nil {
		return fmt.Errorf("parse ERC-20 ABI: %w", err)
	}
	erc721, err := abi.JSON(strings.NewReader(erc721ABI))
	if err != nil {
		return fmt.Errorf("parse ERC-721 ABI: %w", err)
	}

	// Setup: deploy what is missing and give the sender ERC-20 balance.
	// Waits for each step so a broken contract fails here, not 100 txs later.
	if slices.Contains(cfg.kinds, kindERC20) {
		if cfg.erc20 == (common.Address{}) {
			if cfg.erc20, err = s.deploy(ctx, erc20, erc20Bin, "Test Token", "TST"); err != nil {
				return fmt.Errorf("deploy ERC-20: %w", err)
			}
		}
		supply := new(big.Int).Mul(big.NewInt(1_000_000_000), big.NewInt(1e18))
		if err := s.callAndWait(ctx, cfg.erc20, erc20, "mint", s.from, supply); err != nil {
			return fmt.Errorf("mint ERC-20: %w", err)
		}
		fmt.Printf("ERC-20  %s\n", cfg.erc20.Hex())
	}
	if slices.Contains(cfg.kinds, kindERC721) {
		if cfg.erc721 == (common.Address{}) {
			if cfg.erc721, err = s.deploy(ctx, erc721, erc721Bin, "Test NFT", "TNFT"); err != nil {
				return fmt.Errorf("deploy ERC-721: %w", err)
			}
		}
		fmt.Printf("ERC-721 %s\n", cfg.erc721.Hex())
	}

	// The NFT ids the contract will assign to our mints. Read once, then
	// counted locally: every mint is ours while the generator runs.
	var nextNFT *big.Int
	if slices.Contains(cfg.kinds, kindERC721) {
		if nextNFT, err = callUint(ctx, client, cfg.erc721, erc721, "nextId"); err != nil {
			return fmt.Errorf("read ERC-721 nextId: %w", err)
		}
	}

	var sent []sentTx
	defer func() {
		// Wait for what was sent even after Ctrl-C, but not forever.
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		summarize(wctx, client, sent)
	}()

	for i := 0; cfg.n == 0 || i < cfg.n; i++ {
		if i > 0 && cfg.interval > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(cfg.interval):
			}
		}
		if ctx.Err() != nil {
			return nil
		}

		kind := cfg.kinds[i%len(cfg.kinds)]
		// Advance the recipient once per full round of kinds, so every
		// recipient gets every kind.
		to := cfg.to[(i/len(cfg.kinds))%len(cfg.to)]
		amount := big.NewInt(int64(i%10 + 1))

		var (
			hash  common.Hash
			value string
		)
		switch kind {
		case kindNative:
			wei := new(big.Int).Mul(amount, big.NewInt(1e16)) // 0.01–0.1 ETH
			hash, err = s.send(ctx, &to, wei, nil, gasNative)
			value = wei.String() + " wei"
		case kindERC20:
			units := new(big.Int).Mul(amount, big.NewInt(1e18)) // 1–10 TST
			hash, err = s.call(ctx, cfg.erc20, erc20, gasToken, "transfer", to, units)
			value = units.String() + " units"
		case kindERC721:
			// Mint to the sender, then transfer, so the notified event is a
			// real transfer (from = sender) rather than a mint (from = 0x0).
			id := new(big.Int).Set(nextNFT)
			nextNFT.Add(nextNFT, big.NewInt(1))
			if _, err = s.call(ctx, cfg.erc721, erc721, gasToken, "mint", s.from); err == nil {
				hash, err = s.call(ctx, cfg.erc721, erc721, gasToken, "transferFrom", s.from, to, id)
			}
			value = "token #" + id.String()
		}
		if err != nil {
			return fmt.Errorf("transfer %d (%s): %w", i, kind, err)
		}
		sent = append(sent, sentTx{hash: hash, kind: kind})
		fmt.Printf("sent %-6s → %s  %-28s %s\n", kind, to.Hex(), value, hash.Hex())
	}
	return nil
}

// sender signs and sends transactions from one key, counting the nonce
// locally so many transactions can be pending at once.
type sender struct {
	client  *ethclient.Client
	key     *ecdsa.PrivateKey
	from    common.Address
	chainID *big.Int
	signer  types.Signer
	nonce   uint64
}

func newSender(ctx context.Context, client *ethclient.Client, hexKey string) (*sender, error) {
	key, err := crypto.HexToECDSA(strings.TrimPrefix(hexKey, "0x"))
	if err != nil {
		return nil, fmt.Errorf("-key: %w", err)
	}
	chainID, err := client.ChainID(ctx)
	if err != nil {
		return nil, fmt.Errorf("chain id: %w", err)
	}
	if chainID.Int64() != anvilChainID {
		return nil, fmt.Errorf("chain id is %s, want %d: txgen only runs against local anvil", chainID, anvilChainID)
	}
	from := crypto.PubkeyToAddress(key.PublicKey)
	nonce, err := client.PendingNonceAt(ctx, from)
	if err != nil {
		return nil, fmt.Errorf("nonce: %w", err)
	}
	return &sender{
		client:  client,
		key:     key,
		from:    from,
		chainID: chainID,
		signer:  types.LatestSignerForChainID(chainID),
		nonce:   nonce,
	}, nil
}

// send signs and submits an EIP-1559 transaction; to == nil deploys a contract.
func (s *sender) send(ctx context.Context, to *common.Address, value *big.Int, data []byte, gas uint64) (common.Hash, error) {
	tip, err := s.client.SuggestGasTipCap(ctx)
	if err != nil {
		return common.Hash{}, fmt.Errorf("gas tip: %w", err)
	}
	head, err := s.client.HeaderByNumber(ctx, nil)
	if err != nil {
		return common.Hash{}, fmt.Errorf("latest header: %w", err)
	}
	// Twice the base fee: stays valid for a few blocks of rising fees.
	feeCap := new(big.Int).Add(new(big.Int).Mul(head.BaseFee, big.NewInt(2)), tip)

	tx, err := types.SignTx(types.NewTx(&types.DynamicFeeTx{
		ChainID:   s.chainID,
		Nonce:     s.nonce,
		GasTipCap: tip,
		GasFeeCap: feeCap,
		Gas:       gas,
		To:        to,
		Value:     value,
		Data:      data,
	}), s.signer, s.key)
	if err != nil {
		return common.Hash{}, fmt.Errorf("sign: %w", err)
	}
	if err := s.client.SendTransaction(ctx, tx); err != nil {
		return common.Hash{}, fmt.Errorf("send (nonce %d): %w", s.nonce, err)
	}
	s.nonce++
	return tx.Hash(), nil
}

// call sends a contract call with a fixed gas limit.
func (s *sender) call(ctx context.Context, contract common.Address, a abi.ABI, gas uint64, method string, args ...any) (common.Hash, error) {
	data, err := a.Pack(method, args...)
	if err != nil {
		return common.Hash{}, fmt.Errorf("pack %s: %w", method, err)
	}
	return s.send(ctx, &contract, nil, data, gas)
}

// callAndWait sends a contract call with estimated gas and waits until it is mined.
func (s *sender) callAndWait(ctx context.Context, contract common.Address, a abi.ABI, method string, args ...any) error {
	data, err := a.Pack(method, args...)
	if err != nil {
		return fmt.Errorf("pack %s: %w", method, err)
	}
	gas, err := s.client.EstimateGas(ctx, ethereum.CallMsg{From: s.from, To: &contract, Data: data})
	if err != nil {
		return fmt.Errorf("estimate %s: %w", method, err)
	}
	hash, err := s.send(ctx, &contract, nil, data, gas)
	if err != nil {
		return err
	}
	_, err = waitMined(ctx, s.client, hash)
	return err
}

// deploy creates a contract from hex bytecode and waits until it is mined.
func (s *sender) deploy(ctx context.Context, a abi.ABI, hexBin string, args ...any) (common.Address, error) {
	ctorArgs, err := a.Pack("", args...)
	if err != nil {
		return common.Address{}, fmt.Errorf("pack constructor: %w", err)
	}
	data := append(common.FromHex(strings.TrimSpace(hexBin)), ctorArgs...)
	gas, err := s.client.EstimateGas(ctx, ethereum.CallMsg{From: s.from, Data: data})
	if err != nil {
		return common.Address{}, fmt.Errorf("estimate: %w", err)
	}
	hash, err := s.send(ctx, nil, nil, data, gas)
	if err != nil {
		return common.Address{}, err
	}
	r, err := waitMined(ctx, s.client, hash)
	if err != nil {
		return common.Address{}, err
	}
	return r.ContractAddress, nil
}

// callUint reads a uint256 view function.
func callUint(ctx context.Context, client *ethclient.Client, contract common.Address, a abi.ABI, method string) (*big.Int, error) {
	data, err := a.Pack(method)
	if err != nil {
		return nil, err
	}
	out, err := client.CallContract(ctx, ethereum.CallMsg{To: &contract, Data: data}, nil)
	if err != nil {
		return nil, err
	}
	vals, err := a.Unpack(method, out)
	if err != nil {
		return nil, err
	}
	v, ok := vals[0].(*big.Int)
	if !ok {
		return nil, fmt.Errorf("%s returned %T, want *big.Int", method, vals[0])
	}
	return v, nil
}

// waitMined polls for the receipt and fails if the transaction reverted.
func waitMined(ctx context.Context, client *ethclient.Client, hash common.Hash) (*types.Receipt, error) {
	for {
		r, err := client.TransactionReceipt(ctx, hash)
		switch {
		case err == nil:
			if r.Status != types.ReceiptStatusSuccessful {
				return r, fmt.Errorf("tx %s reverted in block %s", hash.Hex(), r.BlockNumber)
			}
			return r, nil
		case !errors.Is(err, ethereum.NotFound):
			return nil, fmt.Errorf("receipt %s: %w", hash.Hex(), err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for %s: %w", hash.Hex(), ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

type sentTx struct {
	hash common.Hash
	kind string
}

// summarize waits for every sent transaction and prints counts and the block
// range they landed in, so the pipeline's output can be checked against it.
func summarize(ctx context.Context, client *ethclient.Client, sent []sentTx) {
	if len(sent) == 0 {
		return
	}
	fmt.Printf("waiting for %d transactions to be mined...\n", len(sent))
	var (
		ok, failed int
		first      uint64 = ^uint64(0)
		last       uint64
		byKind     = map[string]int{}
	)
	for _, t := range sent {
		r, err := waitMined(ctx, client, t.hash)
		if err != nil {
			failed++
			fmt.Fprintln(os.Stderr, "txgen:", err)
			if ctx.Err() != nil {
				break
			}
			continue
		}
		ok++
		byKind[t.kind]++
		n := r.BlockNumber.Uint64()
		first, last = min(first, n), max(last, n)
	}
	fmt.Printf("mined %d (native %d, erc20 %d, erc721 %d), failed %d",
		ok, byKind[kindNative], byKind[kindERC20], byKind[kindERC721], failed)
	if ok > 0 {
		fmt.Printf(", blocks %d–%d", first, last)
	}
	fmt.Println()
}
