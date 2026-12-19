// Package chain holds the rules about chain ids, hashes and addresses that
// every service shares: what a valid CAIP-2 id is, which chains are EVM, and
// the canonical form of hashes and addresses per chain family.
//
// The rules mirror the CHECK constraints in migrations/, so a value accepted
// here can be stored. It depends only on the standard library.
package chain

import (
	"regexp"
	"strings"
)

// NamespaceEVM is the CAIP-2 namespace of EVM chains ("eip155:1", "eip155:8453").
const NamespaceEVM = "eip155"

var (
	// CAIP-2: "<namespace>:<reference>", e.g. "eip155:1",
	// "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp". Same rule as chains.id.
	caip2Re = regexp.MustCompile(`^[-a-z0-9]{3,8}:[-_a-zA-Z0-9]{1,32}$`)
	// Any chain: non-empty, bounded, no whitespace. Non-EVM families
	// (base58, bech32) are case-sensitive, so nothing more is assumed.
	anyRe     = regexp.MustCompile(`^\S{1,128}$`)
	evmHashRe = regexp.MustCompile(`^0x[0-9a-f]{64}$`)
	evmAddrRe = regexp.MustCompile(`^0x[0-9a-f]{40}$`)
)

// Valid reports whether id is a CAIP-2 chain id.
func Valid(id string) bool { return caip2Re.MatchString(id) }

// Namespace returns the CAIP-2 namespace ("eip155" for "eip155:1"), or "" if
// id has none.
func Namespace(id string) string {
	ns, _, ok := strings.Cut(id, ":")
	if !ok {
		return ""
	}
	return ns
}

// IsEVM reports whether id is an EVM chain.
func IsEVM(id string) bool { return Namespace(id) == NamespaceEVM }

// ValidHash reports whether h is a block hash or transaction id in the chain's
// canonical form: lowercase 0x-hex (32 bytes) on EVM.
func ValidHash(id, h string) bool {
	if IsEVM(id) {
		return evmHashRe.MatchString(h)
	}
	return anyRe.MatchString(h)
}

// ValidAddress reports whether a is an address (or token contract / mint) in
// the chain's canonical form: lowercase 0x-hex (20 bytes) on EVM.
func ValidAddress(id, a string) bool {
	if IsEVM(id) {
		return evmAddrRe.MatchString(a)
	}
	return anyRe.MatchString(a)
}

// NormalizeAddress returns a in the chain's canonical form, for input from
// outside (API requests, RPC responses with checksummed addresses): EVM
// addresses are lowercased, other families are returned unchanged (their
// encodings are case-sensitive). Check the result with ValidAddress.
func NormalizeAddress(id, a string) string {
	a = strings.TrimSpace(a)
	if IsEVM(id) {
		return strings.ToLower(a)
	}
	return a
}
