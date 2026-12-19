package chain

import (
	"strings"
	"testing"
)

const (
	evm = "eip155:1"
	sol = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
)

func TestValid(t *testing.T) {
	tests := []struct {
		id   string
		want bool
	}{
		{"eip155:1", true},
		{"eip155:8453", true},
		{sol, true},
		{"bip122:000000000019d6689c085ae165831e93", true},
		{"", false},
		{"ethereum", false},   // no reference
		{"eip155:", false},    // empty reference
		{":1", false},         // empty namespace
		{"ei:1", false},       // namespace too short
		{"EIP155:1", false},   // namespace is lowercase
		{"eip155:1:2", false}, // ':' not allowed in the reference
		{"eip155:1.5", false}, // '.' would break routing keys
		{"eip155:" + strings.Repeat("1", 33), false},
	}
	for _, tt := range tests {
		if got := Valid(tt.id); got != tt.want {
			t.Errorf("Valid(%q) = %v, want %v", tt.id, got, tt.want)
		}
	}
}

func TestNamespaceAndIsEVM(t *testing.T) {
	tests := []struct {
		id    string
		ns    string
		isEVM bool
	}{
		{"eip155:1", "eip155", true},
		{sol, "solana", false},
		{"eip155", "", false},
		{"eip1550:1", "eip1550", false}, // a prefix match would wrongly say EVM
		{"", "", false},
	}
	for _, tt := range tests {
		if got := Namespace(tt.id); got != tt.ns {
			t.Errorf("Namespace(%q) = %q, want %q", tt.id, got, tt.ns)
		}
		if got := IsEVM(tt.id); got != tt.isEVM {
			t.Errorf("IsEVM(%q) = %v, want %v", tt.id, got, tt.isEVM)
		}
	}
}

func TestValidHashAndAddress(t *testing.T) {
	hash := "0x" + strings.Repeat("ab", 32)
	addr := "0x" + strings.Repeat("cd", 20)
	tests := []struct {
		name      string
		id, value string
		hash      bool
		address   bool
	}{
		{"EVM hash", evm, hash, true, false},
		{"EVM address", evm, addr, false, true},
		{"EVM uppercase hash", evm, strings.ToUpper(hash), false, false},
		{"EVM checksummed address", evm, "0xCDcdCDcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd", false, false},
		{"EVM without 0x", evm, strings.Repeat("ab", 32), false, false},
		{"EVM empty", evm, "", false, false},
		{"Solana signature", sol, "5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnb", true, true},
		{"Solana mixed case kept", sol, "7EYnhQoR9YM3N7UoaKRoA44Uy8JeaZV3qyouov87awMs", true, true},
		{"non-EVM whitespace", sol, "a b", false, false},
		{"non-EVM empty", sol, "", false, false},
		{"non-EVM too long", sol, strings.Repeat("a", 129), false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValidHash(tt.id, tt.value); got != tt.hash {
				t.Errorf("ValidHash = %v, want %v", got, tt.hash)
			}
			if got := ValidAddress(tt.id, tt.value); got != tt.address {
				t.Errorf("ValidAddress = %v, want %v", got, tt.address)
			}
		})
	}
}

func TestNormalizeAddress(t *testing.T) {
	tests := []struct {
		id, in, want string
	}{
		{evm, "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"},
		{evm, "  0xabc  ", "0xabc"},
		{sol, "7EYnhQoR9YM3N7UoaKRoA44Uy8JeaZV3qyouov87awMs", "7EYnhQoR9YM3N7UoaKRoA44Uy8JeaZV3qyouov87awMs"},
	}
	for _, tt := range tests {
		if got := NormalizeAddress(tt.id, tt.in); got != tt.want {
			t.Errorf("NormalizeAddress(%q, %q) = %q, want %q", tt.id, tt.in, got, tt.want)
		}
	}
}
