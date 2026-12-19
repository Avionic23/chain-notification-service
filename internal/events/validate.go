package events

import (
	"errors"
	"fmt"
	"regexp"

	"notification-service/internal/chain"
)

// ErrInvalid wraps every validation error, so a consumer can tell a malformed
// message (Reject: retrying cannot help) from other failures:
//
//	if errors.Is(err, events.ErrInvalid) { return mq.Reject, err }
var ErrInvalid = errors.New("invalid event")

// invalid builds a plain validation error; Validate wraps it with ErrInvalid.
func invalid(format string, args ...any) error {
	return fmt.Errorf(format, args...)
}

// wrapInvalid marks err as a validation error; exported Validate methods call it once.
func wrapInvalid(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrInvalid, err)
}

// Event field formats; chain-specific formats (ids, hashes, addresses) come
// from package chain. Both mirror the CHECK constraints in migrations/, so an
// event that passes Validate can be stored.
var (
	// Free-form identifiers (event_id, non-EVM token_id): non-empty, bounded, no whitespace.
	textRe = regexp.MustCompile(`^\S{1,128}$`)
	// A non-negative integer without leading zeros that fits NUMERIC(78).
	decimalRe = regexp.MustCompile(`^(0|[1-9][0-9]{0,77})$`)
)

func checkChain(id string) error {
	if !chain.Valid(id) {
		return invalid("chain: %q is not a CAIP-2 id", id)
	}
	return nil
}

// checkHash validates a block hash or transaction id in the chain's canonical form.
func checkHash(id, field, v string) error {
	if !chain.ValidHash(id, v) {
		return invalid("%s: %q is not a valid %s hash", field, v, id)
	}
	return nil
}

// checkAddress validates an address (or token contract / mint) in the chain's canonical form.
func checkAddress(id, field, v string) error {
	if !chain.ValidAddress(id, v) {
		return invalid("%s: %q is not a valid %s address", field, v, id)
	}
	return nil
}
