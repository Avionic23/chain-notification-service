package backoff

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

type Policy struct {
	Base     time.Duration
	Max      time.Duration
	Attempts int
	Jitter   float64
}

type Backoff struct {
	p       Policy
	attempt int
}

func (p Policy) Validate() error {
	switch {
	case p.Base < 0:
		return errors.New("backoff: Base must be >= 0")
	case p.Base > 0 && p.Max < p.Base:
		return errors.New("backoff: Max must be >= Base") // catches Max unset
	case p.Attempts < 0:
		return errors.New("backoff: Attempts must be >= 0")
	case math.IsNaN(p.Jitter) || p.Jitter < 0 || p.Jitter > 1:
		return fmt.Errorf("backoff: Jitter must be in [0, 1], got %v", p.Jitter)
	}
	return nil
}

func (p Policy) Delay(attempt int) time.Duration {
	if p.Base <= 0 {
		return 0
	}
	attempt = max(attempt, 0)
	d := p.Max
	if p.Base <= p.Max>>attempt {
		d = p.Base << attempt
	}
	if span := time.Duration(float64(d) * min(p.Jitter, 1)); span > 0 {
		d = d - span + rand.N(span)
	}
	return d
}

func New(p Policy) *Backoff {
	return &Backoff{
		p: p,
	}
}

func (b *Backoff) Next() (time.Duration, bool) {
	if b.p.Attempts > 0 && b.attempt >= b.p.Attempts-1 {
		return 0, false
	}
	delay := b.p.Delay(b.attempt)
	b.attempt++
	return delay, true
}

func (b *Backoff) Reset() {
	b.attempt = 0
}

func Sleep(ctx context.Context, d time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
