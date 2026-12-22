package rabbit_mq

import (
	"context"
	"errors"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "notification-service/message-queue"
)

// classify wraps err in the mq sentinel callers decide on, keeping the
// original error. ctx is the caller's context: once it has ended, the error
// is returned as is, because the caller stopped waiting and decides itself.
//
//   - mq.ErrMisconfigured: the broker refuses this client's setup (see misconfigured).
//   - mq.ErrUnavailable: everything else that went wrong talking to the broker:
//     dial failures, closed connections and channels, protocol errors.
//
// Errors that already carry a sentinel (ErrRejected for a nack), ErrClosed
// (the publisher was closed) and nil pass through unchanged.
func classify(ctx context.Context, err error) error {
	switch {
	case err == nil,
		ctx.Err() != nil,
		errors.Is(err, ErrClosed),
		errors.Is(err, mq.ErrUnavailable),
		errors.Is(err, mq.ErrRejected),
		errors.Is(err, mq.ErrMisconfigured):
		return err
	case misconfigured(err):
		return fmt.Errorf("%w: %w", mq.ErrMisconfigured, err)
	default:
		return fmt.Errorf("%w: %w", mq.ErrUnavailable, err)
	}
}

// misconfigured reports AMQP errors that need someone to change the setup.
// They arrive as connection errors (credentials, vhost) or as channel errors
// (a missing exchange or queue, a missing permission, a conflicting declare).
//
//	403 ACCESS_REFUSED       wrong username/password, or no permission on the resource
//	404 NOT_FOUND            exchange or queue doesn't exist
//	406 PRECONDITION_FAILED  declaration conflicts with the existing exchange/queue
//	                         (RabbitMQ never changes an existing queue's arguments)
//	530 NOT_ALLOWED          virtual host doesn't exist or isn't allowed
func misconfigured(err error) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	if !ok {
		return false
	}
	switch amqpErr.Code {
	case amqp.AccessRefused, amqp.NotFound, amqp.PreconditionFailed, amqp.NotAllowed:
		return true
	}
	return false
}

// isRetryable: only broken connections are retried inside the publisher.
// A nack (ErrRejected) means the broker is overloaded: the caller backs off.
func isRetryable(err error) bool {
	return errors.Is(err, mq.ErrUnavailable)
}
