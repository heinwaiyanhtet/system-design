package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type publishFunc func(context.Context, Order) error

// Give each in-flight publish its own channel so a returned message can only
// belong to that request. Eight requests can wait for confirms concurrently.
type publisher struct {
	ch      *amqp.Channel
	returns <-chan amqp.Return
}

func (s *session) newPublisher() (publishFunc, error) {
	pool := make(chan publisher, 8)
	for i := range cap(pool) {
		ch, err := s.channel()
		if err != nil {
			return nil, err
		}
		if i == 0 {
			if err := ch.ExchangeDeclare(exchange, "fanout", true, false, false, false, nil); err != nil {
				return nil, err
			}
		}
		if err := ch.Confirm(false); err != nil {
			return nil, err
		}
		pool <- publisher{ch, ch.NotifyReturn(make(chan amqp.Return, 1))}
	}

	return func(ctx context.Context, o Order) error {
		select {
		case <-s.ctx.Done():
			return errOffline
		case <-ctx.Done():
			return errOffline
		case p := <-pool:
			if s.ctx.Err() != nil || ctx.Err() != nil {
				pool <- p
				return errOffline
			}
			err := p.send(ctx, o)
			if err != nil {
				// Never reuse a channel with an unresolved confirmation.
				s.stop(err)
				return err
			}
			pool <- p
			return nil
		}
	}, nil
}

func (p publisher) send(ctx context.Context, o Order) error {
	body, err := json.Marshal(o)
	if err != nil {
		return err
	}
	// Mandatory requests a return if no queue matches. Persistent messages
	// survive a broker restart when routed to durable queues.
	confirm, err := p.ch.PublishWithDeferredConfirm(exchange, "", true, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		MessageId:    o.ID,
		Body:         body,
	})
	if err != nil {
		return err
	}
	ok, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("publish not confirmed")
	}
	// RabbitMQ sends any mandatory return before the publisher confirmation.
	select {
	case returned, open := <-p.returns:
		if !open {
			return amqp.ErrClosed
		}
		return fmt.Errorf("unroutable order %s: %s", returned.MessageId, returned.ReplyText)
	default:
		return nil
	}
}
