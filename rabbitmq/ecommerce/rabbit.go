package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// A separate namespace keeps the old temporary lab and durable lab independent.
const prefix = "edu.durable.orders."
const exchange = prefix + "created"
const workersPerQueue = 4

func (l *lab) subscribe(s *session, i int) error {
	service := services[i]
	ch, err := s.channel()
	if err != nil {
		return err
	}

	// Durable, never auto-delete, and independent of this connection.
	q, err := ch.QueueDeclare(prefix+service, true, false, false, false, nil)
	if err != nil {
		return err
	}
	if err := ch.QueueBind(q.Name, "", exchange, false, nil); err != nil {
		return err
	}
	if err := ch.Qos(workersPerQueue, 0, false); err != nil {
		return err
	}
	// One dashboard owns the consumers, but the queues outlive the dashboard.
	stream, err := ch.Consume(q.Name, "", false, true, false, false, nil)
	if err != nil {
		return err
	}
	for range workersPerQueue {
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			if err := l.consume(s.ctx, i, stream); err != nil {
				s.stop(fmt.Errorf("%s: %w", service, err))
			}
		}()
	}
	return nil
}

func (l *lab) consume(ctx context.Context, i int, stream <-chan amqp.Delivery) error {
	for {
		var d amqp.Delivery
		var open bool
		select {
		case <-ctx.Done():
			return nil
		case d, open = <-stream:
			if !open {
				return amqp.ErrClosed
			}
		}
		var order Order
		if err := json.Unmarshal(d.Body, &order); err != nil || order.ID != d.MessageId {
			if err := d.Reject(false); err != nil {
				return err
			}
			continue
		}
		l.mu.Lock()
		gate := l.paused[i]
		l.mu.Unlock()
		if gate != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-gate:
			}
		}

		// Simulate work. On disconnect, leave unfinished deliveries for RabbitMQ.
		delay := [...]time.Duration{8, 4, 2}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay[i] * time.Millisecond):
		}
		if err := d.Ack(false); err != nil {
			return err
		}
		l.record(order.ID, i)
	}
}
