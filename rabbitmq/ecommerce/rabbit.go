package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const exchange = "edu.orders.created"

// One exclusive queue per service. Each queue receives a copy of every order.
// Four workers compete for deliveries within a queue.
func (l *lab) start(conn *amqp.Connection) error {
	pub, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := pub.ExchangeDeclare(exchange, "fanout", false, true, false, false, nil); err != nil {
		return err
	}
	if err := pub.Confirm(false); err != nil {
		return err
	}
	l.publish = func(ctx context.Context, o Order) error {
		body, err := json.Marshal(o)
		if err != nil {
			return err
		}
		confirm, err := pub.PublishWithDeferredConfirm(exchange, "", false, false, amqp.Publishing{
			ContentType: "application/json", MessageId: o.ID, Body: body,
		})
		if err != nil {
			return err
		}
		ok, err := confirm.WaitContext(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("broker rejected order")
		}
		return nil
	}

	for i, name := range services {
		ch, err := conn.Channel()
		if err != nil {
			return err
		}
		q, err := ch.QueueDeclare("edu.orders."+name, false, true, true, false, nil)
		if err != nil {
			return err
		}
		if err := ch.QueueBind(q.Name, "", exchange, false, nil); err != nil {
			return err
		}
		if err := ch.Qos(4, 0, false); err != nil {
			return err
		}
		stream, err := ch.Consume(q.Name, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		for range 4 {
			go func() {
				if err := l.consume(i, stream); err != nil {
					l.fail <- fmt.Errorf("%s: %w", name, err)
				}
			}()
		}
	}
	return nil
}

func (l *lab) consume(i int, stream <-chan amqp.Delivery) error {
	for d := range stream {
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
			<-gate
		}

		// Simulated work only. No external payments, stock updates, or email.
		delay := [...]time.Duration{8, 4, 2}
		time.Sleep(delay[i] * time.Millisecond)
		if err := d.Ack(false); err != nil {
			return err
		}
		l.record(order.ID, i)
	}
	return errors.New("delivery channel closed")
}
