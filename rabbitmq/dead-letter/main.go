package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

const orderID = "ORD-001"

type options struct {
	retries, fail, failFirst int
	delay                    time.Duration
}

func (o options) fails(retries int) bool {
	if o.failFirst >= 0 {
		return retries < o.failFirst
	}
	return rand.IntN(100) < o.fail
}

func main() {
	var o options
	flag.IntVar(&o.retries, "retries", 3, "retries after the initial attempt (0 to 100)")
	flag.DurationVar(&o.delay, "delay", time.Second, "retry delay (1ms to 1m)")
	flag.IntVar(&o.fail, "fail", 100, "failure probability per attempt (0 to 100 percent)")
	flag.IntVar(&o.failFirst, "fail-first", -1, "fail the first N attempts then succeed, overriding -fail")
	flag.Parse()
	if o.retries < 0 || o.retries > 100 || o.delay < time.Millisecond || o.delay > time.Minute ||
		o.delay%time.Millisecond != 0 || o.fail < 0 || o.fail > 100 || o.failFirst < -1 {
		log.Fatal("check -help for allowed values and use whole milliseconds")
	}

	broker.Run(func(ch *amqp.Channel) error {
		q, err := setup(ch, o.delay)
		if err != nil {
			return err
		}
		if err := run(ch, q, o); err != nil {
			return err
		}
		// Only delete empty queues. A dead letter stays available for inspection.
		for _, name := range []string{q.main, q.retry, q.dead} {
			info, err := ch.QueueInspect(name)
			if err != nil {
				return err
			}
			if info.Messages == 0 {
				if _, err := ch.QueueDelete(name, false, true, false); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func run(ch *amqp.Channel, q queues, o options) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(o.retries)*o.delay+10*time.Second)
	defer cancel()
	if err := ch.Confirm(false); err != nil {
		return err
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	send := func(queue string, body []byte, retries int32) error {
		confirm, err := ch.PublishWithDeferredConfirm("", queue, true, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			MessageId:    orderID,
			ContentType:  "application/json",
			Body:         body,
			Headers:      amqp.Table{"retry-count": retries},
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
		select {
		case <-returns:
			return fmt.Errorf("message not routed to %s", queue)
		default:
			return nil
		}
	}

	if err := send(q.main, []byte(`{"id":"ORD-001","sku":"BOOK-01","quantity":1}`), 0); err != nil {
		return err
	}
	return consume(ctx, ch, q, o, send)
}

type publishFunc func(queue string, body []byte, retries int32) error
