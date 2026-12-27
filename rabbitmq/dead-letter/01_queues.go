package main

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type queues struct {
	main, retry, dead string
}

func setup(ch *amqp.Channel, delay time.Duration) (queues, error) {
	// Each experiment has its own queues. Unused queues expire after 30 minutes.
	name := fmt.Sprintf("edu.retry.%x", time.Now().UnixNano())
	q := queues{name + ".main", name + ".delay", name + ".dead"}
	declare := func(name string, args amqp.Table) error {
		args["x-expires"] = int32((30 * time.Minute).Milliseconds())
		_, err := ch.QueueDeclare(name, true, false, false, false, args)
		return err
	}
	if err := declare(q.dead, amqp.Table{}); err != nil {
		return q, err
	}
	// Reject(false) on the main queue routes the order to the DLQ.
	if err := declare(q.main, amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": q.dead,
	}); err != nil {
		return q, err
	}
	// Nothing consumes the delay queue. Expiration sends the order back to main.
	err := declare(q.retry, amqp.Table{
		"x-message-ttl":             int32(delay.Milliseconds()),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": q.main,
	})
	return q, err
}
