package main

import (
	"fmt"
	"math/rand/v2"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Both workers use this same function. Every delivery gets a fresh roll.
func consume(ch *amqp.Channel, queue, order string, failPercent int) error {
	const autoAck = false
	messages, err := ch.Consume(queue, "", autoAck, false, false, false, nil)
	if err != nil {
		return err
	}
	msg, ok := <-messages
	if !ok || msg.MessageId != order || string(msg.Body) != order {
		return fmt.Errorf("expected %s", order)
	}

	roll := rand.IntN(100) + 1
	fmt.Printf("%s | redelivered=%t | roll=%d ", msg.MessageId, msg.Redelivered, roll)
	if roll <= failPercent {
		fmt.Println("→ CRASH before ACK")
		os.Exit(crashCode) // No ACK or NACK. Only the worker process exits.
	}

	if err := msg.Ack(false); err != nil {
		return err
	}
	fmt.Println("→ ACK")
	return nil
}
