package main

import (
	"fmt"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

func consumerA(ch *amqp.Channel, queue string) error {
	msg, err := receive(ch, queue)
	if err != nil {
		return err
	}
	if msg.Redelivered {
		return fmt.Errorf("expected a first delivery")
	}

	fmt.Printf("2. Consumer A  | Processing %s, redelivered = %t\n", msg.Body, msg.Redelivered)
	fmt.Println("   Consumer A  | Crash before ACK")
	os.Exit(crashCode) // Only this worker exits. No ACK, NACK or manual requeue.
	return nil
}
