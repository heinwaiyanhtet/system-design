package main

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func consumerB(ch *amqp.Channel, queue string) error {
	msg, err := receive(ch, queue)
	if err != nil {
		return err
	}
	if !msg.Redelivered {
		return fmt.Errorf("expected RabbitMQ to redeliver the original order")
	}

	fmt.Printf("3. Consumer B  | Received %s, redelivered = %t\n", msg.Body, msg.Redelivered)
	fmt.Println("   Consumer B  | Finished processing. Sending ACK.")
	return msg.Ack(false)
}
