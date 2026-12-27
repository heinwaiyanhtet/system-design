package main

import (
	"log"
	"os"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(send)
}

func send(ch *amqp.Channel) error {
	// A durable queue and persistent messages let tasks survive a broker restart.
	q, err := ch.QueueDeclare("task_queue", true, false, false, false, nil)
	if err != nil {
		return err
	}

	body := broker.Message(os.Args[1:], "hello")
	err = ch.Publish("", q.Name, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "text/plain",
		Body:         []byte(body),
	})
	if err != nil {
		return err
	}
	log.Printf("Sent %s", body)
	return nil
}
