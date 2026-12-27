package main

import (
	"bytes"
	"fmt"
	"log"
	"time"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(work)
}

func work(ch *amqp.Channel) error {
	q, err := ch.QueueDeclare("task_queue", true, false, false, false, nil)
	if err != nil {
		return err
	}

	// Prefetch one task and acknowledge it only after the work finishes.
	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set prefetch: %w", err)
	}
	messages, err := ch.Consume(q.Name, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	log.Print("Waiting for tasks. Press Ctrl+C to exit.")
	for task := range messages {
		log.Printf("Received %s", task.Body)
		seconds := bytes.Count(task.Body, []byte("."))
		time.Sleep(time.Duration(seconds) * time.Second)
		if err := task.Ack(false); err != nil {
			return fmt.Errorf("acknowledge task: %w", err)
		}
		log.Print("Done")
	}
	return nil
}
