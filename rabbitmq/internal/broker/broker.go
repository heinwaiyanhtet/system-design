// Package broker handles the setup shared by the RabbitMQ examples.
package broker

import (
	"fmt"
	"log"
	"os"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

func Run(example func(*amqp.Channel) error) {
	if err := run(example); err != nil {
		log.Fatal(err)
	}
}

func run(example func(*amqp.Channel) error) error {
	url := os.Getenv("AMQP_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}

	conn, err := amqp.Dial(url)
	if err != nil {
		return fmt.Errorf("connect to RabbitMQ: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	defer ch.Close()

	return example(ch)
}

func Message(args []string, fallback string) string {
	if len(args) == 0 || args[0] == "" {
		return fallback
	}
	return strings.Join(args, " ")
}
