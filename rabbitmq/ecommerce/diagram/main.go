package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	broker.Run(demo)
}

func demo(ch *amqp.Channel) error {
	if err := setupRabbitMQ(ch); err != nil {
		return err
	}

	// A temporary local HTTP server keeps the example to one command.
	api := http.NewServeMux()
	api.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		orderService(ch, w, r)
	})
	server := httptest.NewServer(api)
	defer server.Close()

	if err := sendOrder(server.URL); err != nil {
		return err
	}

	// The three queues already exist, so the services can start after publication.
	fmt.Println("3  RabbitMQ       → Payment queue | Inventory queue | Email queue")
	results := make(chan error, 3)
	go func() { results <- receiveOne(ch, "diagram.payment", paymentService) }()
	go func() { results <- receiveOne(ch, "diagram.inventory", inventoryService) }()
	go func() { results <- receiveOne(ch, "diagram.email", notificationService) }()

	for range 3 {
		if err := <-results; err != nil {
			return err
		}
	}
	fmt.Println("Done. All three services acknowledged their copy.")
	return nil
}

func receiveOne(ch *amqp.Channel, queue string, service func(Order) string) error {
	messages, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	select {
	case message, open := <-messages:
		if !open {
			return fmt.Errorf("%s closed", queue)
		}
		var order Order
		if err := json.Unmarshal(message.Body, &order); err != nil {
			return err
		}
		fmt.Println("   " + service(order))
		return message.Ack(false)
	case <-time.After(5 * time.Second):
		return fmt.Errorf("no message in %s", queue)
	}
}
