package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Each delivery runs in a new worker process. The provider and receipt survive.
func paymentService(ch *amqp.Channel, queue, url, mode string, crash, retry bool) error {
	const autoAck = false
	messages, err := ch.Consume(queue, "", autoAck, false, false, false, nil)
	if err != nil {
		return err
	}
	msg, ok := <-messages
	if !ok || msg.MessageId != "ORD-001" || string(msg.Body) != msg.MessageId {
		return errors.New("expected order ORD-001")
	}
	if msg.Redelivered != retry {
		return fmt.Errorf("unexpected redelivery flag: %t", msg.Redelivered)
	}
	fmt.Printf("  RabbitMQ → %s, redelivered=%t\n", msg.MessageId, msg.Redelivered)

	// One payment per order in this lab. Reuse this key on every retry.
	key := "charge-" + msg.MessageId
	path := key + ".receipt"
	receipt, err := os.ReadFile(path)
	if err == nil {
		fmt.Printf("  Worker   → Found %s on disk. Skipping payment.\n", receipt)
		return acknowledge(msg)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	if mode == "unprotected" {
		key = ""
	}
	receipt, err = charge(url, key)
	if err != nil {
		return err
	}
	if crash && mode != "after-save" {
		fmt.Println("  CRASH    → Charged, but no saved receipt and no ACK")
		os.Exit(crashCode)
	}

	// Commit the receipt before acknowledging the message.
	if err := os.WriteFile(path+".tmp", receipt, 0600); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	if crash {
		fmt.Println("  CRASH    → Receipt saved, but no ACK")
		os.Exit(crashCode)
	}
	return acknowledge(msg)
}

func charge(url, key string) ([]byte, error) {
	req, err := http.NewRequest(http.MethodPost, url+"/charge", nil)
	if err != nil {
		return nil, err
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	client := http.Client{Timeout: 3 * time.Second}
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("charge failed: %s", response.Status)
	}
	return io.ReadAll(response.Body)
}

func acknowledge(msg amqp.Delivery) error {
	if err := msg.Ack(false); err != nil {
		return err
	}
	fmt.Println("  Worker   → ACK sent")
	return nil
}
