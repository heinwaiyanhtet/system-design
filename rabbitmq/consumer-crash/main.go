package main

import (
	"flag"
	"fmt"
	"log"

	"github.com/heinwaiyanhtet/system-design/rabbitmq/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	orders := flag.Int("orders", 5, "number of orders to publish")
	fail := flag.Int("fail", 40, "chance of a crash per delivery, from 0 to 100 percent")
	attempts := flag.Int("attempts", 8, "maximum attempts per order, including the first")
	flag.Parse()
	if *orders < 1 || *attempts < 1 || *fail < 0 || *fail > 100 {
		log.Fatal("use positive -orders and -attempts, and -fail between 0 and 100")
	}

	// The parent launches a separate worker process for each attempt.
	if flag.NArg() == 3 && flag.Arg(0) == "worker" {
		broker.Run(func(ch *amqp.Channel) error {
			return consume(ch, flag.Arg(1), flag.Arg(2), *fail)
		})
		return
	}
	if flag.NArg() != 0 {
		log.Fatal("example: go run ./rabbitmq/consumer-crash -orders 5 -fail 40")
	}

	broker.Run(func(ch *amqp.Channel) error {
		queue, err := newQueue(ch)
		if err != nil {
			return err
		}
		defer ch.QueueDelete(queue, false, false, false)

		fmt.Printf("Orders = %d | Crash chance = %d%% per delivery | Attempt limit = %d per order\n", *orders, *fail, *attempts)
		for i := 1; i <= *orders; i++ {
			order := fmt.Sprintf("ORD-%03d", i)
			if err := processOrder(ch, queue, order, *fail, *attempts); err != nil {
				return err
			}
		}
		fmt.Printf("Done. Orders acknowledged = %d.\n", *orders)
		return nil
	})
}
