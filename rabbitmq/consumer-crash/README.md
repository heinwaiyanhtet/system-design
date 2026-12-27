# What happens when a consumer crashes before ACK?

Run from the repository root with RabbitMQ running.

```sh
go run ./rabbitmq/consumer-crash
```

1. [The queue](01_queue.go) receives one order. Manual acknowledgements are enabled.
2. [Consumer A](02_consumer_a.go) receives the order and exits before acknowledging it. RabbitMQ detects the lost connection and requeues the order.
3. [Consumer B](03_consumer_b.go) gets the same order with `Redelivered=true`, finishes processing and sends an ACK.

[The runner](main.go) waits to start B until it observes the order back in the queue. It checks for an empty queue after B exits and removes the temporary queue. The two workers use separate processes and connections.
