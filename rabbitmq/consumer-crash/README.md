# Random crashes before ACK

Run from the repository root with RabbitMQ running.

```sh
go run ./rabbitmq/consumer-crash -orders 5 -fail 40
```

Both consumers roll a number from 1 to 100 on every delivery. With `-fail 40`, rolls 1–40 crash the worker before ACK. Rolls 41–100 send `Ack(false)` for the current delivery. Each roll is independent, so the results vary.

1. [Queue](01_queue.go) publishes each order once.
2. [Consumer](02_consumer.go) processes a delivery with manual acknowledgements.
3. [Retry](03_retry.go) waits for RabbitMQ to return an unacknowledged message to the queue. It then starts a fresh process for the next attempt. The demo alternates labels A and B. RabbitMQ supplies the `redelivered` flag.

Try these two extremes.

```sh
# All orders should succeed on the first attempt.
go run ./rabbitmq/consumer-crash -orders 3 -fail 0

# All attempts should crash. Expect a nonzero exit after three attempts.
go run ./rabbitmq/consumer-crash -orders 1 -fail 100 -attempts 3
```

The default limit is eight attempts per order, including the first delivery. If the limit is reached, the demo stops and deletes its temporary queue, including the unfinished message. Each new run starts fresh.
