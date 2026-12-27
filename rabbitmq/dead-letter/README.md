# What if a message always fails?

With RabbitMQ running, try one command at a time from the repository root. Each run simulates processing one order.

```sh
go run ./rabbitmq/dead-letter                # Always fails. One attempt + three retries.
go run ./rabbitmq/dead-letter -fail-first 1  # Fail once, then succeed.
go run ./rabbitmq/dead-letter -fail 0        # Succeed immediately.
go run ./rabbitmq/dead-letter -fail 50       # Flip a coin on every attempt.
```

```text
Main queue → Consumer
               ├─ Success        → ACK → Done
               ├─ Retries left   → Delay queue → Wait 1s → Main queue
               └─ Limit reached  → Reject → Dead-letter queue → Terminal alert
```

## Follow the order

1. [Queues](01_queues.go) sets up three queues. RabbitMQ sends an expired message from the delay queue back to the main queue. Change the wait with `-delay 5s`.
2. [Consumer](02_consumer.go) reads the `retry-count` header. On success it sends `Ack(false)`. For a retry, it publishes a copy with the count increased by one, waits for RabbitMQ to confirm the copy, then ACKs the old delivery.
3. [Dead letter](03_dead_letter.go) calls `Reject(false)` when the retries run out. RabbitMQ routes the order to the dead-letter queue (DLQ). The demo checks that it arrived and prints a local alert.

## Inspect the failed order

Open [RabbitMQ Management](http://127.0.0.1:15672/#/queues) and select the `.dead` queue printed in the terminal. Under **Get messages**, choose a mode with **requeue true** to keep the message available. Look for `ORD-001`, `retry-count = 3` and `x-last-death-reason = rejected`. Try `-retries 0` to send the order there on the first failure.

Each run uses separate queues. Empty queues are removed at the end. Unused queues expire after 30 minutes, including any remaining dead letters.

This is a learning exercise. A crash between publishing the retry and ACKing the old delivery can cause duplicates. Keep real processing idempotent.

## Run the four broker tests

```sh
RABBITMQ_DLQ_TEST=1 go test -v -count=1 ./rabbitmq/dead-letter
```
