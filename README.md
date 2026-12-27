# System design

These Go examples show how RabbitMQ distributes messages to consumers. Start with one receiver, then compare two workers sharing a queue with two subscribers receiving copies of a log.

## Run the examples

Use Go 1.24.2 or newer and a running RabbitMQ broker. The examples connect to `amqp://guest:guest@localhost:5672/` by default. Set `AMQP_URL` in both terminals to use another broker.

Open two terminals in the repository root. Run the consumer first and wait for its startup message. Then run the matching producer. Press Ctrl+C to stop a consumer.

| Example | Terminal 1 | Terminal 2 |
| --- | --- | --- |
| Hello world | `go run ./rabbitmq/hello/receive` | `go run ./rabbitmq/hello/send` |
| Work queue | `go run ./rabbitmq/workqueue/worker` | `go run ./rabbitmq/workqueue/send "pack order..."` |
| Publish/subscribe | `go run ./rabbitmq/pubsub/subscribe` | `go run ./rabbitmq/pubsub/publish "order shipped"` |

## Try it

- **Hello world** uses automatic acknowledgements. Pass a custom message to the sender or leave it empty for the default greeting.
- **Work queue** uses manual acknowledgements. Each dot simulates a second of work. Stop the worker before it prints `Done`, then restart it to see the task delivered again. Run two workers to share tasks.
- **Publish/subscribe** gives each subscriber its own temporary queue. Start two subscribers before publishing. Both receive a copy. A subscriber that starts later misses earlier logs.

The examples share connection setup in [broker.go](rabbitmq/internal/broker/broker.go). Each command keeps its queue or exchange setup in its own `main.go`.

## What if a message always fails?

[Try delayed retries and a dead-letter queue](rabbitmq/dead-letter/README.md) in one terminal. Watch an order fail four times, then inspect it in RabbitMQ.

```sh
go run ./rabbitmq/dead-letter
```

## E-commerce order lab

Start with [one order](rabbitmq/ecommerce/diagram/README.md). The numbered files follow the diagram from client to queues to services.

```sh
go run ./rabbitmq/ecommerce/diagram
```

[Run the interactive order lab](rabbitmq/ecommerce/README.md) to see one order reach Payment, Inventory and Email. Pause a consumer, watch its backlog and run the 10,000-order k6 test.

```sh
go run ./rabbitmq/ecommerce
```

With RabbitMQ running, open [the local dashboard](http://127.0.0.1:8080).

## Check the code

```sh
go build ./...
go test ./...
go vet ./...
```
