# RabbitMQ order lab

**Start with [one order and six short files](diagram/README.md).** Run `go run ./rabbitmq/ecommerce/diagram` from the repository root.

## Dashboard and load test

Send one order to three independent consumers, then measure what happens at 10,000 orders per minute. The HTTP requests, RabbitMQ routing and acknowledgements are real. All three consumers simulate their work with short delays. No money moves, no stock changes and no email leaves your machine.

## Start the lab

Use Go 1.24.2 or later and a local RabbitMQ broker. If you already have the sibling Docker lab, start Docker Desktop and run these commands from the repository root.

```sh
docker compose -f ../system-design-lab/compose.yaml up -d --wait rabbitmq
go run ./rabbitmq/ecommerce
```

If RabbitMQ is already running, only the Go command is needed. The default connection is `amqp://guest:guest@localhost:5672/`. Use a disposable broker for this exercise. You can override the connection with `AMQP_URL`.

Open [Order flow](http://127.0.0.1:8080). The server listens only on your Mac. Run one durable dashboard per broker. Ctrl+C stops the Go process and resets its counters, but the queues keep unfinished work. Use `go run ./rabbitmq/ecommerce -port 8081` if port 8080 is busy. Set `LAB_PORT=8081` for k6 in that case.

## First experiment

1. Click **Send 1 order**. Each service processes one copy. The completed order counter increases by one.
2. Pause **Notification** under the email queue, then click **Send 100 orders**. Payment and Inventory keep up while the email backlog grows.
3. Open [RabbitMQ queues](http://127.0.0.1:15672/#/queues) and look for `edu.durable.orders.email`. Wait a few seconds for the broker metrics to refresh. With prefetch 4 you should see 96 ready and 4 unacknowledged messages if the queue was empty before the test.
4. Resume Email. Its workers finish pending deliveries. A pause lets any work already in progress finish.

The dashboard shows accepted orders minus unique processed IDs per service. This includes in-flight work, so it can differ from RabbitMQ's ready count.

## What happens if RabbitMQ goes down?

Run this from the repository root with Docker running. It starts and kills a **separate test broker** and removes it afterward. The dashboard and your existing queues stay online.

```sh
RABBITMQ_RESTART_TEST=1 go test -race -v -count=1 -run '^TestBrokerRestart$' ./rabbitmq/ecommerce
```

1. Pause all three consumers and publish **12 orders**. The API waits for a broker confirmation before it returns HTTP 202.
2. Kill the test broker. The dashboard API stays up. A new order gets **503** while offline and can be retried after reconnection.
3. Restart RabbitMQ with the same disk. The app restores the channels, bindings and consumers. Resume the workers and check for **12 unique orders per service**, or 36 deliveries in total.
4. Retry the rejected order. The test also removes all bindings, checks that an unroutable order gets 503, then verifies that the bindings are restored.

| Feature | Where to read | What it does |
| --- | --- | --- |
| Durable queues and exchange | [rabbit.go](rabbit.go) and [publisher.go](publisher.go) | The named queues and exchange survive broker restarts. |
| Persistent messages | [publisher.go](publisher.go) | Every order uses `amqp.Persistent`. |
| Publisher confirms | [publisher.go](publisher.go) | Wait for a positive confirmation. Mandatory publishing also detects when zero queues match. |
| Automatic reconnection | [reconnect.go](reconnect.go) | Wait 1, 2, 4, then up to 8 seconds between connection attempts. Rebuild all channels and consumers before enabling orders. |

The dashboard counts confirmed publications and completed deliveries separately. The broker can confirm an order before any consumer processes it. Each worker sends its own ACK after processing.

## Trace an order

```mermaid
flowchart TD
    Client[POST /orders] --> API[Order service]
    API --> F{edu.durable.orders.created · fanout}
    F --> P[Payment queue]
    F --> I[Inventory queue]
    F --> E[Email queue]
    P --> Pay[Payment · 8 ms]
    I --> Stock[Inventory · 4 ms]
    E --> Mail[Notification · 2 ms]
```

All three services run in one Go process. Each service has a separate AMQP channel, one consumer and four competing worker goroutines. A fanout exchange sends a copy to each bound queue. The four workers in a queue share that queue's copy.

- [main.go](main.go) validates orders, reserves IDs, and returns HTTP 202 when RabbitMQ confirms the publish. A publisher confirm does not mean all services have finished.
- [rabbit.go](rabbit.go) declares and binds the three queues, then acknowledges each delivery after the simulated work.
- [tracker.go](tracker.go) tracks which services have processed each order. Completion requires all three. A second delivery increments the duplicate counter.
- [index.html](index.html) reads the counters and controls each service.

Try this in a second terminal. Repeat the POST with the same ID to see HTTP 409.

```sh
curl -i http://127.0.0.1:8080/orders -H 'Content-Type: application/json' \
  -d '{"id":"example-1","sku":"BOOK-01","quantity":2}'
curl 'http://127.0.0.1:8080/runs/example?count=1'
```

## Test the minute target

Resume all services first. From the repository root, run one of these k6 commands while the server is running.

```sh
# Short rehearsal with 200 orders
K6_NO_USAGE_REPORT=true BATCHES=20 k6 run -q rabbitmq/ecommerce/load-test/orders.js

# Full run with 10,000 orders
K6_NO_USAGE_REPORT=true k6 run -q rabbitmq/ecommerce/load-test/orders.js
```

[The load test](load-test/orders.js) schedules batches of 10 orders every 60 ms. A unique prefix isolates each run from manual orders and previous tests. The dashboard shows cumulative totals, while the run URL printed by k6 shows only that test.

| Check | Passing result for the full run |
| --- | --- |
| Order API | All 10,000 responses are 202, p95 below 100 ms |
| Processed IDs in payment, inventory, email order | 10,000 each |
| Duplicates | Zero observed when the run is checked |
| ElapsedMS | At most 60,000 ms from first order registration to last simulated completion |
| CompletionP95MS | Reported for learning, measured from registration to all three acknowledgements being sent |

The script allows up to 10 extra seconds to inspect a backlog. Finishing late fails the time check. k6's overall iteration rate includes setup and teardown. The run report measures the order processing window.

## Limits of this exercise

The ledger lives in memory and grows until the Go process restarts. The dashboard tracks only orders registered during that process. A broker restart preserves the dashboard counters while Go stays running. Restarting Go can leave older messages for workers to drain without the original counters. The durable queues use `edu.durable.orders.*` to avoid the original temporary queues. No old messages are migrated.

If a connection drops during publication, the result may be unknown. The API returns 503 and keeps that ID reserved in memory to avoid blindly publishing a duplicate. There is no persistent outbox or automatic replay of HTTP requests. A confirm does not prove every expected binding exists. Consumers can receive a message again after a disconnect. Losing the broker disk can still lose data.

The email consumer reacts to order creation and cannot infer that payment or inventory succeeded. A real purchase confirmation would need a later event after those steps succeed. This exercise measures a single local machine with simulated delays.
