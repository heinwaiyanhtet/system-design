# Follow one order

With RabbitMQ running, run this from the repository root.

```sh
go run ./rabbitmq/ecommerce/diagram
```

```text
                      01  Client / API
                           POST /orders
                                ↓
                      02  Order Service
                                ↓
        ┌─────── 03  RabbitMQ fanout exchange ───────┐
        │                       │                    │
        ↓                       ↓                    ↓
   Payment queue         Inventory queue        Email queue
        ↓                       ↓                    ↓
   04  Payment           05  Inventory       06  Notification
```

1. [Client](01_client.go) orders two books at $10 each.
2. [Order Service](02_order_service.go) receives the HTTP request and publishes one message.
3. [RabbitMQ](03_rabbitmq.go) copies it into three queues.

The last three files run in parallel, so they can print in any order.

| Queue | Service | Simulated result |
| --- | --- | --- |
| Payment | [04 Payment](04_payment_service.go) | Charge $20 |
| Inventory | [05 Inventory](05_inventory_service.go) | Reserve two books, leaving eight |
| Email | [06 Notification](06_notification_service.go) | Send an order receipt |

Try changing `"quantity":2` to `"quantity":3` in the client. Run again and look for $30 and seven books left.

[main.go](main.go) starts a temporary HTTP server, connects the parts and waits for three acknowledgements. All services run in one Go process. Each run starts fresh and uses its own temporary queues, separate from the dashboard.
