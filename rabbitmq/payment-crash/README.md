# Payment succeeds, then the worker crashes before ACK

Start RabbitMQ and run this from the repository root.

```sh
go run ./rabbitmq/payment-crash
```

One command runs three separate experiments. Each publishes one order to RabbitMQ. A local HTTP server simulates charging $100. Only the worker process crashes. Watch for `redelivered=true` when RabbitMQ hands the order to a fresh worker.

| Experiment | Where the first worker stops | What the replacement does | Total |
| --- | --- | --- | --- |
| unprotected | After payment, before saving the receipt | Charges again | $200 |
| provider-key | After payment, before saving the receipt | Sends the same key and gets the first receipt back | $100 |
| after-save | After saving the receipt, before ACK | Reads the receipt and skips the provider | $100 |

Try `go run ./rabbitmq/payment-crash -fail 50` to give the first delivery a 50% chance of crashing. All three cases use the same random decision so the comparison stays fair. The recovery worker always gets to finish. Use `-fail 0` for a normal run.

## Where to read

1. [RabbitMQ](01_rabbitmq.go) publishes once and checks the requeue.
2. [Payment service](02_payment_service.go) checks for a receipt, calls the provider if needed, saves the receipt, then sends ACK. Look for the two calls to `os.Exit`.
3. [Fake provider](03_payment_provider.go) returns the previous receipt when it sees the same payment key again.

The receipt file survives a worker restart. The fake provider stores its keys in memory while the experiment runs. [The runner](main.go) checks the charge count, request count, receipt and queue state, then removes the temporary files and queue. No real payments or persistent payment database are involved.
