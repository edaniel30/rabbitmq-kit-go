# rabbitmq-kit-go

A production-ready RabbitMQ library for Go with high-level abstractions for event-driven architectures following Domain-Driven Design patterns.

[![Go Version](https://img.shields.io/badge/Go-1.21%2B-blue.svg)](https://golang.org)
[![Coverage](https://img.shields.io/badge/coverage-81%25-green.svg)](https://github.com/edaniel30/rabbitmq-kit-go)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

## Installation

```bash
go get github.com/edaniel30/rabbitmq-kit-go
```

## Quick Start

### Publisher

```go
package main

import (
    "context"
    "log"

    "github.com/edaniel30/rabbitmq-kit-go"
    "github.com/edaniel30/rabbitmq-kit-go/config"
)

func main() {
    // Create EventBus
    eventBus, err := rabbitmq.NewEventBus(
        config.DefaultConfig(),
        config.WithURI("amqp://guest:guest@localhost:5672/"),
        config.WithPublisherConfirms(true),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer eventBus.Close()

    // Publish event
    event := &UserCreatedEvent{
        UserID: "user-123",
        Email:  "user@example.com",
    }

    if err := eventBus.Publish(context.Background(), event); err != nil {
        log.Printf("Failed to publish: %v", err)
    }
}
```

### Consumer

```go
package main

import (
    "log"

    "github.com/edaniel30/rabbitmq-kit-go"
    "github.com/edaniel30/rabbitmq-kit-go/config"
    "github.com/edaniel30/rabbitmq-kit-go/router"
)

func main() {
    eventBus, _ := rabbitmq.NewEventBus(
        config.DefaultConfig(),
        config.WithURI("amqp://guest:guest@localhost:5672/"),
    )
    defer eventBus.Close()

    // Register handlers
    eventBus.RegisterHandler("user.created", func(ctx *router.MessageContext) error {
        var user map[string]any
        if err := ctx.BindJSON(&user); err != nil {
            return err // Will retry
        }
        log.Printf("User created: %+v", user)
        return nil // Will ACK
    })

    // Start consuming with 5 workers
    eventBus.StartConsume("users.queue", 5)
    select {} // Keep running
}
```

## Documentation

### 📖 [Configuration Guide](docs/CONFIGURATION.md)
All configuration options, topology setup, and common patterns.

### ⚡ [Circuit Breaker](docs/CIRCUIT_BREAKER.md)
Protect your services from cascading failures with automatic circuit breaking.

### 💀 [Dead Letter Queue (DLQ)](docs/DLQ.md)
Handle failed messages, requeue from DLQ, and monitor poison messages.

### 🚀 [Batch Publishing](docs/BATCH_PUBLISHING.md)
Pipelined batch publishing and async worker pools for maximum throughput.

## Key Concepts

### Event Interface

Events must implement the `Event` interface:

```go
type UserCreatedEvent struct {
    UserID string `json:"user_id"`
    Email  string `json:"email"`
}

func (e *UserCreatedEvent) Type() string             { return "user.created" }
func (e *UserCreatedEvent) Exchange() string         { return "users.exchange" }
func (e *UserCreatedEvent) Headers() map[string]any  { return nil } // or custom headers
func (e *UserCreatedEvent) ToMap() map[string]any {
    return map[string]any{
        "type":    e.Type(),
        "user_id": e.UserID,
        "email":   e.Email,
    }
}
```

A `trace_id` header is automatically injected on publish if not already present (or empty) in `Headers()`: the OpenTelemetry trace ID of the publishing context, or a new UUID without telemetry. When consuming, retrieve it with `ctx.GetTraceID()`.

### Distributed Tracing (OpenTelemetry)

With OpenTelemetry set up in the application (a global `TracerProvider` and the W3C `TraceContext` propagator, as http-platform-go's telemetry does), the kit traces messages with no configuration:

- `Publish` / `PublishBatch` record a **PRODUCER** span (`publish <routing key>`) and write the trace context into the message headers (`traceparent`).
- The consumer extracts it and records a **CONSUMER** span (`process <event type>`), child of the producer span; a handler error sets the span status to Error, except one wrapped with `errors.NewExpectedRetryError`: it is retried as usual, but recorded as an `expected retry` event with `messaging.rabbitmq.expected_retry=true`, so routine conflicts do not raise the error rate.
- The handler gets that span through `msg.Context()`. Derive the handler's contexts from it instead of `context.Background()`, so its own spans (HTTP clients, databases) and logs join the trace of the request that published the event:

```go
func (h *Handler) Execute(msg *router.MessageContext) error {
    ctx, cancel := context.WithTimeout(msg.Context(), 30*time.Second)
    defer cancel()
    // ...
}
```

Without telemetry the global provider and propagator are no-ops: no spans, no extra headers, nothing changes. Retries keep the original `traceparent`, so every attempt joins the same trace.

### Handler Return Values

```go
eventBus.RegisterHandler("user.created", func(ctx *router.MessageContext) error {
    // return nil      → ACK (message processed)
    // return error    → NACK with retry (uses x-retry-count)
    //                   After MaxRetries → NACK without requeue (goes to DLQ)
    // return errors.NewPermanentError(err)
    //                 → NACK without requeue at once: no retries, not counted
    //                   by the circuit breaker (goes to DLQ)
})
```

**Permanent errors.** Some failures cannot be fixed by retrying: invalid or forged message data, an entity that no longer exists. Retrying them wastes the retries, and every one counts against the circuit breaker, so a few malformed messages can open it and get legitimate ones rejected. Mark them permanent, per error with `errors.NewPermanentError(err)`, or for the whole consumer with a classifier:

```go
eventBus, _ := rabbitmq.NewEventBus(
    config.DefaultConfig(),
    config.WithPermanentErrors(func(err error) bool {
        return domain.IsInvalidInputError(err) || domain.IsNotFoundError(err)
    }),
)
```

An error wrapped with `errors.NewExpectedRetryError` is always retried, even if the classifier matches it.

### Publisher Confirms

```go
eventBus, _ := rabbitmq.NewEventBus(
    config.DefaultConfig(),
    config.WithPublisherConfirms(true),
    config.WithConfirmTimeout(5 * time.Second),
)

// Publish waits for confirmation
err := eventBus.Publish(ctx, event)
// Returns ErrPublishNotConfirmed on NACK
// Returns ErrPublishConfirmTimeout on timeout
```

## Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithURI` | **(required)** | RabbitMQ connection URI |
| `WithPublisherConfirms` | `false` | Enable guaranteed delivery |
| `WithConfirmTimeout` | `5s` | Timeout for confirmations |
| `WithMaxRetries` | `3` | Max retry attempts |
| `WithPrefetchCount` | `10` | Unacked messages per worker |
| `WithCircuitBreaker` | `false` | Enable circuit breaker |
| `WithPermanentErrors` | `nil` | Handler errors that are not retried nor counted by the circuit breaker |
| `WithDLQ` | `false` | Auto-setup DLQ infrastructure |
| `WithDLQMaxLength` | `0` (no cap) | Maximum messages per DLQ (`x-max-length`) |
| `WithDLQOverflow` | `drop-head` | What a full DLQ does: `drop-head` or `reject-publish` |

See [Configuration Guide](docs/CONFIGURATION.md) for all options.

## Batch Publishing

### Pipelined Batch (5-10x faster)

```go
events := []Event{event1, event2, event3}

// Pipelining: send all first, wait for all confirms
result, err := eventBus.PublishBatch(ctx, events,
    config.WithPipelining(true),
)
```

### Sequential Batch

```go
// Sequential: publish one by one (legacy mode)
result, err := eventBus.PublishBatch(ctx, events,
    config.WithPipelining(false),
)
```

See [Batch Publishing Guide](docs/BATCH_PUBLISHING.md) for performance comparisons.

## Circuit Breaker

Protect consumers from cascading failures:

```go
eventBus, _ := rabbitmq.NewEventBus(
    config.DefaultConfig(),
    config.WithCircuitBreaker(true, 5, 10*time.Second, 3),
)

// After 5 failures → Circuit OPEN (reject all)
// After 10s → Circuit HALF-OPEN (allow 3 test requests)
// After 3 successes → Circuit CLOSED (normal operation)
```

See [Circuit Breaker Guide](docs/CIRCUIT_BREAKER.md).

## Dead Letter Queue (DLQ)

### Auto-setup DLQ

```go
eventBus, _ := rabbitmq.NewEventBus(
    config.DefaultConfig(),
    config.WithDLQ(true),
)

// Automatically creates:
// - dlx.exchange (DLX)
// - dlq.{queue_name} for each queue
// - Bindings with proper routing
```

### Capping the DLQ length

By default a DLQ grows without limit. `WithDLQMaxLength(n)` declares each `dlq.*` queue with
`x-max-length: n`; when it is full RabbitMQ discards the oldest message (`x-overflow: drop-head`).
`WithDLQOverflow(config.DLQOverflowRejectPublish)` keeps the oldest messages instead and drops
new ones.

```go
eventBus, _ := rabbitmq.NewEventBus(
    config.DefaultConfig(),
    config.WithDLQ(true),
    config.WithDLQMaxLength(10000),
    config.WithDLQOverflow(config.DLQOverflowDropHead), // default
)
```

Messages dropped by the cap are lost: alert on DLQ depth before it is reached.

**Existing DLQs**: RabbitMQ refuses to redeclare a queue with different arguments
(`PRECONDITION_FAILED - inequivalent arg 'x-max-length'`), so adding, changing or removing the cap on a
DLQ that already exists makes `NewEventBus` fail until the queue is deleted (its messages are lost)
and the kit declares it again. To cap existing DLQs without recreating them, leave this option unset
and apply a policy instead:

```bash
rabbitmqctl set_policy dlq-max-length '^dlq\.' '{"max-length":10000,"overflow":"drop-head"}' --apply-to queues
```

### Manual DLQ Handler

```go
eventBus.RegisterDLQHandler("user.created", func(ctx *router.MessageContext) error {
    dlqMsg := router.NewDLQMessage(ctx)

    log.Printf("Failed after %d retries: %s",
        dlqMsg.RetryCount,
        dlqMsg.GetDeathInfo(),
    )

    // Requeue if appropriate
    if dlqMsg.ShouldRetry(10) {
        return eventBus.RequeueFromDLQ(context.Background(), dlqMsg, true)
    }

    return nil // Discard
})

eventBus.StartConsumeDLQ("dlq.users.queue", 1)
```

See [DLQ Guide](docs/DLQ.md).

## Error Handling

```go
import "github.com/edaniel30/rabbitmq-kit-go/errors"

// Sentinel errors
errors.ErrPublishNotConfirmed   // NACK from broker
errors.ErrPublishConfirmTimeout // Confirmation timeout
errors.ErrMaxRetriesExceeded    // Exceeded max retries
errors.ErrClientClosed          // Client closed

// Typed errors
&errors.PublishError{Exchange: "users", RoutingKey: "user.created", Cause: err}
&errors.ConsumeError{Queue: "users.queue", Cause: err}
&errors.TopologyError{Operation: "declare_exchange", Resource: "users", Cause: err}
```

## Production Best Practices

1. **Always enable Publisher Confirms** for critical messages
2. **Configure DLQ** for failed message handling
3. **Set appropriate prefetch**:
   - Fast processing (<100ms): 50-100
   - Medium (100ms-1s): 10-20
   - Slow (>1s): 1-5
4. **Use Circuit Breaker** to prevent cascading failures
5. **Monitor DLQ** for poison messages
6. **Use context timeouts** for all operations
7. **Graceful shutdown**: `defer eventBus.Close()`

## Requirements

- Go 1.21+
- RabbitMQ 3.8+

## Contributing

We welcome contributions! Please ensure:
- All tests pass (`make test`)
- Coverage meets 80% threshold (`make test-coverage`)
- Code follows Go best practices

## License

MIT License - see [LICENSE](LICENSE) file for details.