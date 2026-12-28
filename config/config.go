package config

import (
	"context"
	"fmt"
	"time"

	"github.com/edaniel30/rabbitmq-kit-go/errors"
	"github.com/edaniel30/rabbitmq-kit-go/internal/logger"
)

// Logger is the interface that any logger implementation must satisfy.
// This is re-declared here to avoid import cycles with the rabbitmq package.
// The actual public interface is defined in the rabbitmq package root.
type Logger interface {
	Info(ctx context.Context, msg string, fields map[string]any)
	Error(ctx context.Context, msg string, fields map[string]any)
	Warn(ctx context.Context, msg string, fields map[string]any)
	Debug(ctx context.Context, msg string, fields map[string]any)
	Close() error
}

// Config holds the configuration for the RabbitMQ client.
type Config struct {
	// Required fields
	URI string // RabbitMQ connection URI (e.g., "amqp://user:pass@host:5672/")

	// Optional fields with defaults
	ReconnectDelay    time.Duration // Delay between reconnection attempts (default: 5s)
	Timeout           time.Duration // Default timeout for operations (default: 10s)
	PrefetchCount     int           // Number of messages to prefetch (default: 10)
	MaxRetries        int           // Maximum number of retries for failed messages (default: 3)
	PublisherConfirms bool          // Enable publisher confirms for guaranteed delivery (default: false)
	ConfirmTimeout    time.Duration // Timeout for waiting publisher confirms (default: 5s)
	Logger            Logger        // Logger for internal logging (default: DefaultLogger)

	// Circuit Breaker configuration
	CircuitBreakerEnabled          bool          // Enable circuit breaker for consumers (default: false)
	CircuitBreakerMaxFailures      int           // Max failures before opening circuit (default: 5)
	CircuitBreakerResetTimeout     time.Duration // Time to wait before attempting half-open (default: 60s)
	CircuitBreakerHalfOpenRequests int           // Max requests in half-open state (default: 3)

	// PermanentErrorClassifier reports which handler errors a retry cannot
	// fix, in addition to errors wrapped with errors.NewPermanentError: they
	// are not retried and not counted against the circuit breaker (default: nil)
	PermanentErrorClassifier func(error) bool

	// Dead Letter Queue configuration
	DLQEnabled bool      // Enable automatic DLQ setup (default: false)
	DLQConfig  DLQConfig // DLQ configuration options

	// Topology configuration
	Exchanges []ExchangeConfig // Exchanges to declare on connect
	Queues    []QueueConfig    // Queues to declare and bind on connect

	// Connection lifecycle callbacks
	OnConnectionBlocked   func(reason string) // called when broker applies backpressure (disk/memory alarm)
	OnConnectionUnblocked func()              // called when broker lifts the block
}

// Option is a functional option for configuring the client.
type Option func(*Config)

// DefaultConfig returns a Config with sensible defaults.
//
// Default values:
//   - ReconnectDelay: 5 seconds
//   - Timeout: 10 seconds
//   - PrefetchCount: 10
//   - MaxRetries: 3
//   - Logger: nil (will be set to DefaultLogger if not provided)
//   - CircuitBreakerEnabled: false
//   - CircuitBreakerMaxFailures: 5
//   - CircuitBreakerResetTimeout: 60 seconds
//   - CircuitBreakerHalfOpenRequests: 3
//   - Exchanges: empty
//   - Queues: empty
//
// Note: If Logger is nil, the broker will automatically use NewDefaultLogger().
func DefaultConfig() Config {
	return Config{
		ReconnectDelay:                 5 * time.Second,
		Timeout:                        10 * time.Second,
		PrefetchCount:                  10,
		MaxRetries:                     3,
		Logger:                         logger.New(), // Will be set to DefaultLogger in broker.New() if nil
		CircuitBreakerEnabled:          false,
		CircuitBreakerMaxFailures:      5,
		CircuitBreakerResetTimeout:     60 * time.Second,
		CircuitBreakerHalfOpenRequests: 3,
		DLQEnabled:                     false,
		DLQConfig:                      DefaultDLQConfig(),
		Exchanges:                      []ExchangeConfig{},
		Queues:                         []QueueConfig{},
	}
}

// validate checks if the configuration is valid.
func (c *Config) Validate() error {
	if c.URI == "" {
		return errors.NewConfigFieldError("URI", "is required")
	}

	if c.ReconnectDelay <= 0 {
		return errors.NewConfigFieldError("ReconnectDelay", "must be greater than 0")
	}

	if c.Timeout <= 0 {
		return errors.NewConfigFieldError("Timeout", "must be greater than 0")
	}

	if c.PrefetchCount < 0 {
		return errors.NewConfigFieldError("PrefetchCount", "cannot be negative")
	}

	if c.MaxRetries < 0 {
		return errors.NewConfigFieldError("MaxRetries", "cannot be negative")
	}

	// Validate exchanges
	for i, ex := range c.Exchanges {
		if ex.Name == "" {
			return errors.NewConfigFieldError(fmt.Sprintf("Exchanges[%d].Name", i), "is required")
		}
		if ex.Type == "" {
			return errors.NewConfigFieldError(fmt.Sprintf("Exchanges[%d].Type", i), "is required")
		}
		// Validate exchange type
		validTypes := map[string]bool{
			"direct":  true,
			"fanout":  true,
			"topic":   true,
			"headers": true,
		}
		if !validTypes[ex.Type] {
			return errors.NewConfigFieldError(
				fmt.Sprintf("Exchanges[%d].Type", i),
				fmt.Sprintf("must be one of: direct, fanout, topic, headers (got: %s)", ex.Type),
			)
		}
	}

	if c.DLQConfig.MaxLength < 0 {
		return errors.NewConfigFieldError("DLQConfig.MaxLength", "cannot be negative")
	}

	switch c.DLQConfig.Overflow {
	case "", DLQOverflowDropHead, DLQOverflowRejectPublish:
	default:
		return errors.NewConfigFieldError(
			"DLQConfig.Overflow",
			fmt.Sprintf("must be one of: %s, %s (got: %s)", DLQOverflowDropHead, DLQOverflowRejectPublish, c.DLQConfig.Overflow),
		)
	}

	// Validate queues
	for i, q := range c.Queues {
		if q.Name == "" {
			return errors.NewConfigFieldError(fmt.Sprintf("Queues[%d].Name", i), "is required")
		}
	}

	return nil
}

// WithURI sets the RabbitMQ connection URI.
//
// Example: "amqp://guest:guest@localhost:5672/"
func WithURI(uri string) Option {
	return func(c *Config) {
		c.URI = uri
	}
}

// WithReconnectDelay sets the delay between reconnection attempts.
//
// Default: 5 seconds
func WithReconnectDelay(delay time.Duration) Option {
	return func(c *Config) {
		c.ReconnectDelay = delay
	}
}

// WithTimeout sets the default timeout for operations.
//
// Default: 10 seconds
func WithTimeout(timeout time.Duration) Option {
	return func(c *Config) {
		c.Timeout = timeout
	}
}

// WithPrefetchCount sets the number of messages to prefetch per consumer.
//
// This controls how many unacknowledged messages can be delivered to a consumer.
// Default: 10
func WithPrefetchCount(count int) Option {
	return func(c *Config) {
		c.PrefetchCount = count
	}
}

// WithMaxRetries sets the maximum number of retries for failed messages.
//
// When a message handler returns an error, the message will be retried
// up to MaxRetries times before being discarded or sent to a DLQ.
// Default: 3
func WithMaxRetries(retries int) Option {
	return func(c *Config) {
		c.MaxRetries = retries
	}
}

// WithExchanges sets the exchanges to declare on connection.
//
// These exchanges will be automatically created when the client connects.
// If the exchange already exists, it will be validated against the config.
func WithExchanges(exchanges []ExchangeConfig) Option {
	return func(c *Config) {
		c.Exchanges = exchanges
	}
}

// WithQueues sets the queues to declare and bind on connection.
//
// These queues will be automatically created and bound to their respective
// exchanges when the client connects.
func WithQueues(queues []QueueConfig) Option {
	return func(c *Config) {
		c.Queues = queues
	}
}

// WithPublisherConfirms enables or disables publisher confirms.
//
// When enabled, the client will wait for RabbitMQ to confirm that messages
// have been received and persisted. This provides guaranteed delivery but
// has a performance impact.
//
// Recommended for production environments where message loss is not acceptable.
// Default: false
func WithPublisherConfirms(enabled bool) Option {
	return func(c *Config) {
		c.PublisherConfirms = enabled
	}
}

// WithConfirmTimeout sets the timeout for waiting publisher confirms.
//
// This is only used when PublisherConfirms is enabled.
// Default: 5 seconds
func WithConfirmTimeout(timeout time.Duration) Option {
	return func(c *Config) {
		c.ConfirmTimeout = timeout
	}
}

// WithLogger sets a custom logger for the RabbitMQ client.
//
// This allows you to inject your own logger implementation (zap, logrus, zerolog, etc.)
// instead of using the default logger.
//
// Example with custom logger:
//
//	type MyLogger struct{}
//
//	func (l *MyLogger) Info(ctx context.Context, msg string, fields map[string]any) {
//	    // Your logging implementation
//	}
//	// ... implement other methods
//
//	client, _ := broker.New(
//	    config.DefaultConfig(),
//	    config.WithLogger(&MyLogger{}),
//	)
//
// Default: DefaultLogger (writes to stdout with timestamps)
// Use rabbitmq.NewDefaultLogger() to create the default logger.
func WithLogger(log Logger) Option {
	return func(c *Config) {
		c.Logger = log
	}
}

// WithCircuitBreaker enables or disables the circuit breaker for consumers.
//
// When enabled, the consumer will automatically stop processing messages
// when error rates are too high, protecting against cascading failures.
//
// The circuit breaker has three states:
//   - Closed: Normal operation, all messages processed
//   - Open: Too many failures, messages are rejected (nacked without requeue)
//   - Half-Open: Testing recovery, limited messages allowed
//
// Example:
//
//	eventBus, _ := rabbitmq.NewEventBus(
//	    config.DefaultConfig(),
//	    config.WithCircuitBreaker(true),
//	    config.WithCircuitBreakerMaxFailures(10),
//	    config.WithCircuitBreakerResetTimeout(2 * time.Minute),
//	)
//
// Default: false (disabled)
func WithCircuitBreaker(enabled bool) Option {
	return func(c *Config) {
		c.CircuitBreakerEnabled = enabled
	}
}

// WithCircuitBreakerMaxFailures sets the maximum number of consecutive
// failures before opening the circuit.
//
// Default: 5
func WithCircuitBreakerMaxFailures(n int) Option {
	return func(c *Config) {
		c.CircuitBreakerMaxFailures = n
	}
}

// WithCircuitBreakerResetTimeout sets how long to wait in open state
// before attempting to transition to half-open.
//
// Default: 60 seconds
func WithCircuitBreakerResetTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.CircuitBreakerResetTimeout = d
	}
}

// WithCircuitBreakerHalfOpenRequests sets the number of requests to allow
// in half-open state before deciding whether to close or re-open the circuit.
//
// Default: 3
func WithCircuitBreakerHalfOpenRequests(n int) Option {
	return func(c *Config) {
		c.CircuitBreakerHalfOpenRequests = n
	}
}

// WithDLQ enables automatic Dead Letter Queue (DLQ) setup with default configuration.
//
// When enabled, the library will automatically:
//   - Create a Dead Letter Exchange (DLX) named "dlx.exchange"
//   - Create DLQ queues with prefix "dlq." for each main queue
//   - Configure main queues to route failed messages to DLQ
//
// Example:
//
//	eventBus, _ := rabbitmq.NewEventBus(
//	    config.DefaultConfig(),
//	    config.WithDLQ(true),
//	)
//
// Default: false (disabled)
func WithDLQ(enabled bool) Option {
	return func(c *Config) {
		c.DLQEnabled = enabled
	}
}

// WithCustomDLQ enables DLQ with custom configuration.
//
// This allows full control over DLX naming, queue prefix, exchange type, etc.
//
// Example:
//
//	eventBus, _ := rabbitmq.NewEventBus(
//	    config.DefaultConfig(),
//	    config.WithCustomDLQ(config.DLQConfig{
//	        ExchangeName: "my.custom.dlx",
//	        QueuePrefix:  "failed.",
//	        ExchangeType: "topic",
//	        Durable:      true,
//	    }),
//	)
func WithCustomDLQ(dlqConfig DLQConfig) Option {
	return func(c *Config) {
		c.DLQEnabled = true
		c.DLQConfig = dlqConfig
	}
}

// WithDLQExchange sets the Dead Letter Exchange name.
//
// Default: "dlx.exchange"
func WithDLQExchange(exchangeName string) Option {
	return func(c *Config) {
		c.DLQConfig.ExchangeName = exchangeName
	}
}

// WithDLQPrefix sets the prefix for DLQ queue names.
//
// Default: "dlq."
func WithDLQPrefix(prefix string) Option {
	return func(c *Config) {
		c.DLQConfig.QueuePrefix = prefix
	}
}

// WithDLQMaxLength caps each DLQ at n messages (x-max-length). When a DLQ is
// full, RabbitMQ discards its oldest message to make room for the new one
// (drop-head) unless WithDLQOverflow says otherwise. Zero means no cap.
//
// RabbitMQ refuses to redeclare an existing queue with different arguments, so
// setting or changing the cap on a DLQ that already exists requires deleting
// it first (its messages are lost), or capping it with a policy instead.
//
// Example:
//
//	eventBus, _ := rabbitmq.NewEventBus(
//	    config.DefaultConfig(),
//	    config.WithDLQ(true),
//	    config.WithDLQMaxLength(10000),
//	)
//
// Default: 0 (no cap)
func WithDLQMaxLength(n int) Option {
	return func(c *Config) {
		c.DLQConfig.MaxLength = n
	}
}

// WithDLQOverflow sets what RabbitMQ does when a DLQ capped by WithDLQMaxLength
// is full: config.DLQOverflowDropHead discards the oldest message,
// config.DLQOverflowRejectPublish drops the new one.
//
// Default: config.DLQOverflowDropHead
func WithDLQOverflow(behavior string) Option {
	return func(c *Config) {
		c.DLQConfig.Overflow = behavior
	}
}

// WithPermanentErrors sets which handler errors are permanent, i.e. a retry
// cannot fix them (invalid data, an entity that no longer exists). The
// consumer nacks those messages without requeue (to the DLQ if configured),
// does not retry them and does not count them against the circuit breaker.
// Errors wrapped with errors.NewPermanentError are permanent regardless, and
// errors wrapped with errors.NewExpectedRetryError are always retried.
//
// Example:
//
//	config.WithPermanentErrors(func(err error) bool {
//	    return domain.IsInvalidInputError(err) || domain.IsNotFoundError(err)
//	})
func WithPermanentErrors(classifier func(error) bool) Option {
	return func(c *Config) {
		c.PermanentErrorClassifier = classifier
	}
}

// WithConnectionBlockedCallback registers callbacks for broker-level flow control.
// onBlocked is called with the broker's reason string when the connection is blocked
// (e.g. disk or memory alarm). onUnblocked is called when the block is lifted.
// Either argument may be nil to ignore that event.
func WithConnectionBlockedCallback(onBlocked func(reason string), onUnblocked func()) Option {
	return func(c *Config) {
		c.OnConnectionBlocked = onBlocked
		c.OnConnectionUnblocked = onUnblocked
	}
}
