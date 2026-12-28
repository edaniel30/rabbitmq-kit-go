package config

// Overflow behaviors for a DLQ with a maximum length (see DLQConfig.MaxLength).
const (
	// DLQOverflowDropHead discards the oldest messages of a full DLQ to make room
	// for new ones. This is the default.
	DLQOverflowDropHead = "drop-head"

	// DLQOverflowRejectPublish refuses new dead-lettered messages while the DLQ is
	// full; RabbitMQ drops them, so the newest failures are the ones lost.
	DLQOverflowRejectPublish = "reject-publish"
)

// DLQConfig holds the configuration for Dead Letter Queue (DLQ) setup.
//
// When enabled, the library will automatically:
//   - Create a Dead Letter Exchange (DLX)
//   - Create a Dead Letter Queue (DLQ) with naming pattern "dlq.{queueName}"
//   - Configure main queues with x-dead-letter-exchange and x-dead-letter-routing-key
//   - Route failed messages (after max retries) to DLQ for analysis
//
// Example:
//
//	cfg := config.DefaultConfig()
//	cfg.DLQEnabled = true
//	cfg.DLQConfig = config.DLQConfig{
//	    ExchangeName: "my.dlx",
//	    QueuePrefix:  "dlq.",
//	}
type DLQConfig struct {
	// ExchangeName is the name of the Dead Letter Exchange.
	// Default: "dlx.exchange"
	ExchangeName string

	// QueuePrefix is the prefix to use for DLQ queue names.
	// The full DLQ name will be: QueuePrefix + original queue name
	// Default: "dlq."
	QueuePrefix string

	// ExchangeType is the type of the Dead Letter Exchange.
	// Default: "direct"
	ExchangeType string

	// Durable specifies if the DLX and DLQ should be durable.
	// Default: true
	Durable bool

	// AutoDelete specifies if the DLX and DLQ should be auto-deleted.
	// Default: false
	AutoDelete bool

	// MaxLength caps the number of messages each DLQ holds (x-max-length).
	// Zero means no cap.
	// Default: 0
	MaxLength int

	// Overflow is what RabbitMQ does when a capped DLQ is full (x-overflow):
	// DLQOverflowDropHead or DLQOverflowRejectPublish. Used only when MaxLength
	// is set; empty means DLQOverflowDropHead.
	// Default: ""
	Overflow string
}

// DefaultDLQConfig returns a DLQConfig with sensible defaults.
func DefaultDLQConfig() DLQConfig {
	return DLQConfig{
		ExchangeName: "dlx.exchange",
		QueuePrefix:  "dlq.",
		ExchangeType: "direct",
		Durable:      true,
		AutoDelete:   false,
	}
}

// GetDLQName returns the DLQ queue name for a given queue.
//
// Example:
//
//	dlqConfig := config.DefaultDLQConfig()
//	dlqName := dlqConfig.GetDLQName("orders.queue")
//	// Returns: "dlq.orders.queue"
func (c *DLQConfig) GetDLQName(queueName string) string {
	return c.QueuePrefix + queueName
}

// QueueArgs returns the arguments to declare each DLQ with: x-max-length and
// x-overflow when MaxLength is set, nil otherwise.
func (c *DLQConfig) QueueArgs() map[string]any {
	if c.MaxLength <= 0 {
		return nil
	}
	overflow := c.Overflow
	if overflow == "" {
		overflow = DLQOverflowDropHead
	}
	return map[string]any{
		"x-max-length": int64(c.MaxLength),
		"x-overflow":   overflow,
	}
}

// GetDLXRoutingKey returns the routing key for DLX bindings.
//
// By default, uses the original queue name as the routing key.
func (c *DLQConfig) GetDLXRoutingKey(queueName string) string {
	return queueName
}
