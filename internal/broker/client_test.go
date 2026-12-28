package broker

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/edaniel30/rabbitmq-kit-go/config"
	"github.com/edaniel30/rabbitmq-kit-go/internal/logger"
	rabbitTest "github.com/edaniel30/rabbitmq-kit-go/testing"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Shared container for all integration tests in this package
var sharedContainer *rabbitTest.RabbitMQContainer

// TestMain sets up a single RabbitMQ container for all tests
func TestMain(m *testing.M) {
	// Setup shared container (will be used only by integration tests)
	sharedContainer = rabbitTest.SetupRabbitMQContainer(&testing.T{})

	// Run tests
	code := m.Run()

	// Teardown
	if sharedContainer != nil {
		sharedContainer.Teardown(&testing.T{})
	}

	os.Exit(code)
}

func TestClient_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Run("New creates client and connects successfully", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()

		client, err := New(cfg)
		require.NoError(t, err)
		require.NotNil(t, client)
		assert.True(t, client.IsConnected())

		err = client.Close()
		assert.NoError(t, err)
		assert.False(t, client.IsConnected())
	})

	t.Run("New with topology setup", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		cfg.Exchanges = []config.ExchangeConfig{
			{Name: "test.exchange", Type: "topic", Durable: true},
		}
		cfg.Queues = []config.QueueConfig{
			{
				Name:        "test.queue",
				Durable:     true,
				Exchange:    "test.exchange",
				RoutingKeys: []string{"test.#"},
			},
		}

		client, err := New(cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		assert.True(t, client.IsConnected())
	})

	t.Run("GetChannel returns channel", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()

		client, err := New(cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		ch, err := client.GetChannel()
		require.NoError(t, err)
		assert.NotNil(t, ch)
	})

	t.Run("NewContext creates context with timeout", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		cfg.Timeout = 5 * time.Second

		client, err := New(cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		ctx, cancel := client.NewContext()
		defer cancel()

		deadline, ok := ctx.Deadline()
		assert.True(t, ok)
		assert.True(t, time.Until(deadline) > 0)
		assert.True(t, time.Until(deadline) <= 5*time.Second)
	})

	t.Run("Close is idempotent", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()

		client, err := New(cfg)
		require.NoError(t, err)

		err = client.Close()
		assert.NoError(t, err)

		// Second close should not error
		err = client.Close()
		assert.NoError(t, err)
	})

	t.Run("GetChannel returns error when closed", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()

		client, err := New(cfg)
		require.NoError(t, err)

		_ = client.Close()

		_, err = client.GetChannel()
		assert.Error(t, err)
	})
}

func TestClient_DLQ(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Run("DLQ setup creates exchanges and queues", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		cfg.DLQEnabled = true
		cfg.Exchanges = []config.ExchangeConfig{
			{Name: "orders.exchange", Type: "topic", Durable: true},
		}
		cfg.Queues = []config.QueueConfig{
			{
				Name:        "orders.queue",
				Durable:     true,
				Exchange:    "orders.exchange",
				RoutingKeys: []string{"order.#"},
			},
		}

		client, err := New(cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		assert.True(t, client.IsConnected())
		// DLQ and DLX should be created automatically
	})

	t.Run("DLQ with custom config", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		cfg.DLQEnabled = true
		cfg.DLQConfig = config.DLQConfig{
			ExchangeName: "custom.dlx",
			QueuePrefix:  "failed.",
			ExchangeType: "topic",
			Durable:      true,
		}
		cfg.Queues = []config.QueueConfig{
			{Name: "test.custom.queue", Durable: true},
		}

		client, err := New(cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		assert.True(t, client.IsConnected())
	})
}

func TestClient_DLQMaxLength_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	// newCappedClient declares queueName with a DLQ capped at two messages.
	newCappedClient := func(t *testing.T, queueName, overflow string) *Client {
		t.Helper()
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		cfg.DLQEnabled = true
		cfg.DLQConfig.MaxLength = 2
		cfg.DLQConfig.Overflow = overflow
		cfg.Queues = []config.QueueConfig{{Name: queueName, Durable: true}}

		client, err := New(cfg)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		return client
	}

	// deadLetter publishes bodies "1".."n" to the DLX, as RabbitMQ does with
	// rejected messages, and returns the bodies left in the DLQ, oldest first.
	deadLetter := func(t *testing.T, client *Client, queueName string, n int) []string {
		t.Helper()
		ch, err := client.GetChannel()
		require.NoError(t, err)

		dlqCfg := client.config.DLQConfig
		for i := 1; i <= n; i++ {
			err := ch.PublishWithContext(context.Background(), dlqCfg.ExchangeName,
				dlqCfg.GetDLXRoutingKey(queueName), false, false,
				amqp.Publishing{Body: []byte(fmt.Sprint(i))})
			require.NoError(t, err)
		}

		dlqName := dlqCfg.GetDLQName(queueName)
		var bodies []string
		require.Eventually(t, func() bool {
			q, err := ch.QueueDeclarePassive(dlqName, true, false, false, false, nil)
			return err == nil && q.Messages == 2
		}, 5*time.Second, 50*time.Millisecond)
		for {
			msg, ok, err := ch.Get(dlqName, true)
			require.NoError(t, err)
			if !ok {
				return bodies
			}
			bodies = append(bodies, string(msg.Body))
		}
	}

	t.Run("drop-head by default keeps the newest messages", func(t *testing.T) {
		client := newCappedClient(t, "capped.drophead.queue", "")
		assert.Equal(t, []string{"2", "3"}, deadLetter(t, client, "capped.drophead.queue", 3))
	})

	t.Run("reject-publish keeps the oldest messages", func(t *testing.T) {
		client := newCappedClient(t, "capped.reject.queue", config.DLQOverflowRejectPublish)
		assert.Equal(t, []string{"1", "2"}, deadLetter(t, client, "capped.reject.queue", 3))
	})

	t.Run("capping an existing uncapped DLQ is refused", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		cfg.DLQEnabled = true
		cfg.Queues = []config.QueueConfig{{Name: "uncapped.queue", Durable: true}}

		client, err := New(cfg)
		require.NoError(t, err)
		require.NoError(t, client.Close())

		cfg.DLQConfig.MaxLength = 2
		_, err = New(cfg)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "dlq.uncapped.queue")
	})
}

func TestClient_ConnectionBlockedCallbacks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Run("callbacks registered do not break connection", func(t *testing.T) {
		blockedCalled := make(chan string, 1)
		unblockedCalled := make(chan struct{}, 1)

		cfg := config.DefaultConfig()
		cfg.URI = sharedContainer.URI
		cfg.Logger = logger.New()
		config.WithConnectionBlockedCallback(
			func(reason string) { blockedCalled <- reason },
			func() { unblockedCalled <- struct{}{} },
		)(&cfg)

		require.NotNil(t, cfg.OnConnectionBlocked)
		require.NotNil(t, cfg.OnConnectionUnblocked)

		client, err := New(cfg)
		require.NoError(t, err)
		defer func() { _ = client.Close() }()

		assert.True(t, client.IsConnected())
	})
}

func TestClient_Errors(t *testing.T) {
	t.Run("New with invalid URI returns error", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = "invalid://uri"
		cfg.Logger = logger.New()

		client, err := New(cfg)
		assert.Error(t, err)
		assert.Nil(t, client)
	})

	t.Run("New with unreachable host returns error", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.URI = "amqp://guest:guest@localhost:9999/"
		cfg.Logger = logger.New()

		client, err := New(cfg)
		assert.Error(t, err)
		assert.Nil(t, client)
	})
}
