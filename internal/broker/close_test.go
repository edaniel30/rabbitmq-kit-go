package broker

import (
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
)

func TestCloseError(t *testing.T) {
	channelErr := errors.New("channel close failed")
	connErr := errors.New("connection close failed")

	tests := []struct {
		name string
		errs []error
		want []error
	}{
		{name: "no errors", errs: []error{nil, nil}},
		{name: "already closed is not an error", errs: []error{amqp.ErrClosed, amqp.ErrClosed}},
		{name: "channel error", errs: []error{channelErr, nil}, want: []error{channelErr}},
		{name: "connection error", errs: []error{amqp.ErrClosed, connErr}, want: []error{connErr}},
		{name: "both errors", errs: []error{channelErr, connErr}, want: []error{channelErr, connErr}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := closeError(tt.errs...)

			if len(tt.want) == 0 {
				assert.NoError(t, err)
				return
			}
			for _, want := range tt.want {
				assert.ErrorIs(t, err, want)
			}
			assert.NotErrorIs(t, err, amqp.ErrClosed)
		})
	}
}
