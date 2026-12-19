package rabbit_mq

import (
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Config is shared by publishers and consumers. Each publisher and consumer
// opens its own connection: RabbitMQ throttles publishing connections under
// memory pressure, and a consumer sharing that connection would stall too.
type Config struct {
	// amqp://user:pass@host:5672/vhost. Contains a password: never log it.
	URL string
	// Identifies the client: the connection name in the management UI and the
	// AppId of published messages, e.g. "chain-service".
	Name string
	// Declared on every (re)connect, so a broker that lost its state is
	// repaired automatically. nil = declare nothing.
	Topology *Topology
}

func (c Config) validate() error {
	if c.URL == "" {
		return errors.New("rabbitmq: empty URL")
	}
	if c.Name == "" {
		return errors.New("rabbitmq: empty Name")
	}
	return nil
}

// dial connects and declares the topology on a short-lived channel
// (a failed declaration closes the channel it was sent on).
func dial(c Config) (*amqp.Connection, error) {
	props := amqp.NewConnectionProperties()
	props.SetClientConnectionName(c.Name)
	conn, err := amqp.DialConfig(c.URL, amqp.Config{
		Properties: props,
		Heartbeat:  10 * time.Second,
		Dial:       amqp.DefaultDial(10 * time.Second),
	})
	if err != nil {
		return nil, fmt.Errorf("rabbitmq: dial: %w", err)
	}
	if c.Topology != nil {
		ch, err := conn.Channel()
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("rabbitmq: open setup channel: %w", err)
		}
		err = c.Topology.Declare(ch)
		ch.Close()
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("rabbitmq: %w", err)
		}
	}
	return conn, nil
}
