package patterns

import (
	"context"
	"fmt"
	"log"

	"rabbitmq-demo/config"
	"rabbitmq-demo/rmq"
)

type DelayPublisher struct {
	conn    *rmq.Connection
	exchange string
}

func NewDelayPublisher(cfg *config.RabbitMQConfig) (*DelayPublisher, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:           cfg.URL,
		Exchange:      cfg.Delay.Exchange,
		DelayExchange: cfg.Delay.Exchange,
		DlxExchange:   cfg.Delay.DlxExchange,
		DelayQueue:    cfg.Delay.Queue,
		DelayDoQueue:  cfg.Delay.DlxQueue,
		DelayToWaitRk: cfg.Delay.RoutingKey,
		DelayRk:       cfg.Delay.DlxRoutingKey,
	})
	if err != nil {
		return nil, err
	}

	if err := conn.DeclareDelayExchange(); err != nil {
		return nil, fmt.Errorf("failed to declare delay exchange: %w", err)
	}

	if err := conn.DeclareDLXExchange(); err != nil {
		return nil, fmt.Errorf("failed to declare DLX exchange: %w", err)
	}

	if err := conn.DeclareDelayQueue(); err != nil {
		return nil, fmt.Errorf("failed to declare delay queue: %w", err)
	}

	if err := conn.BindDelayQueue(); err != nil {
		return nil, fmt.Errorf("failed to bind delay queue: %w", err)
	}

	if err := conn.DeclareDelayDoQueue(); err != nil {
		return nil, fmt.Errorf("failed to declare delay do queue: %w", err)
	}

	if err := conn.BindDelayDoQueue(); err != nil {
		return nil, fmt.Errorf("failed to bind delay do queue: %w", err)
	}

	return &DelayPublisher{
		conn:    conn,
		exchange: cfg.Delay.Exchange,
	}, nil
}

func (p *DelayPublisher) PublishWithDelay(ctx context.Context, body []byte, delayMs int) error {
	return p.conn.PublishWithDelayToQueue(ctx, "", body, delayMs)
}

func (p *DelayPublisher) Close() error {
	return p.conn.Close()
}

type DelayConsumer struct {
	conn    *rmq.Connection
	queue   string
	handler func([]byte) error
}

func NewDelayConsumer(cfg *config.RabbitMQConfig) (*DelayConsumer, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:           cfg.URL,
		Exchange:      cfg.Delay.Exchange,
		DelayExchange: cfg.Delay.Exchange,
		DlxExchange:   cfg.Delay.DlxExchange,
		DelayQueue:    cfg.Delay.Queue,
		DelayDoQueue:  cfg.Delay.DlxQueue,
		DelayToWaitRk: cfg.Delay.RoutingKey,
		DelayRk:       cfg.Delay.DlxRoutingKey,
	})
	if err != nil {
		return nil, err
	}

	if err := conn.DeclareDLXExchange(); err != nil {
		return nil, fmt.Errorf("failed to declare DLX exchange: %w", err)
	}

	if err := conn.DeclareDelayDoQueue(); err != nil {
		return nil, fmt.Errorf("failed to declare delay do queue: %w", err)
	}

	if err := conn.BindDelayDoQueue(); err != nil {
		return nil, fmt.Errorf("failed to bind delay do queue: %w", err)
	}

	return &DelayConsumer{
		conn:    conn,
		queue:   cfg.Delay.DlxQueue,
		handler: DefaultHandler,
	}, nil
}

func (c *DelayConsumer) SetHandler(handler func([]byte) error) {
	c.handler = handler
}

func (c *DelayConsumer) Start(autoAck bool) error {
	msgs, err := c.conn.Consume(c.queue, autoAck)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	go func() {
		for msg := range msgs {
			log.Printf("[Delay Consumer] Received: %s", string(msg.Body))
			if err := c.handler(msg.Body); err != nil {
				log.Printf("Handler error: %v", err)
				msg.Nack(false, false)
				continue
			}
			if !autoAck {
				msg.Ack(false)
			}
		}
	}()

	log.Printf("Delay consumer started on queue: %s", c.queue)
	return nil
}

func (c *DelayConsumer) Close() error {
	return c.conn.Close()
}
