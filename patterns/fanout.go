package patterns

import (
	"context"
	"fmt"
	"log"

	"rabbitmq-demo/config"
	"rabbitmq-demo/rmq"
)

// FanoutPublisher Fanout模式生产者
// 交换机类型: fanout - 广播模式
// 使用场景: 发布订阅，一个消息发送给所有绑定的队列
type FanoutPublisher struct {
	conn     *rmq.Connection
	exchange string
}

func NewFanoutPublisher(cfg *config.RabbitMQConfig) (*FanoutPublisher, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:      cfg.URL,
		Exchange: cfg.Fanout.Exchange,
	})
	if err != nil {
		return nil, err
	}

	// 声明 fanout 类型交换机
	if err := conn.DeclareFanoutExchange(cfg.Fanout.Exchange); err != nil {
		return nil, fmt.Errorf("failed to declare fanout exchange: %w", err)
	}

	return &FanoutPublisher{
		conn:     conn,
		exchange: cfg.Fanout.Exchange,
	}, nil
}

func (p *FanoutPublisher) Publish(ctx context.Context, body []byte) error {
	return p.conn.PublishToFanout(ctx, p.exchange, body)
}

func (p *FanoutPublisher) PublishString(ctx context.Context, content string) error {
	return p.Publish(ctx, []byte(content))
}

func (p *FanoutPublisher) Close() error {
	return p.conn.Close()
}

// FanoutSubscriber Fanout模式消费者
type FanoutSubscriber struct {
	conn    *rmq.Connection
	queue   string
	handler func([]byte) error
}

func NewFanoutSubscriber(cfg *config.RabbitMQConfig, queueName string) (*FanoutSubscriber, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:      cfg.URL,
		Exchange: cfg.Fanout.Exchange,
	})
	if err != nil {
		return nil, err
	}

	// 声明 fanout 类型交换机
	if err := conn.DeclareFanoutExchange(cfg.Fanout.Exchange); err != nil {
		return nil, fmt.Errorf("failed to declare exchange: %w", err)
	}

	// 声明队列（每个订阅者独立队列）
	args := make(map[string]interface{})
	if err := conn.DeclareQueue(queueName, args); err != nil {
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	// 绑定队列到 fanout 交换机（fanout 交换机忽略 routing key）
	if err := conn.BindQueue(queueName, ""); err != nil {
		return nil, fmt.Errorf("failed to bind queue: %w", err)
	}

	return &FanoutSubscriber{
		conn:    conn,
		queue:   queueName,
		handler: DefaultHandler,
	}, nil
}

func (s *FanoutSubscriber) SetHandler(handler func([]byte) error) {
	s.handler = handler
}

func (s *FanoutSubscriber) Start(autoAck bool) error {
	msgs, err := s.conn.Consume(s.queue, autoAck)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	go func() {
		for msg := range msgs {
			log.Printf("[%s] Received: %s", s.queue, string(msg.Body))
			if err := s.handler(msg.Body); err != nil {
				log.Printf("Handler error: %v", err)
				msg.Nack(false, false)
				continue
			}
			if !autoAck {
				msg.Ack(false)
			}
		}
	}()

	log.Printf("Fanout subscriber started on queue: %s", s.queue)
	return nil
}

func (s *FanoutSubscriber) Close() error {
	return s.conn.Close()
}
