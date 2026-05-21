package patterns

import (
	"context"
	"fmt"
	"log"

	"rabbitmq-demo/config"
	"rabbitmq-demo/rmq"
)

// TopicPublisher Topic模式生产者
// 交换机类型: topic - 主题路由
// 使用场景: 根据路由键模式匹配，发送消息
type TopicPublisher struct {
	conn     *rmq.Connection
	exchange string
}

func NewTopicPublisher(cfg *config.RabbitMQConfig) (*TopicPublisher, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:      cfg.URL,
		Exchange: cfg.Topic.Exchange,
	})
	if err != nil {
		return nil, err
	}

	// 声明 topic 类型交换机
	if err := conn.DeclareTopicExchange(cfg.Topic.Exchange); err != nil {
		return nil, fmt.Errorf("failed to declare topic exchange: %w", err)
	}

	// 声明队列，确保消息有去处
	if err := conn.DeclareQueue(cfg.Topic.Queue, nil); err != nil {
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	// 绑定队列到 topic 交换机
	if err := conn.BindQueue(cfg.Topic.Queue, cfg.Topic.RoutingKey); err != nil {
		return nil, fmt.Errorf("failed to bind queue: %w", err)
	}

	return &TopicPublisher{
		conn:     conn,
		exchange: cfg.Topic.Exchange,
	}, nil
}

func (p *TopicPublisher) Publish(ctx context.Context, routingKey string, body []byte) error {
	return p.conn.PublishToTopic(ctx, p.exchange, routingKey, body)
}

func (p *TopicPublisher) PublishString(ctx context.Context, routingKey string, content string) error {
	return p.Publish(ctx, routingKey, []byte(content))
}

func (p *TopicPublisher) Close() error {
	return p.conn.Close()
}

// Topic模式消费者
type TopicSubscriber struct {
	conn    *rmq.Connection
	queue   string
	handler func([]byte) error
}

func NewTopicSubscriber(cfg *config.RabbitMQConfig, queueName string) (*TopicSubscriber, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:      cfg.URL,
		Exchange: cfg.Topic.Exchange,
	})
	if err != nil {
		return nil, err
	}

	// 声明 topic 类型交换机
	if err := conn.DeclareTopicExchange(cfg.Topic.Exchange); err != nil {
		return nil, fmt.Errorf("failed to declare topic exchange: %w", err)
	}

	// 声明队列
	args := make(map[string]interface{})
	if err := conn.DeclareQueue(queueName, args); err != nil {
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	// 绑定队列到 topic 交换机
	if err := conn.BindQueue(queueName, cfg.Topic.RoutingKey); err != nil {
		return nil, fmt.Errorf("failed to bind queue: %w", err)
	}

	return &TopicSubscriber{
		conn:    conn,
		queue:   queueName,
		handler: DefaultHandler,
	}, nil
}

func (s *TopicSubscriber) SetHandler(handler func([]byte) error) {
	s.handler = handler
}

func (s *TopicSubscriber) Start(autoAck bool) error {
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

	log.Printf("Topic subscriber started on queue: %s", s.queue)
	return nil
}

func (s *TopicSubscriber) Close() error {
	return s.conn.Close()
}
