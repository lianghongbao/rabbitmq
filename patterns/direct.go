package patterns

import (
	"context"
	"fmt"

	"rabbitmq-demo/config"
	"rabbitmq-demo/rmq"
)

// DirectPublisher Direct模式生产者
// 交换机类型: direct - 精确匹配路由键
// 使用场景: 点对点消息通信，一个消息发送给一个队列
type DirectPublisher struct {
	conn       *rmq.Connection
	exchange   string
	routingKey string
}

// NewDirectPublisher 创建 Direct 模式生产者
func NewDirectPublisher(cfg *config.RabbitMQConfig) (*DirectPublisher, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:      cfg.URL,
		Exchange: cfg.Direct.Exchange,
	})
	if err != nil {
		return nil, err
	}

	// Direct模式交换机必须声明为 durable 且 type 为 direct
	if err := conn.DeclareExchange("direct"); err != nil {
		return nil, fmt.Errorf("failed to declare direct exchange: %w", err)
	}

	// 声明队列，确保消息有去处
	if err := conn.DeclareQueue(cfg.Direct.Queue, nil); err != nil {
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	// 绑定队列到交换机
	if err := conn.BindQueue(cfg.Direct.Queue, cfg.Direct.RoutingKey); err != nil {
		return nil, fmt.Errorf("failed to bind queue: %w", err)
	}

	return &DirectPublisher{
		conn:       conn,
		exchange:   cfg.Direct.Exchange,
		routingKey: cfg.Direct.RoutingKey,
	}, nil
}

// Publish 发布消息
func (p *DirectPublisher) Publish(ctx context.Context, body []byte) error {
	return p.conn.Publish(ctx, p.routingKey, body)
}

// PublishString 发布字符串消息
func (p *DirectPublisher) PublishString(ctx context.Context, content string) error {
	return p.Publish(ctx, []byte(content))
}

// Close 关闭连接
func (p *DirectPublisher) Close() error {
	return p.conn.Close()
}

// DirectConsumer Direct模式消费者
type DirectConsumer struct {
	conn    *rmq.Connection
	queue   string
	handler func([]byte) error
}

// NewDirectConsumer 创建 Direct 模式消费者
func NewDirectConsumer(cfg *config.RabbitMQConfig, queueName string) (*DirectConsumer, error) {
	conn, err := rmq.NewConnection(&rmq.Config{
		URL:      cfg.URL,
		Exchange: cfg.Direct.Exchange,
	})
	if err != nil {
		return nil, err
	}

	if err := conn.DeclareExchange("direct"); err != nil {
		return nil, fmt.Errorf("failed to declare exchange: %w", err)
	}

	args := make(map[string]interface{})
	if err := conn.DeclareQueue(queueName, args); err != nil {
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	if err := conn.BindQueue(queueName, cfg.Direct.RoutingKey); err != nil {
		return nil, fmt.Errorf("failed to bind queue: %w", err)
	}

	return &DirectConsumer{
		conn:    conn,
		queue:   queueName,
		handler: DefaultHandler,
	}, nil
}

// SetHandler 设置消息处理函数
func (c *DirectConsumer) SetHandler(handler func([]byte) error) {
	c.handler = handler
}

// Start 启动消费者
func (c *DirectConsumer) Start(autoAck bool) error {
	msgs, err := c.conn.Consume(c.queue, autoAck)
	if err != nil {
		return fmt.Errorf("failed to start consuming: %w", err)
	}

	go func() {
		for msg := range msgs {
			// 调用用户定义的处理函数处理消息
			if err := c.handler(msg.Body); err != nil {
				// msg.Nack(false, true) 表示拒绝消息并重新入队
				// 第一个参数 false 表示不批量拒绝消息，即只拒绝当前消息
				// 第二个参数 true 表示将消息重新入队，允许其他消费者消费
				msg.Nack(false, true)
				continue
			}
			// 如果 autoAck 为 false，手动确认消息
			if !autoAck {
				// Ack(false) 表示确认消息已被成功处理
				// 参数 false 表示不批量确认消息，即只确认当前消息
				msg.Ack(false)
			}
		}
	}()

	return nil
}

// Close 关闭连接
func (c *DirectConsumer) Close() error {
	return c.conn.Close()
}

// DefaultHandler 默认消息处理函数
func DefaultHandler(body []byte) error {
	return nil
}
