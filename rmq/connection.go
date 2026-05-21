package rmq

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Connection RabbitMQ 连接管理
type Connection struct {
	conn        *amqp.Connection
	channel     *amqp.Channel
	mu          sync.RWMutex
	config      *Config
	confirmChan chan amqp.Confirmation // 发布确认通道
	confirmMode bool // 是否启用发布确认模式
}

// Config RabbitMQ 配置结构体
type Config struct {
	URL           string
	Exchange      string
	DelayExchange string
	DlxExchange   string
	Queue         string
	DelayQueue    string
	DelayDoQueue  string
	RoutingKey    string
	DelayToWaitRk string
	DelayRk       string
}

// NewConnection 创建新的 RabbitMQ 连接
var (
	defaultConnection *Connection
)

// NewConnection 创建新的 RabbitMQ 连接
func NewConnection(cfg *Config) (*Connection, error) {
	conn := &Connection{config: cfg}
	if err := conn.connect(); err != nil {
		return nil, err
	}
	return conn, nil
}

// connect 建立连接和频道，并设置发布确认模式
func (c *Connection) connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var err error
	c.conn, err = amqp.Dial(c.config.URL) // 连接到 RabbitMQ 服务器
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	c.channel, err = c.conn.Channel() // 打开一个新的频道
	if err != nil {
		c.conn.Close()
		return fmt.Errorf("failed to open channel: %w", err)
	}

	if err := c.channel.Confirm(false); err != nil { // 启用发布确认模式
		return fmt.Errorf("failed to enable publisher confirms: %w", err)
	}
	c.confirmChan = c.channel.NotifyPublish(make(chan amqp.Confirmation, 1))// 创建一个缓冲区为1的确认通道
	c.confirmMode = true // 启用发布确认模式

	return nil
}

// DeclareExchange 声明交换机
func (c *Connection) DeclareExchange(exchangeType string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// 参数解析：
	// exchange: 交换机名称，来自配置
	// type: 交换机类型，参数传入
	// durable: true表示交换机持久化，服务器重启后仍然存在
	// autoDelete: false表示交换机不会自动删除，即使没有绑定的队列
	// internal: false表示交换机可以被客户端直接发布消息
	// noWait: false表示等待服务器确认交换机声明成功
	// args: nil表示没有额外参数
	return c.channel.ExchangeDeclare(
		c.config.Exchange,
		exchangeType,
		true,
		false,
		false,
		false,
		nil,
	)
}

// DeclareDLXExchange 声明死信交换机
func (c *Connection) DeclareDLXExchange() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.ExchangeDeclare(
		c.config.DlxExchange,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	)
}

// DeclareDelayExchange 声明延迟交换机
func (c *Connection) DeclareDelayExchange() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.ExchangeDeclare(
		c.config.DelayExchange,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	)
}

// DeclareDelayQueue 声明延迟队列，设置死信交换机和路由键
func (c *Connection) DeclareDelayQueue() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	args := amqp.Table{
		"x-dead-letter-exchange":    c.config.DlxExchange,
		"x-dead-letter-routing-key": c.config.DelayRk,
	}

	_, err := c.channel.QueueDeclare(
		c.config.DelayQueue,
		true,
		false,
		false,
		false,
		args,
	)
	return err
}

// BindDelayQueue 绑定延迟队列到延迟交换机
func (c *Connection) BindDelayQueue() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.QueueBind(
		c.config.DelayQueue,
		c.config.DelayToWaitRk,
		c.config.DelayExchange,
		false,
		nil,
	)
}

// DeclareDelayDoQueue 声明处理延迟消息的队列
func (c *Connection) DeclareDelayDoQueue() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// delay.do.queue 是终点队列，不设置死信交换机
	_, err := c.channel.QueueDeclare(
		c.config.DelayDoQueue,
		true,
		false,
		false,
		false,
		nil,
	)
	return err
}

// BindDelayDoQueue 绑定处理延迟消息的队列到死信交换机
func (c *Connection) BindDelayDoQueue() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.QueueBind(
		c.config.DelayDoQueue,
		c.config.DelayRk,
		c.config.DlxExchange,
		false,
		nil,
	)
}

// DeclareQueue 声明队列
func (c *Connection) DeclareQueue(queueName string, args amqp.Table) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	_, err := c.channel.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		args,
	)
	return err
}

// BindQueue 绑定队列到交换机
func (c *Connection) BindQueue(queueName, routingKey string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.QueueBind(
		queueName,
		routingKey,
		c.config.Exchange,
		false,
		nil,
	)
}

// Publish 发布消息
func (c *Connection) Publish(ctx context.Context, routingKey string, body []byte) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	err := c.channel.PublishWithContext(
		ctx,
		c.config.Exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         body,
			Timestamp:    time.Now(),
		},
	)
	if err != nil {
		return err
	}

	if c.confirmMode {
		select {
		case confirm := <-c.confirmChan:
			if !confirm.Ack {
				return fmt.Errorf("message not acknowledged by broker")
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("timeout waiting for publish confirmation")
		}
	}

	return nil
}

// PublishWithDelay 发布延迟消息
func (c *Connection) PublishWithDelay(ctx context.Context, routingKey string, body []byte, delayMs int) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	headers := amqp.Table{
		"x-delay": int32(delayMs),
	}

	err := c.channel.PublishWithContext(
		ctx,
		c.config.Exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         body,
			Headers:      headers,
			Timestamp:    time.Now(),
		},
	)
	if err != nil {
		return err
	}

	if c.confirmMode {
		select {
		case confirm := <-c.confirmChan:
			if !confirm.Ack {
				return fmt.Errorf("message not acknowledged by broker")
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("timeout waiting for publish confirmation")
		}
	}

	return nil
}

// PublishWithDelayToQueue 发布延迟消息到指定队列（使用过期时间实现）
func (c *Connection) PublishWithDelayToQueue(ctx context.Context, routingKey string, body []byte, delayMs int) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	err := c.channel.PublishWithContext(
		ctx,
		c.config.DelayExchange,
		c.config.DelayToWaitRk,
		true, // mandatory=true，消息不可路由时返回确认
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         body,
			Expiration:   strconv.Itoa(delayMs), // per-message TTL，替代 x-delay
			Timestamp:    time.Now(),
		},
	)
	if err != nil {
		return err
	}

	if c.confirmMode {
		select {
		case confirm := <-c.confirmChan:
			if !confirm.Ack {
				return fmt.Errorf("message not acknowledged by broker")
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("timeout waiting for publish confirmation")
		}
	}

	return nil
}

// DeclareFanoutExchange 声明 Fanout 交换机
func (c *Connection) DeclareFanoutExchange(name string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.ExchangeDeclare(
		name,
		"fanout",
		true,
		false,
		false,
		false,
		nil,
	)
}

// DeclareTopicExchange 声明 Topic 交换机
func (c *Connection) DeclareTopicExchange(name string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.ExchangeDeclare(
		name,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	)
}

// PublishToFanout 发布消息到 Fanout 交换机
func (c *Connection) PublishToFanout(ctx context.Context, exchange string, body []byte) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.PublishWithContext(
		ctx,
		exchange,
		"",
		false,
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         body,
			Timestamp:    time.Now(),
		},
	)
}

// PublishToTopic 发布消息到 Topic 交换机
func (c *Connection) PublishToTopic(ctx context.Context, exchange, routingKey string, body []byte) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.PublishWithContext(
		ctx,
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         body,
			Timestamp:    time.Now(),
		},
	)
}

// Consume 从指定队列消费消息
func (c *Connection) Consume(queueName string, autoAck bool) (<-chan amqp.Delivery, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.channel.Consume(
		queueName,
		"",
		autoAck,
		false,
		false,
		false,
		nil,
	)
}

// Close 关闭连接和频道
func (c *Connection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.channel != nil {
		c.channel.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// IsClosed 检查连接是否已关闭
func (c *Connection) IsClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.conn == nil {
		return true
	}
	return c.conn.IsClosed()
}

// GetDefaultConnection 获取默认连接
func GetDefaultConnection() *Connection {
	return defaultConnection
}

// SetDefaultConnection 设置默认连接
func SetDefaultConnection(conn *Connection) {
	defaultConnection = conn
}

// Reconnect 尝试重新连接 RabbitMQ
func Reconnect() error {
	if defaultConnection == nil {
		return fmt.Errorf("default connection not initialized")
	}

	log.Println("Attempting to reconnect to RabbitMQ...")
	if err := defaultConnection.connect(); err != nil {
		return err
	}
	log.Println("Successfully reconnected to RabbitMQ")
	return nil
}