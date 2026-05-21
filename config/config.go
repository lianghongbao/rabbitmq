package config

import (
	"fmt"

	"github.com/spf13/viper"
)

type Config struct {
	RabbitMQ RabbitMQConfig
}

type RabbitMQConfig struct {
	URL    string
	Host   string
	Port   int
	Direct DirectConfig
	Fanout FanoutConfig
	Topic  TopicConfig
	Delay  DelayConfig
}

// Direct 模式配置
type DirectConfig struct {
	Exchange   string
	Queue      string
	RoutingKey string
}

// Fanout 模式配置
type FanoutConfig struct {
	Exchange string
}

// Topic 模式配置
type TopicConfig struct {
	Exchange    string
	RoutingKey  string
	Queue string
}

// Delay 模式配置
type DelayConfig struct {
	Exchange      string
	Queue        string
	RoutingKey   string
	DlxExchange  string
	DlxQueue     string
	DlxRoutingKey string
}

var GlobalConfig *Config

func LoadConfig(configPath string) (*Config, error) {
	viper.SetConfigFile(configPath)
	viper.SetConfigType("yaml")

	if err := viper.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read config: %w", err)
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	GlobalConfig = &cfg
	return &cfg, nil
}

func (c *RabbitMQConfig) GetURL() string {
	return c.URL
}

func (c *RabbitMQConfig) GetAddr() string {
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

func DefaultConfig() *RabbitMQConfig {
	return &RabbitMQConfig{
		URL: "amqp://guest:guest@localhost:5672/",
		Direct: DirectConfig{
			Exchange:   "direct.demo.exchange",
			Queue:      "direct.demo.queue",
			RoutingKey: "direct.routing.key",
		},
		Fanout: FanoutConfig{
			Exchange: "fanout.demo.exchange",
		},
		Topic: TopicConfig{
			Exchange:   "topic.demo.exchange",
			RoutingKey: "user.*",
			Queue:      "topic.demo.queue",
		},
		Delay: DelayConfig{
			Exchange:      "delay.entry.exchange",
			Queue:        "delay.wait.queue",
			RoutingKey:   "delay.entry.routing",
			DlxExchange:  "delay.dlx.exchange",
			DlxQueue:     "delay.process.queue",
			DlxRoutingKey: "delay.dlx.routing",
		},
	}
}
