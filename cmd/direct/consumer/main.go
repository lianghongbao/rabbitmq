package main

import (
	"log"

	"rabbitmq-demo/config"
	"rabbitmq-demo/patterns"
)

func main() {
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	mqCfg := &cfg.RabbitMQ

	// 创建 Direct 模式消费者
	consumer, err := patterns.NewDirectConsumer(mqCfg, mqCfg.Direct.Queue)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	consumer.SetHandler(func(body []byte) error {
		log.Printf("[Direct Consumer] Received: %s", string(body))
		return nil
	})

	if err := consumer.Start(false); err != nil {
		log.Fatalf("Failed to start consumer: %v", err)
	}

	log.Println("Direct Consumer is running, press Ctrl+C to exit")
	select {}
}
