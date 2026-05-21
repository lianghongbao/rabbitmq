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

	sub, err := patterns.NewTopicSubscriber(mqCfg, mqCfg.Topic.Queue)
	if err != nil {
		log.Fatalf("Failed to create subscriber: %v", err)
	}
	defer sub.Close()

	sub.SetHandler(func(body []byte) error {
		log.Printf("[Topic Subscriber] Received: %s", string(body))
		return nil
	})

	if err := sub.Start(false); err != nil {
		log.Fatalf("Failed to start subscriber: %v", err)
	}

	log.Println("Topic Subscriber is running, press Ctrl+C to exit")
	select {}
}
