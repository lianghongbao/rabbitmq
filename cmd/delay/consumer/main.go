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

	consumer, err := patterns.NewDelayConsumer(mqCfg)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	consumer.SetHandler(func(body []byte) error {
		log.Printf("[Delay Consumer] Received delayed message: %s", string(body))
		return nil
	})

	if err := consumer.Start(false); err != nil {
		log.Fatalf("Failed to start consumer: %v", err)
	}

	log.Println("Delay Consumer is running, press Ctrl+C to exit")
	select {}
}
