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

	sub, err := patterns.NewFanoutSubscriber(mqCfg, "fanout.subscriber1.queue")
	if err != nil {
		log.Fatalf("Failed to create subscriber: %v", err)
	}
	defer sub.Close()

	sub.SetHandler(func(body []byte) error {
		log.Printf("[Subscriber-1] Handler received: %s", string(body))
		return nil
	})

	if err := sub.Start(false); err != nil {
		log.Fatalf("Failed to start subscriber: %v", err)
	}

	log.Println("Fanout Subscriber-1 is running, press Ctrl+C to exit")
	select {}
}
