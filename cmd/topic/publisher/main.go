package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"

	"rabbitmq-demo/config"
	"rabbitmq-demo/patterns"
)

type PublishRequest struct {
	RoutingKey string `json:"routingKey"`
	Message    string `json:"message"`
}

func main() {
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	mqCfg := &cfg.RabbitMQ

	pub, err := patterns.NewTopicPublisher(mqCfg)
	if err != nil {
		log.Fatalf("Failed to create publisher: %v", err)
	}
	defer pub.Close()

	log.Printf("Topic Publisher started on :%d", cfg.RabbitMQ.Port)
	log.Printf("Exchange: %s", mqCfg.Topic.Exchange)

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	http.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req PublishRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}
		if err := pub.PublishString(context.Background(), req.RoutingKey, req.Message); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"status": "published"})
	})

	addr := cfg.RabbitMQ.GetAddr()
	log.Fatal(http.ListenAndServe(addr, nil))
}
