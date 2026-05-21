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
	Message  string `json:"message"`
	DelayMs  int    `json:"delayMs"`
}

func main() {
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	mqCfg := &cfg.RabbitMQ

	pub, err := patterns.NewDelayPublisher(mqCfg)
	if err != nil {
		log.Fatalf("Failed to create publisher: %v", err)
	}
	defer pub.Close()

	log.Printf("Delay Publisher started on :%d", cfg.RabbitMQ.Port)
	log.Printf("DelayExchange: %s", mqCfg.Delay.Exchange)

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
		if req.DelayMs <= 0 {
			req.DelayMs = 1000
		}
		if err := pub.PublishWithDelay(context.Background(), []byte(req.Message), req.DelayMs); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"status": "published"})
	})

	addr := cfg.RabbitMQ.GetAddr()
	log.Fatal(http.ListenAndServe(addr, nil))
}
