package main

import (
	"bufio"
	"log"
	"net/http"
	"os"
	"strings"

	"transport/internal/agent"
	"transport/internal/assembler"
	"transport/internal/hub"
	"transport/internal/kafka"
	"transport/internal/ws"
)

func loadDotEnv() {
	f, err := os.Open(".env")
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		if os.Getenv(key) == "" {
			os.Setenv(key, val)
		}
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	loadDotEnv()

	port := getEnv("PORT", "8080")
	kafkaBroker := getEnv("KAFKA_BROKER", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "audiobook-segments")
	agentURL := getEnv("AGENT_URL", "http://localhost:8082")

	h := hub.NewHub()
	a := assembler.NewAssembler(h)
	ac := agent.NewClient(agentURL)
	kc := kafka.NewConsumer(kafkaBroker, kafkaTopic)

	go a.StartTimer()
	go kc.Run(a)

	http.HandleFunc("/ws/audiobook-stream", ws.NewHandler(h, a, ac))
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	log.Printf("Transport service starting on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
