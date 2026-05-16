package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// RunKafkaConsumer читает сегменты из Kafka и передаёт в assembler.
// Запускается как горутина.
func RunKafkaConsumer(a *Assembler) {
	broker := getEnv("KAFKA_BROKER", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "audiobook-segments")

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{broker},
		Topic:          topic,
		GroupID:        "transport-consumer",
		MinBytes:       1,
		MaxBytes:       10 << 20, // 10 МБ
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})
	defer r.Close()

	log.Printf("Kafka consumer started: broker=%s topic=%s", broker, topic)

	for {
		msg, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Printf("kafka read error: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		var seg AudiobookSegment
		if err := json.Unmarshal(msg.Value, &seg); err != nil {
			log.Printf("kafka unmarshal error: %v", err)
			continue
		}

		a.AddSegment(seg)
	}
}
