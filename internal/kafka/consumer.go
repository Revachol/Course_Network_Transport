package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	kgo "github.com/segmentio/kafka-go"

	"transport/internal/assembler"
	"transport/internal/models"
)

// Consumer читает сегменты из Kafka и передаёт в Assembler.
type Consumer struct {
	broker string
	topic  string
}

func NewConsumer(broker, topic string) *Consumer {
	return &Consumer{broker: broker, topic: topic}
}

// Run запускается как горутина и читает сообщения в бесконечном цикле.
func (c *Consumer) Run(a *assembler.Assembler) {
	r := kgo.NewReader(kgo.ReaderConfig{
		Brokers:     []string{c.broker},
		Topic:       c.topic,
		MinBytes:    1,
		MaxBytes:    10 << 20,
		StartOffset: kgo.LastOffset,
	})
	defer r.Close()

	log.Printf("Kafka consumer started: broker=%s topic=%s", c.broker, c.topic)

	for {
		msg, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Printf("kafka read error: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		var seg models.AudiobookSegment
		if err := json.Unmarshal(msg.Value, &seg); err != nil {
			log.Printf("kafka unmarshal error: %v", err)
			continue
		}

		a.AddSegment(seg)
	}
}
