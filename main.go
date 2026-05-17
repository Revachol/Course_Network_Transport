package main

import (
	"log"
	"net/http"
)

func main() {
	port := getEnv("PORT", "8081")

	hub := NewHub()
	assembler := NewAssembler(hub)

	// Запускаем таймер сборки сегментов
	go assembler.StartTimer()

	// Запускаем Kafka consumer
	go RunKafkaConsumer(assembler)

	// WebSocket endpoint для браузера
	http.HandleFunc("/ws/audiobook-stream", WSHandler(hub, assembler))

	// Простой health-check
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	log.Printf("Transport service starting on :%s", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		log.Fatal(err)
	}
}
