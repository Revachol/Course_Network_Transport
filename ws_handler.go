package main

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true }, // разрешаем все origins для учебного проекта
}

// WSHandler обрабатывает WebSocket-соединения на /ws/audiobook-stream.
func WSHandler(hub *Hub, assembler *Assembler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		listenerName := r.URL.Query().Get("listenerName")
		if listenerName == "" {
			http.Error(w, "listenerName is required", http.StatusBadRequest)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("ws upgrade error: %v", err)
			return
		}

		client := &Client{ListenerName: listenerName, Conn: conn}
		hub.Register(client)
		defer func() {
			hub.Unregister(client)
			conn.Close()
		}()

		// Читаем сообщения от клиента
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err,
					websocket.CloseGoingAway, websocket.CloseNormalClosure) {
					log.Printf("ws read error for %s: %v", listenerName, err)
				}
				break
			}

			var msg AudiobookChatSendMessage
			if err := json.Unmarshal(data, &msg); err != nil {
				log.Printf("unmarshal error: %v", err)
				continue
			}

			log.Printf("request from %s: book=%q mode=%s",
				msg.AudiobookListenerName, msg.AudiobookTitle, msg.AudiobookRequestMode)

			// Регистрируем ожидаемую сборку
			assembler.Expect(msg)

			// Отправляем задачу агенту
			task := AudiobookStreamTask{
				AudiobookTitle:            msg.AudiobookTitle,
				AudiobookRequestTimestamp: msg.AudiobookRequestTimestamp,
				AudiobookRequestMode:      msg.AudiobookRequestMode,
				AudiobookChapterNumber:    msg.AudiobookChapterNumber,
				AudiobookStartTimestamp:   msg.AudiobookStartTimestamp,
				AudiobookListenerName:     msg.AudiobookListenerName,
			}

			if err := InitiateSegmentation(task); err != nil {
				log.Printf("agent error: %v", err)
				// Сообщаем клиенту об ошибке немедленно
				client.Send(AudiobookDeliveryMessage{
					AudiobookListenerName:        msg.AudiobookListenerName,
					AudiobookRequestTimestamp:    msg.AudiobookRequestTimestamp,
					AudiobookDeliveryStatusError: true,
					AudiobookTitle:               msg.AudiobookTitle,
				})
			}
		}
	}
}
