package ws

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/gorilla/websocket"

	"transport/internal/agent"
	"transport/internal/assembler"
	"transport/internal/hub"
	"transport/internal/models"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// NewHandler возвращает http.HandlerFunc для /ws/audiobook-stream.
func NewHandler(h *hub.Hub, a *assembler.Assembler, ac *agent.Client) http.HandlerFunc {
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

		client := &hub.Client{ListenerName: listenerName, Conn: conn}
		h.Register(client)
		defer func() {
			h.Unregister(client)
			conn.Close()
		}()

		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err,
					websocket.CloseGoingAway, websocket.CloseNormalClosure) {
					log.Printf("ws read error for %s: %v", listenerName, err)
				}
				break
			}

			var msg models.AudiobookChatSendMessage
			if err := json.Unmarshal(data, &msg); err != nil {
				log.Printf("unmarshal error: %v", err)
				continue
			}

			log.Printf("request from %s: book=%q mode=%s",
				msg.AudiobookListenerName, msg.AudiobookTitle, msg.AudiobookRequestMode)

			a.Expect(msg)

			task := models.AudiobookStreamTask{
				AudiobookTitle:            msg.AudiobookTitle,
				AudiobookRequestTimestamp: msg.AudiobookRequestTimestamp,
				AudiobookRequestMode:      msg.AudiobookRequestMode,
				AudiobookChapterNumber:    msg.AudiobookChapterNumber,
				AudiobookStartTimestamp:   msg.AudiobookStartTimestamp,
				AudiobookListenerName:     msg.AudiobookListenerName,
			}

			if err := ac.InitiateSegmentation(task); err != nil {
				log.Printf("agent error: %v", err)
				client.Send(models.AudiobookDeliveryMessage{
					AudiobookListenerName:        msg.AudiobookListenerName,
					AudiobookRequestTimestamp:    msg.AudiobookRequestTimestamp,
					AudiobookDeliveryStatusError: true,
					AudiobookTitle:               msg.AudiobookTitle,
				})
			}
		}
	}
}
