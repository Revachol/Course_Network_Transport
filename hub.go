package main

import (
	"encoding/json"
	"log"
	"sync"

	"github.com/gorilla/websocket"
)

// Client — одно WebSocket-соединение.
type Client struct {
	ListenerName string
	Conn         *websocket.Conn
	mu           sync.Mutex
}

func (c *Client) Send(v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("marshal error: %v", err)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Conn.WriteMessage(websocket.TextMessage, data); err != nil {
		log.Printf("ws write error for %s: %v", c.ListenerName, err)
	}
}

// Hub управляет всеми подключёнными клиентами.
type Hub struct {
	mu      sync.RWMutex
	clients map[string]*Client // listenerName → Client
}

func NewHub() *Hub {
	return &Hub{clients: make(map[string]*Client)}
}

func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c.ListenerName] = c
	log.Printf("connected: %s (total: %d)", c.ListenerName, len(h.clients))
}

func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, c.ListenerName)
	log.Printf("disconnected: %s (total: %d)", c.ListenerName, len(h.clients))
}

// Broadcast отправляет сообщение всем клиентам, кроме exceptListener.
func (h *Hub) Broadcast(msg any, exceptListener string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for name, c := range h.clients {
		if name == exceptListener {
			continue
		}
		c.Send(msg)
	}
}

// SendTo отправляет сообщение конкретному клиенту.
func (h *Hub) SendTo(listenerName string, msg any) {
	h.mu.RLock()
	c, ok := h.clients[listenerName]
	h.mu.RUnlock()
	if ok {
		c.Send(msg)
	}
}
