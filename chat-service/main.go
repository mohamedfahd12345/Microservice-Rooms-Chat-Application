package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
)

type Message struct {
	ID        string    `json:"id"`
	UserID    string    `json:"user_id"`
	Username  string    `json:"username"`
	Content   string    `json:"content"`
	RoomID    string    `json:"room_id"`
	Timestamp time.Time `json:"timestamp"`
	Type      string    `json:"type"` // "message", "join", "leave"
}

type Client struct {
	conn   *websocket.Conn
	send   chan Message
	userID string
	roomID string
	hub    *Hub
}

type Hub struct {
	clients    map[*Client]bool
	broadcast  chan Message
	register   chan *Client
	unregister chan *Client
	rooms      map[string]map[*Client]bool
	mu         sync.RWMutex
	redis      *redis.Client
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func newHub(redisClient *redis.Client) *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan Message),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		rooms:      make(map[string]map[*Client]bool),
		redis:      redisClient,
	}
}

func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client] = true
			if h.rooms[client.roomID] == nil {
				h.rooms[client.roomID] = make(map[*Client]bool)
			}
			h.rooms[client.roomID][client] = true
			h.mu.Unlock()

			// Send join notification
			joinMsg := Message{
				ID:        fmt.Sprintf("%d", time.Now().UnixNano()),
				UserID:    client.userID,
				Content:   fmt.Sprintf("User %s joined the room", client.userID),
				RoomID:    client.roomID,
				Timestamp: time.Now(),
				Type:      "join",
			}
			h.publishToRedis(joinMsg)

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				delete(h.rooms[client.roomID], client)
				if len(h.rooms[client.roomID]) == 0 {
					delete(h.rooms, client.roomID)
				}
				close(client.send)
			}
			h.mu.Unlock()

			// Send leave notification
			leaveMsg := Message{
				ID:        fmt.Sprintf("%d", time.Now().UnixNano()),
				UserID:    client.userID,
				Content:   fmt.Sprintf("User %s left the room", client.userID),
				RoomID:    client.roomID,
				Timestamp: time.Now(),
				Type:      "leave",
			}
			h.publishToRedis(leaveMsg)

		case message := <-h.broadcast:
			h.publishToRedis(message)
		}
	}
}

func (h *Hub) publishToRedis(message Message) {
	ctx := context.Background()
	data, err := json.Marshal(message)
	if err != nil {
		log.Printf("Error marshaling message: %v", err)
		return
	}

	err = h.redis.Publish(ctx, fmt.Sprintf("chat:%s", message.RoomID), data).Err()
	if err != nil {
		log.Printf("Error publishing to Redis: %v", err)
	}
}

func (h *Hub) subscribeToRedis() {
	ctx := context.Background()
	pubsub := h.redis.PSubscribe(ctx, "chat:*")

	for {
		msg, err := pubsub.ReceiveMessage(ctx)
		if err != nil {
			log.Printf("Error receiving message from Redis: %v", err)
			continue
		}

		var chatMsg Message
		err = json.Unmarshal([]byte(msg.Payload), &chatMsg)
		if err != nil {
			log.Printf("Error unmarshaling message: %v", err)
			continue
		}

		h.broadcastToRoom(chatMsg)
	}
}

func (h *Hub) broadcastToRoom(message Message) {
	h.mu.RLock()
	clients := h.rooms[message.RoomID]
	h.mu.RUnlock()

	for client := range clients {
		select {
		case client.send <- message:
		default:
			h.mu.Lock()
			delete(h.clients, client)
			delete(h.rooms[message.RoomID], client)
			if len(h.rooms[message.RoomID]) == 0 {
				delete(h.rooms, message.RoomID)
			}
			close(client.send)
			h.mu.Unlock()
		}
	}
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(512)
	c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		var msg Message
		err := c.conn.ReadJSON(&msg)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("error: %v", err)
			}
			break
		}

		msg.ID = fmt.Sprintf("%d", time.Now().UnixNano())
		msg.UserID = c.userID
		msg.RoomID = c.roomID
		msg.Timestamp = time.Now()
		msg.Type = "message"

		c.hub.broadcast <- msg
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(54 * time.Second)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			if err := c.conn.WriteJSON(message); err != nil {
				log.Println(err)
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func serveWS(hub *Hub, w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Query().Get("user_id")
	roomID := r.URL.Query().Get("room_id")

	if userID == "" || roomID == "" {
		http.Error(w, "user_id and room_id are required", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println(err)
		return
	}

	client := &Client{
		conn:   conn,
		send:   make(chan Message, 256),
		userID: userID,
		roomID: roomID,
		hub:    hub,
	}

	client.hub.register <- client

	go client.writePump()
	go client.readPump()
}

func main() {
	// Load environment variables
	err := godotenv.Load()
	if err != nil {
		log.Printf("Warning: .env file not found")
	}

	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "localhost:6379"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}

	// Initialize Redis client
	rdb := redis.NewClient(&redis.Options{
		Addr: redisURL,
	})

	// Test Redis connection
	ctx := context.Background()
	_, err = rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}

	hub := newHub(rdb)
	go hub.run()
	go hub.subscribeToRedis()

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWS(hub, w, r)
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	log.Printf("Chat service starting on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}