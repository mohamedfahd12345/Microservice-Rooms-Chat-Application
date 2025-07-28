package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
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
	Type      string    `json:"type"`
}

type ClientConnection struct {
	conn     *websocket.Conn
	send     chan Message
	userID   string
	roomID   string
	username string
	bff      *BFFService
}

type ChatServiceConnection struct {
	conn   *websocket.Conn
	roomID string
	bff    *BFFService
}

type BFFService struct {
	clients           map[*ClientConnection]bool
	register          chan *ClientConnection
	unregister        chan *ClientConnection
	broadcast         chan Message
	chatServiceURL    string
	chatConnections   map[string]*ChatServiceConnection
	mu                sync.RWMutex
	redis             *redis.Client
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func newBFFService(chatServiceURL string, redisClient *redis.Client) *BFFService {
	return &BFFService{
		clients:         make(map[*ClientConnection]bool),
		register:        make(chan *ClientConnection),
		unregister:      make(chan *ClientConnection),
		broadcast:       make(chan Message),
		chatServiceURL:  chatServiceURL,
		chatConnections: make(map[string]*ChatServiceConnection),
		redis:           redisClient,
	}
}

func (bff *BFFService) run() {
	// Subscribe to Redis for messages from chat service
	go bff.subscribeToRedis()

	for {
		select {
		case client := <-bff.register:
			bff.mu.Lock()
			bff.clients[client] = true
			bff.mu.Unlock()

			// Ensure connection to chat service for this room
			go bff.ensureChatServiceConnection(client.roomID, client.userID)

		case client := <-bff.unregister:
			bff.mu.Lock()
			if _, ok := bff.clients[client]; ok {
				delete(bff.clients, client)
				close(client.send)
			}
			bff.mu.Unlock()

		case message := <-bff.broadcast:
			// Forward message to appropriate chat service
			bff.forwardToChatService(message)
		}
	}
}

func (bff *BFFService) subscribeToRedis() {
	ctx := context.Background()
	pubsub := bff.redis.PSubscribe(ctx, "chat:*")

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

		// Broadcast to clients in the same room
		bff.broadcastToClients(chatMsg)
	}
}

func (bff *BFFService) broadcastToClients(message Message) {
	bff.mu.RLock()
	defer bff.mu.RUnlock()

	for client := range bff.clients {
		if client.roomID == message.RoomID {
			select {
			case client.send <- message:
			default:
				delete(bff.clients, client)
				close(client.send)
			}
		}
	}
}

func (bff *BFFService) ensureChatServiceConnection(roomID, userID string) {
	bff.mu.Lock()
	defer bff.mu.Unlock()

	if _, exists := bff.chatConnections[roomID]; exists {
		return
	}

	// Create WebSocket URL for chat service
	u, err := url.Parse(bff.chatServiceURL)
	if err != nil {
		log.Printf("Error parsing chat service URL: %v", err)
		return
	}

	u.Scheme = "ws"
	u.Path = "/ws"
	q := u.Query()
	q.Set("user_id", userID)
	q.Set("room_id", roomID)
	u.RawQuery = q.Encode()

	// Connect to chat service
	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		log.Printf("Error connecting to chat service: %v", err)
		return
	}

	chatConn := &ChatServiceConnection{
		conn:   conn,
		roomID: roomID,
		bff:    bff,
	}

	bff.chatConnections[roomID] = chatConn

	// Start reading from chat service
	go chatConn.readPump()
}

func (bff *BFFService) forwardToChatService(message Message) {
	bff.mu.RLock()
	chatConn, exists := bff.chatConnections[message.RoomID]
	bff.mu.RUnlock()

	if !exists {
		log.Printf("No chat service connection for room: %s", message.RoomID)
		return
	}

	err := chatConn.conn.WriteJSON(message)
	if err != nil {
		log.Printf("Error forwarding message to chat service: %v", err)
		// Remove failed connection
		bff.mu.Lock()
		delete(bff.chatConnections, message.RoomID)
		bff.mu.Unlock()
		chatConn.conn.Close()
	}
}

func (c *ChatServiceConnection) readPump() {
	defer func() {
		c.bff.mu.Lock()
		delete(c.bff.chatConnections, c.roomID)
		c.bff.mu.Unlock()
		c.conn.Close()
	}()

	for {
		var message Message
		err := c.conn.ReadJSON(&message)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("Chat service connection error: %v", err)
			}
			break
		}

		// Message will be received via Redis subscription
		// This is mainly for connection management
	}
}

func (c *ClientConnection) readPump() {
	defer func() {
		c.bff.unregister <- c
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
				log.Printf("Client connection error: %v", err)
			}
			break
		}

		// Set client info
		msg.UserID = c.userID
		msg.Username = c.username
		msg.RoomID = c.roomID
		msg.Timestamp = time.Now()

		c.bff.broadcast <- msg
	}
}

func (c *ClientConnection) writePump() {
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
				log.Println("Write error:", err)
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

func serveWS(bff *BFFService, w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Query().Get("user_id")
	roomID := r.URL.Query().Get("room_id")
	username := r.URL.Query().Get("username")

	if userID == "" || roomID == "" {
		http.Error(w, "user_id and room_id are required", http.StatusBadRequest)
		return
	}

	if username == "" {
		username = userID
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	client := &ClientConnection{
		conn:     conn,
		send:     make(chan Message, 256),
		userID:   userID,
		roomID:   roomID,
		username: username,
		bff:      bff,
	}

	client.bff.register <- client

	go client.writePump()
	go client.readPump()
}

func main() {
	// Load environment variables
	err := godotenv.Load()
	if err != nil {
		log.Printf("Warning: .env file not found")
	}

	chatServiceURL := os.Getenv("CHAT_SERVICE_URL")
	if chatServiceURL == "" {
		chatServiceURL = "ws://localhost:8081"
	}

	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "localhost:6379"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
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

	bff := newBFFService(chatServiceURL, rdb)
	go bff.run()

	// Serve static files
	http.Handle("/", http.FileServer(http.Dir("./static/")))

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWS(bff, w, r)
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	log.Printf("BFF service starting on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}