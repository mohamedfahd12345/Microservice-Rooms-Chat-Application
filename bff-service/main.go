package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"bff-service/pb"

	"github.com/go-redis/redis/v8"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

type BFFService struct {
	clients           map[*ClientConnection]bool
	register          chan *ClientConnection
	unregister        chan *ClientConnection
	broadcast         chan Message
	chatServiceClient pb.ChatServiceClient
	mu                sync.RWMutex
	redis             *redis.Client
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func newBFFService(chatServiceClient pb.ChatServiceClient, redisClient *redis.Client) *BFFService {
	return &BFFService{
		clients:           make(map[*ClientConnection]bool),
		register:          make(chan *ClientConnection),
		unregister:        make(chan *ClientConnection),
		broadcast:         make(chan Message),
		chatServiceClient: chatServiceClient,
		redis:             redisClient,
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

			// Send join message to chat service via gRPC
			go bff.sendJoinMessage(client.userID, client.username, client.roomID)

		case client := <-bff.unregister:
			bff.mu.Lock()
			if _, ok := bff.clients[client]; ok {
				delete(bff.clients, client)
				close(client.send)
			}
			bff.mu.Unlock()

			// Send leave message to chat service via gRPC
			go bff.sendLeaveMessage(client.userID, client.roomID)

		case message := <-bff.broadcast:
			// Forward message to chat service via gRPC
			go bff.sendMessageToChat(message)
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

func (bff *BFFService) sendJoinMessage(userID, username, roomID string) (bool, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := bff.chatServiceClient.JoinRoom(ctx, &pb.JoinRoomRequest{
		UserId:   userID,
		Username: username,
		RoomId:   roomID,
	})

	if err != nil {
		log.Printf("Error sending join message to chat service: %v", err)
		return false, "Error connecting to chat service"
	}

	return resp.Success, resp.Message
}

func (bff *BFFService) sendLeaveMessage(userID, roomID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := bff.chatServiceClient.LeaveRoom(ctx, &pb.LeaveRoomRequest{
		UserId: userID,
		RoomId: roomID,
	})

	if err != nil {
		log.Printf("Error sending leave message to chat service: %v", err)
	}
}

func (bff *BFFService) sendMessageToChat(message Message) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := bff.chatServiceClient.SendMessage(ctx, &pb.SendMessageRequest{
		UserId:   message.UserID,
		Username: message.Username,
		Content:  message.Content,
		RoomId:   message.RoomID,
		Type:     message.Type,
	})

	if err != nil {
		log.Printf("Error sending message to chat service: %v", err)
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
		if msg.Type == "" {
			msg.Type = "message"
		}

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

	// Check if user can join the room
	success, message := bff.sendJoinMessage(userID, username, roomID)
	if !success {
		// Upgrade connection to WebSocket to send error message
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Println("Upgrade error:", err)
			return
		}
		
		// Send error message and close connection
		errorMsg := Message{
			Content:   message,
			Type:      "error",
			Timestamp: time.Now(),
		}
		
		conn.WriteJSON(errorMsg)
		conn.Close()
		return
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

func serveChatHistory(bff *BFFService, w http.ResponseWriter, r *http.Request) {
	roomID := r.URL.Query().Get("room_id")
	if roomID == "" {
		http.Error(w, "room_id is required", http.StatusBadRequest)
		return
	}

	limitStr := r.URL.Query().Get("limit")
	offsetStr := r.URL.Query().Get("offset")

	limit := int32(50) // default
	offset := int32(0) // default

	if limitStr != "" {
		if l, err := strconv.ParseInt(limitStr, 10, 32); err == nil {
			limit = int32(l)
		}
	}

	if offsetStr != "" {
		if o, err := strconv.ParseInt(offsetStr, 10, 32); err == nil {
			offset = int32(o)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	response, err := bff.chatServiceClient.GetChatHistory(ctx, &pb.GetChatHistoryRequest{
		RoomId: roomID,
		Limit:  limit,
		Offset: offset,
	})

	if err != nil {
		log.Printf("Error getting chat history: %v", err)
		http.Error(w, "Failed to get chat history", http.StatusInternalServerError)
		return
	}

	// Convert protobuf messages to JSON
	messages := make([]Message, len(response.Messages))
	for i, msg := range response.Messages {
		messages[i] = Message{
			ID:        msg.Id,
			UserID:    msg.UserId,
			Username:  msg.Username,
			Content:   msg.Content,
			RoomID:    msg.RoomId,
			Type:      msg.Type,
			Timestamp: msg.Timestamp.AsTime(),
		}
	}

	historyResponse := struct {
		Messages   []Message `json:"messages"`
		TotalCount int32     `json:"total_count"`
	}{
		Messages:   messages,
		TotalCount: response.TotalCount,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(historyResponse)
}

func main() {
	// Load environment variables
	err := godotenv.Load()
	if err != nil {
		log.Printf("Warning: .env file not found")
	}

	chatServiceGRPCURL := os.Getenv("CHAT_SERVICE_GRPC_URL")
	if chatServiceGRPCURL == "" {
		chatServiceGRPCURL = "localhost:50051"
	}

	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "localhost:6379"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	// Connect to chat service via gRPC
	conn, err := grpc.Dial(chatServiceGRPCURL, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to chat service: %v", err)
	}
	defer conn.Close()

	chatServiceClient := pb.NewChatServiceClient(conn)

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

	bff := newBFFService(chatServiceClient, rdb)
	go bff.run()

	// Serve static files
	http.Handle("/", http.FileServer(http.Dir("./static/")))

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWS(bff, w, r)
	})

	http.HandleFunc("/api/chat/history", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		serveChatHistory(bff, w, r)
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	log.Printf("BFF service starting on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}