package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"chat-service/models"
	"chat-service/pb"

	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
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

type ChatServer struct {
	pb.UnimplementedChatServiceServer
	db    *gorm.DB
	redis *redis.Client
	// Map of roomID -> set of userIDs (using map[string]bool as a set)
	roomUsers      map[string]map[string]bool
	roomUsersMutex sync.RWMutex
}

func (s *ChatServer) publishToRedis(message Message) {
	ctx := context.Background()
	data, err := json.Marshal(message)
	if err != nil {
		log.Printf("Error marshaling message: %v", err)
		return
	}

	err = s.redis.Publish(ctx, fmt.Sprintf("chat:%s", message.RoomID), data).Err()
	if err != nil {
		log.Printf("Error publishing to Redis: %v", err)
	}
}

// gRPC Server Methods
func (s *ChatServer) SendMessage(ctx context.Context, req *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	// Check if user is in the room
	s.roomUsersMutex.RLock()
	if !s.roomUsers[req.RoomId][req.UserId] {
		s.roomUsersMutex.RUnlock()
		return &pb.SendMessageResponse{
			Success: false,
			Message: "User is not in the room",
		}, fmt.Errorf("user is not in the room")
	}
	s.roomUsersMutex.RUnlock()

	msgID := uuid.New().String()
	timestamp := time.Now()

	// Create message model for database
	dbMessage := &models.ChatMessage{
		ID:        msgID,
		UserID:    req.UserId,
		Username:  req.Username,
		Content:   req.Content,
		RoomID:    req.RoomId,
		Type:      req.Type,
		Timestamp: timestamp,
	}

	// Save to database
	if err := s.db.Create(dbMessage).Error; err != nil {
		log.Printf("Error saving message to database: %v", err)
		return &pb.SendMessageResponse{
			Success: false,
			Message: "Failed to save message",
		}, err
	}

	// Create message for broadcasting
	message := Message{
		ID:        msgID,
		UserID:    req.UserId,
		Username:  req.Username,
		Content:   req.Content,
		RoomID:    req.RoomId,
		Type:      req.Type,
		Timestamp: timestamp,
	}

	// Broadcast message via Redis
	s.publishToRedis(message)

	return &pb.SendMessageResponse{
		Success: true,
		Message: "Message sent successfully",
		SentMessage: &pb.Message{
			Id:        msgID,
			UserId:    req.UserId,
			Username:  req.Username,
			Content:   req.Content,
			RoomId:    req.RoomId,
			Type:      req.Type,
			Timestamp: timestamppb.New(timestamp),
		},
	}, nil
}

func (s *ChatServer) GetChatHistory(ctx context.Context, req *pb.GetChatHistoryRequest) (*pb.GetChatHistoryResponse, error) {
	var messages []models.ChatMessage
	var totalCount int64

	// Get total count
	s.db.Model(&models.ChatMessage{}).Where("room_id = ?", req.RoomId).Count(&totalCount)

	// Get messages with pagination
	limit := req.Limit
	if limit <= 0 {
		limit = 50
	}

	offset := req.Offset
	if offset < 0 {
		offset = 0
	}

	err := s.db.Where("room_id = ?", req.RoomId).
		Order("timestamp DESC").
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&messages).Error

	if err != nil {
		log.Printf("Error fetching chat history: %v", err)
		return nil, err
	}

	// Convert to protobuf messages
	pbMessages := make([]*pb.Message, len(messages))
	for i, msg := range messages {
		pbMessages[i] = &pb.Message{
			Id:        msg.ID,
			UserId:    msg.UserID,
			Username:  msg.Username,
			Content:   msg.Content,
			RoomId:    msg.RoomID,
			Type:      msg.Type,
			Timestamp: timestamppb.New(msg.Timestamp),
		}
	}

	return &pb.GetChatHistoryResponse{
		Messages:   pbMessages,
		TotalCount: int32(totalCount),
	}, nil
}

func (s *ChatServer) JoinRoom(ctx context.Context, req *pb.JoinRoomRequest) (*pb.JoinRoomResponse, error) {
	s.roomUsersMutex.Lock()
	defer s.roomUsersMutex.Unlock()

	// Initialize room if it doesn't exist
	if s.roomUsers[req.RoomId] == nil {
		s.roomUsers[req.RoomId] = make(map[string]bool)
	}

	// Check if user is already in the room
	if s.roomUsers[req.RoomId][req.UserId] {
		log.Printf("User %s is already in room %s", req.UserId, req.RoomId)
		return &pb.JoinRoomResponse{
			Success: false,
			Message: "User is already in the room",
		}, nil
	}

	// Add user to room
	s.roomUsers[req.RoomId][req.UserId] = true

	// Create join message
	msgID := uuid.New().String()
	timestamp := time.Now()

	joinMessage := Message{
		ID:        msgID,
		UserID:    req.UserId,
		Username:  req.Username,
		Content:   fmt.Sprintf("User %s joined the room", req.Username),
		RoomID:    req.RoomId,
		Type:      "join",
		Timestamp: timestamp,
	}

	// Save to database
	dbMessage := &models.ChatMessage{
		ID:        joinMessage.ID,
		UserID:    joinMessage.UserID,
		Username:  joinMessage.Username,
		Content:   joinMessage.Content,
		RoomID:    joinMessage.RoomID,
		Type:      joinMessage.Type,
		Timestamp: joinMessage.Timestamp,
	}

	if err := s.db.Create(dbMessage).Error; err != nil {
		log.Printf("Error saving join message: %v", err)
	}

	// Broadcast join message via Redis
	s.publishToRedis(joinMessage)

	return &pb.JoinRoomResponse{
		Success: true,
		Message: "Successfully joined room",
	}, nil
}

func (s *ChatServer) LeaveRoom(ctx context.Context, req *pb.LeaveRoomRequest) (*pb.LeaveRoomResponse, error) {
	s.roomUsersMutex.Lock()
	defer s.roomUsersMutex.Unlock()

	// Check if room exists
	if s.roomUsers[req.RoomId] == nil {
		return &pb.LeaveRoomResponse{
			Success: false,
			Message: "Room does not exist",
		}, nil
	}

	// Check if user is in the room
	if !s.roomUsers[req.RoomId][req.UserId] {
		return &pb.LeaveRoomResponse{
			Success: false,
			Message: "User is not in the room",
		}, nil
	}

	// Remove user from room
	delete(s.roomUsers[req.RoomId], req.UserId)

	// If room is empty, remove it
	if len(s.roomUsers[req.RoomId]) == 0 {
		delete(s.roomUsers, req.RoomId)
	}

	// Create leave message
	msgID := uuid.New().String()
	timestamp := time.Now()

	leaveMessage := Message{
		ID:        msgID,
		UserID:    req.UserId,
		Content:   fmt.Sprintf("User %s left the room", req.UserId),
		RoomID:    req.RoomId,
		Type:      "leave",
		Timestamp: timestamp,
	}

	// Save to database
	dbMessage := &models.ChatMessage{
		ID:        leaveMessage.ID,
		UserID:    leaveMessage.UserID,
		Username:  "", // Username might not be available on leave
		Content:   leaveMessage.Content,
		RoomID:    leaveMessage.RoomID,
		Type:      leaveMessage.Type,
		Timestamp: leaveMessage.Timestamp,
	}

	if err := s.db.Create(dbMessage).Error; err != nil {
		log.Printf("Error saving leave message: %v", err)
	}

	// Broadcast leave message via Redis
	s.publishToRedis(leaveMessage)

	return &pb.LeaveRoomResponse{
		Success: true,
		Message: "Successfully left room",
	}, nil
}

func main() {
	// Load environment variables
	err := godotenv.Load()
	if err != nil {
		log.Printf("Warning: .env file not found")
	}

	// Database configuration
	dbHost := os.Getenv("DB_HOST")
	if dbHost == "" {
		dbHost = "localhost"
	}
	dbUser := os.Getenv("DB_USER")
	if dbUser == "" {
		dbUser = "postgres"
	}
	dbPassword := os.Getenv("DB_PASSWORD")
	if dbPassword == "" {
		dbPassword = "fahd"
	}
	dbName := os.Getenv("DB_NAME")
	if dbName == "" {
		dbName = "walletdb"
	}
	dbPort := os.Getenv("DB_PORT")
	if dbPort == "" {
		dbPort = "5432"
	}
	dbSSLMode := os.Getenv("DB_SSLMODE")
	if dbSSLMode == "" {
		dbSSLMode = "disable"
	}

	// Redis configuration
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "localhost:6379"
	}

	// Server ports
	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		grpcPort = "50051"
	}

	healthPort := os.Getenv("HEALTH_PORT")
	if healthPort == "" {
		healthPort = "8081"
	}

	// Initialize database
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%s sslmode=%s",
		dbHost, dbUser, dbPassword, dbName, dbPort, dbSSLMode)

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}

	// Auto migrate
	err = db.AutoMigrate(&models.ChatMessage{})
	if err != nil {
		log.Fatalf("Failed to migrate database: %v", err)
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

	// Initialize gRPC server
	chatServer := &ChatServer{
		db:        db,
		redis:     rdb,
		roomUsers: make(map[string]map[string]bool),
	}

	// Start health check HTTP server
	go func() {
		http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			// Check database connection
			sqlDB, err := db.DB()
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte("Database connection error"))
				return
			}

			if err := sqlDB.Ping(); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte("Database ping failed"))
				return
			}

			// Check Redis connection
			_, err = rdb.Ping(context.Background()).Result()
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte("Redis connection error"))
				return
			}

			w.WriteHeader(http.StatusOK)
			w.Write([]byte("OK"))
		})

		log.Printf("Health check server starting on port %s", healthPort)
		if err := http.ListenAndServe(":"+healthPort, nil); err != nil {
			log.Printf("Health check server error: %v", err)
		}
	}()

	// Start gRPC server
	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("Failed to listen on gRPC port: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterChatServiceServer(grpcServer, chatServer)

	log.Printf("Chat service (gRPC only) starting on port %s", grpcPort)
	log.Printf("Health check available on port %s", healthPort)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve gRPC: %v", err)
	}
}
