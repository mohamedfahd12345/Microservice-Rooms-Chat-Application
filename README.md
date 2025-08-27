# 🏠 Microservice Rooms Chat Application

## 📌 Overview
This is a scalable, real-time chat application built using a **microservices architecture**.  
The system consists of two main services:  

- **BFF (Backend for Frontend)**: Handles WebSocket connections with clients.  
- **Chat Service**: Manages the core chat functionality and data persistence.  

---

## 🏗 System Architecture

The application follows a microservices architecture pattern with the following components:

1. **BFF Service** – Handles client connections via WebSockets and acts as an API gateway  
2. **Chat Service** – Core service that manages chat messages, rooms, and user presence  
3. **PostgreSQL** – Database for persistent storage of chat messages  
4. **Redis** – Used for pub/sub messaging between services and caching  

### 📸 System Architecture Diagram
![System Architecture Diagram](https://github.com/mohamedfahd12345/Microservice-Rooms-Chat-Application/blob/main/system%20architecture%20diagram.png)

---

## ⚙️ Technologies Used

### 🔹 Backend
- **Go** (v1.23.0+): Main programming language  
- **gRPC**: Inter-service communication  
- **Protocol Buffers**: Service definitions and data serialization  
- **WebSockets**: Real-time client-server communication  
- **GORM**: ORM library for database operations  
- **PostgreSQL**: Persistent data storage  
- **Redis**: Pub/Sub messaging and caching  
- **Docker**: Containerization  

### 🔹 Frontend
- **HTML/CSS/JavaScript**: Simple web client included in the BFF service  

---

## ✨ Features
- Real-time messaging  
- Multiple chat rooms  
- User presence (join/leave notifications)  
- Message history  
- Scalable microservices architecture  

---

## 🚀 Installation and Setup

### ✅ Prerequisites
- Go **1.23.0** or higher  
- Docker 
- PostgreSQL  
- Redis  

---

### 🛠 Local Development Setup

1. **Clone the repository**
```bash
git clone https://github.com/mohamedfahd12345/Microservice-Rooms-Chat-Application.git
cd Microservice-Chat
````

2. **Set up PostgreSQL**

```bash
# Create a database named 'chatdb'
createdb chatdb
```

3. **Set up Redis**

```bash
# Ensure Redis is running on localhost:6379
redis-server
```

4. **Configure environment variables**

📂 `chat-service/.env`

```
REDIS_URL=localhost:6379
GRPC_PORT=50051
HEALTH_PORT=8081
DB_HOST=localhost
DB_USER=postgres
DB_PASSWORD=your_password
DB_NAME=chatdb
DB_PORT=5432
DB_SSLMODE=disable
```

📂 `bff-service/.env`

```
CHAT_SERVICE_GRPC_URL=localhost:50051
REDIS_URL=localhost:6379
PORT=8080
```

5. **Start the Chat Service**

```bash
cd chat-service
go run main.go
```

6. **Start the BFF Service**

```bash
cd bff-service
go run main.go
```

7. **Access the application**

```
http://localhost:8080
```

### 📸 Application Running

![Application Screenshot](https://github.com/mohamedfahd12345/Microservice-Rooms-Chat-Application/blob/main/page1.png)
![Application Screenshot](https://github.com/mohamedfahd12345/Microservice-Rooms-Chat-Application/blob/main/page2.png)

---

## 📡 API Endpoints

### 🔹 BFF Service (HTTP/WebSocket)

* `GET /` → Serves the web client
* `GET /ws` → WebSocket endpoint for real-time communication
* `GET /api/chat/history` → Get chat history for a room

### 🔹 Chat Service (gRPC)

* `SendMessage` → Send a new message to a room
* `GetChatHistory` → Get message history for a room
* `JoinRoom` → Join a chat room
* `LeaveRoom` → Leave a chat room

