package models

import (
	"time"
	"gorm.io/gorm"
)

type ChatMessage struct {
	ID        string    `gorm:"primaryKey;type:varchar(255)" json:"id"`
	UserID    string    `gorm:"type:varchar(255);not null;index" json:"user_id"`
	Username  string    `gorm:"type:varchar(255);not null" json:"username"`
	Content   string    `gorm:"type:text;not null" json:"content"`
	RoomID    string    `gorm:"type:varchar(255);not null;index" json:"room_id"`
	Type      string    `gorm:"type:varchar(50);not null;default:'message'" json:"type"`
	Timestamp time.Time `gorm:"not null;index" json:"timestamp"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (ChatMessage) TableName() string {
	return "chat_messages"
}

// BeforeCreate hook
func (cm *ChatMessage) BeforeCreate(tx *gorm.DB) error {
	if cm.Timestamp.IsZero() {
		cm.Timestamp = time.Now()
	}
	return nil
}