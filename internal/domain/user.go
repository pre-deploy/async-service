package domain

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// События домена
type UserCreatedEvent struct {
	UserID    uuid.UUID
	Email     string
	FullName  *string
	CreatedAt time.Time
}

type UserUpdatedEvent struct {
	UserID    uuid.UUID
	Email     *string
	FullName  *string
	IsActive  *bool
	UpdatedAt time.Time
}

// EventPublisher — исходящий порт (реализуется в transport/nats)
type EventPublisher interface {
	PublishUserCreated(ctx context.Context, event UserCreatedEvent) error
	PublishUserUpdated(ctx context.Context, event UserUpdatedEvent) error
}

// UserService — контракт доменной службы
type UserService interface {
	// Входящие обработчики событий
	HandleUserCreated(ctx context.Context, event UserCreatedEvent) error
	HandleUserUpdated(ctx context.Context, event UserUpdatedEvent) error

	// Бизнес-методы, инициирующие события
	RegisterUser(ctx context.Context, email string, fullName *string) error
	UpdateUserProperties(ctx context.Context, id uuid.UUID, email, fullName *string, isActive *bool) error
}

type userService struct {
	publisher EventPublisher
}

func NewUserService(pub EventPublisher) UserService {
	return &userService{publisher: pub}
}

func (s *userService) HandleUserCreated(ctx context.Context, event UserCreatedEvent) error {
	// Бизнес-логика реакции на создание пользователя (например, сохранение проекции в БД)
	fmt.Printf("[DOMAIN] Пользователь создан: %s (%s)\n", event.UserID, event.Email)
	return nil
}

func (s *userService) HandleUserUpdated(ctx context.Context, event UserUpdatedEvent) error {
	// Бизнес-логика реакции на изменение свойств
	fmt.Printf("[DOMAIN] Пользователь обновлен: %s\n", event.UserID)
	return nil
}

func (s *userService) RegisterUser(ctx context.Context, email string, fullName *string) error {
	event := UserCreatedEvent{
		UserID:    uuid.New(),
		Email:     email,
		FullName:  fullName,
		CreatedAt: time.Now().UTC(),
	}
	return s.publisher.PublishUserCreated(ctx, event)
}

func (s *userService) UpdateUserProperties(ctx context.Context, id uuid.UUID, email, fullName *string, isActive *bool) error {
	event := UserUpdatedEvent{
		UserID:    id,
		Email:     email,
		FullName:  fullName,
		IsActive:  isActive,
		UpdatedAt: time.Now().UTC(),
	}
	return s.publisher.PublishUserUpdated(ctx, event)
}
