package domain

import (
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
