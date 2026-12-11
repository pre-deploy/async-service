package domain

import "context"

// EventPublisher — исходящий порт (реализуется в transport/nats)
type EventPublisher interface {
	PublishUserCreated(ctx context.Context, event UserCreatedEvent) error
	PublishUserUpdated(ctx context.Context, event UserUpdatedEvent) error
}
