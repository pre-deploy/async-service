package natstransport

import (
	"context"

	"github.com/pre-deploy/async-service/internal/domain"
)

type Publisher struct {
	ctrl *AppController // Сгенерированный контроллер из asyncapi.gen.go
}

func NewPublisher(ctrl *AppController) *Publisher {
	return &Publisher{ctrl: ctrl}
}

func (p *Publisher) PublishUserCreated(ctx context.Context, event domain.UserCreatedEvent) error {
	msg := UserCreatedMessage{
		Payload: UserCreatedPayloadSchema{
			UserID:    event.UserID,
			Email:     event.Email,
			FullName:  event.FullName,
			CreatedAt: event.CreatedAt,
		},
	}
	return p.ctrl.PublishUserCreated(ctx, msg)
}

func (p *Publisher) PublishUserUpdated(ctx context.Context, event domain.UserUpdatedEvent) error {
	msg := UserUpdatedMessage{
		Payload: UserUpdatedPayloadSchema{
			UserID:    event.UserID,
			Email:     event.Email,
			FullName:  event.FullName,
			IsActive:  event.IsActive,
			UpdatedAt: event.UpdatedAt,
		},
	}
	return p.ctrl.PublishUserUpdated(ctx, msg)
}
