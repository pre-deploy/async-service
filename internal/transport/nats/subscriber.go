package natstransport

import (
	"context"
	"fmt"

	asyncapi "github.com/pre-deploy/async-service/internal/api/async"
	"github.com/pre-deploy/async-service/internal/domain"
)

type Subscriber struct {
	ctrl    *asyncapi.AppController
	service domain.UserService
}

func NewSubscriber(ctrl *asyncapi.AppController, service domain.UserService) *Subscriber {
	return &Subscriber{
		ctrl:    ctrl,
		service: service,
	}
}

// Start регистрирует обработчики на все топики
func (s *Subscriber) Start(ctx context.Context) error {
	err := s.ctrl.SubscribeUserCreated(ctx, func(ctx context.Context, msg asyncapi.UserCreatedMessage) error {
		event := domain.UserCreatedEvent{
			UserID:    msg.Payload.UserID,
			Email:     msg.Payload.Email,
			FullName:  msg.Payload.FullName,
			CreatedAt: msg.Payload.CreatedAt,
		}
		return s.service.HandleUserCreated(ctx, event)
	})
	if err != nil {
		return fmt.Errorf("subscribe user created: %w", err)
	}

	err = s.ctrl.SubscribeUserUpdated(ctx, func(ctx context.Context, msg asyncapi.UserUpdatedMessage) error {
		event := domain.UserUpdatedEvent{
			UserID:    msg.Payload.UserID,
			Email:     msg.Payload.Email,
			FullName:  msg.Payload.FullName,
			IsActive:  msg.Payload.IsActive,
			UpdatedAt: msg.Payload.UpdatedAt,
		}
		return s.service.HandleUserUpdated(ctx, event)
	})
	if err != nil {
		return fmt.Errorf("subscribe user updated: %w", err)
	}

	return nil
}
