package natstransport

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	asyncapi "github.com/pre-deploy/async-service/internal/api/async"
	"github.com/pre-deploy/async-service/internal/domain"
)

const shutdownTimeout = 10 * time.Second

type Subscriber struct {
	ctrl    *asyncapi.AppController
	service domain.UserService
	logger  *slog.Logger
}

func NewSubscriber(ctrl *asyncapi.AppController, service domain.UserService, logger *slog.Logger) *Subscriber {
	if logger == nil {
		logger = slog.Default()
	}
	return &Subscriber{
		ctrl:    ctrl,
		service: service,
		logger:  logger,
	}
}

// Run регистрирует обработчики на все топики и блокируется до отмены контекста.
func (s *Subscriber) Run(ctx context.Context) error {
	if err := s.subscribe(ctx); err != nil {
		return err
	}

	s.logger.Info("nats subscriber started")

	<-ctx.Done()

	s.logger.Info("shutting down nats subscriber")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	s.ctrl.Close(shutdownCtx)

	s.logger.Info("nats subscriber stopped")
	return nil
}

func (s *Subscriber) subscribe(ctx context.Context) error {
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
