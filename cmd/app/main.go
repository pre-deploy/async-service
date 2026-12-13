package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	asyncapi "github.com/pre-deploy/async-service/internal/api/async"
	"github.com/pre-deploy/async-service/internal/config"
	"github.com/pre-deploy/async-service/internal/domain"
	"github.com/pre-deploy/async-service/internal/transport"
	natstransport "github.com/pre-deploy/async-service/internal/transport/nats"

	"golang.org/x/sync/errgroup"

	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions/brokers/natsjetstream"
	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	exitCode := 0
	defer func() {
		if exitCode != 0 {
			os.Exit(exitCode)
		}
	}()

	logopts := &slog.HandlerOptions{
		Level:     slog.LevelWarn,
		AddSource: false,
	}
	handler := slog.NewJSONHandler(os.Stdout, logopts)
	logger := slog.New(handler)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to parse config", "err", err)
		exitCode = 1
		return
	}

	// 1. Инициализируем брокер NATS JetStream со стримом на все события пользователей
	broker, err := natsjetstream.NewController(
		cfg.NATS.URL,
		natsjetstream.WithConnectionOpts(
			natsio.UserInfo(cfg.NATS.UserName, cfg.NATS.Password),
		),
		natsjetstream.WithStreamConfig(jetstream.StreamConfig{
			Name:     cfg.NATS.JSStreamName,
			Subjects: cfg.NATS.JSStreamSubj,
		}),
		natsjetstream.WithConsumerConfig(jetstream.ConsumerConfig{
			Name:      cfg.NATS.JSConsumerName,
			Durable:   cfg.NATS.JSConsumerDurable,
			AckPolicy: jetstream.AckExplicitPolicy,
		}),
	)
	if err != nil {
		logger.Error("failed to connect to nats", "err", err)
		exitCode = 1
		return
	}
	defer broker.Close()

	// 2. Создаем сгенерированный контроллер с обработчиком ошибок (Nak при сбое)
	ctrl, err := asyncapi.NewAppController(
		broker,
		asyncapi.WithErrorHandler(func(ctx context.Context, topic string, msg *extensions.AcknowledgeableBrokerMessage, err error) {
			logger.Error("error processing message", "topic", topic, "error", err)
			msg.Nak()
		}),
	)
	if err != nil {
		logger.Error("failed to create app controller", "err", err)
		exitCode = 1
		return
	}

	// 3. Собираем слои (Publisher -> Domain Service -> Subscriber)
	publisher := natstransport.NewPublisher(ctrl)
	userService := domain.NewUserService(publisher)
	subscriber := natstransport.NewSubscriber(ctrl, userService, logger)

	// 4. Запускаем все Runner-компоненты через errgroup
	g, gCtx := errgroup.WithContext(ctx)
	runners := []transport.Runner{
		subscriber,
	}

	for _, r := range runners {
		g.Go(func() error {
			return r.Run(gCtx)
		})
	}

	if err := g.Wait(); err != nil {
		logger.Error("service terminated with error", "err", err)
		exitCode = 1
		return
	}

	logger.Info("service stopped gracefully")
}
