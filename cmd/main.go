package main

import (
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	asyncapi "github.com/pre-deploy/async-service/internal/api/async"
	"github.com/pre-deploy/async-service/internal/config"
	"github.com/pre-deploy/async-service/internal/domain"
	natstransport "github.com/pre-deploy/async-service/internal/transport/nats"

	"github.com/lerenn/asyncapi-codegen/pkg/extensions"
	"github.com/lerenn/asyncapi-codegen/pkg/extensions/brokers/natsjetstream"
	natsio "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	exitCode := 0
	defer func() {
		// Выполнится в самом конце, после всех остальных defer!
		if exitCode != 0 {
			os.Exit(exitCode)
		}
	}()

	// Настраиваем опции: включаем уровень Debug и вывод файла/строки вызова
	logopts := &slog.HandlerOptions{
		Level:     slog.LevelWarn,
		AddSource: false,
	}
	// Создаем JSON-логгер, пишущий в stdout
	handler := slog.NewJSONHandler(os.Stdout, logopts)
	logger := slog.New(handler)
	// Делаем этот логгер глобальным для всего приложения (опционально)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Config from environment
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to parse config", "err", err)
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
			Subjects: cfg.NATS.JSStreamSubj, // <домен>.<сущность>.<событие>.<регион/версия>
		}),
		natsjetstream.WithConsumerConfig(jetstream.ConsumerConfig{
			Name:      cfg.NATS.JSConsumerName, // Обязательное имя консьюмера - Должно быть уникальным для микросервиса, иначе, будет балансировка
			Durable:   cfg.NATS.JSConsumerDurable,
			AckPolicy: jetstream.AckExplicitPolicy,
		}),
	)
	if err != nil {
		slog.Error("failed to connect to nats", "err", err)
		exitCode = 1
		return
	}
	defer broker.Close()

	// 2. Создаем сгенерированный контроллер с обработчиком ошибок (Nak при сбое)
	ctrl, err := asyncapi.NewAppController(
		broker,
		asyncapi.WithErrorHandler(func(ctx context.Context, topic string, msg *extensions.AcknowledgeableBrokerMessage, err error) {
			log.Printf("error processing message on %s: %v", topic, err)
			msg.Nak()
		}),
	)
	if err != nil {
		slog.Error("failed to create app controller", "err", err)
		exitCode = 1
		return
	}
	defer ctrl.Close(ctx)

	// 3. Собираем слои (Publisher -> Domain Service -> Subscriber)
	publisher := natstransport.NewPublisher(ctrl)
	userService := domain.NewUserService(publisher)
	subscriber := natstransport.NewSubscriber(ctrl, userService)

	// Важно: регистрируем подписки до запуска обработки
	if err := subscriber.Start(ctx); err != nil {
		slog.Error("failed to start subscriber", "err", err)
	}
	userService.RegisterUser(ctx, "123", new("Hello"))
	<-ctx.Done()
	log.Println("shutting down gracefully...")
}
