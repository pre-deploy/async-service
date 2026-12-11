package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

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
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Config from environment
	var cfg, err = config.MustLoad()
	if err != nil {
		log.Fatalf("failed to parse config: %v", err)
		os.Exit(1)
	}

	// 1. Инициализируем брокер NATS JetStream со стримом на все события пользователей
	broker, err := natsjetstream.NewController(
		cfg.NATS.URL,
		natsjetstream.WithConnectionOpts(
			natsio.UserInfo(cfg.NATS.UserName, cfg.NATS.Password),
		),
		natsjetstream.WithStreamConfig(jetstream.StreamConfig{
			Name:     cfg.NATS.JSStreamName,
			Subjects: cfg.NATS.JSSstreamSubj, // <домен>.<сущность>.<событие>.<регион/версия>
		}),
		natsjetstream.WithConsumerConfig(jetstream.ConsumerConfig{
			Name:      cfg.NATS.JSConsumerName, // Обязательное имя консьюмера - Должно быть уникальным для микросервиса, иначе, будет балансировка
			Durable:   cfg.NATS.JSConsumerDurable,
			AckPolicy: jetstream.AckExplicitPolicy,
		}),
	)
	if err != nil {
		log.Fatalf("failed to connect to nats: %v", err)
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
		log.Fatalf("failed to create app controller: %v", err)
	}
	defer ctrl.Close(ctx)

	// 3. Собираем слои (Publisher -> Domain Service -> Subscriber)
	publisher := natstransport.NewPublisher(ctrl)
	userService := domain.NewUserService(publisher)
	subscriber := natstransport.NewSubscriber(ctrl, userService)

	// Важно: регистрируем подписки до запуска обработки
	if err := subscriber.Start(ctx); err != nil {
		log.Fatalf("failed to start subscriber: %v", err)
	}

	// Тестовая публикация: 100 сообщений, 1 раз в секунду
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for i := 1; i <= 5; i++ {
			select {
			case <-ctx.Done():
				log.Println("публикация прервана по сигналу остановки")
				return
			case <-ticker.C:
				name := fmt.Sprintf("Иван Иванов #%d", i)
				email := fmt.Sprintf("ivan%d@example.com", i)

				if err := userService.RegisterUser(ctx, email, &name); err != nil {
					log.Printf("[%d] ошибка регистрации: %v", i, err)
				} else {
					log.Printf("[%d] отправлено событие для %s", i, email)
				}
			}
		}
		log.Println("все тестовые сообщений успешно отправлены")
	}()

	<-ctx.Done()
	log.Println("shutting down gracefully...")
}
