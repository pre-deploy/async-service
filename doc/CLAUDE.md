# async-service — Project Summary for LLM Context

## 1. Overview & Concept
`async-service` (`github.com/pre-deploy/async-service`) is an event-driven Go microservice for publishing and consuming user lifecycle events over **NATS JetStream**. It follows a clean, contract-first, layered architecture (Transport -> Domain) using **AsyncAPI 3.0.0** code generation and **hexagonal/ports-and-adapters** principles.

Key architectural ideas:
- **Contract-First Eventing:** AsyncAPI 3.0.0 specification (`api/v1/asyncapi-v1.0.0.yaml`) generates the typed NATS JetStream controller (`AppController`) and message/payload structs.
- **Explicit Dependency Inversion:** The domain layer defines `EventPublisher` (outgoing port) and `UserService` (inbound/business contract), decoupled from NATS and generated AsyncAPI types.
- **Graceful Shutdown:** Signal handling via `signal.NotifyContext` (`SIGINT`, `SIGTERM`).
- **Structured Logging:** JSON logging via `log/slog` (configured at `slog.LevelWarn` by default).

---

## 2. Tech Stack & Tooling

- **Language:** Go `1.26.8`
- **Message Broker:** NATS JetStream (`github.com/nats-io/nats.go` v1.56.0)
- **AsyncAPI Codegen:** `github.com/lerenn/asyncapi-codegen` v0.65.0 (using `natsjetstream` broker extension)
- **Configuration:** `github.com/caarlos0/env/v11` (environment variables with `ASYNC_NATS_` prefix)
- **Identifiers:** `github.com/google/uuid`

---

## 3. Project Structure

```text
async-service/
├── api/v1/
│   └── asyncapi-v1.0.0.yaml        # AsyncAPI 3.0.0 spec (channels, operations, schemas)
├── cmd/
│   └── main.go                     # Entrypoint, NATS JetStream setup, DI wiring
├── doc/                            # Documentation (this file)
├── internal/
│   ├── api/async/
│   │   ├── asyncapi.go             # go:generate directive for asyncapi-codegen
│   │   └── asyncapi.gen.go         # Generated AppController, messages, and schemas
│   ├── config/
│   │   └── config.go               # Env config loader (ASYNC_NATS_*)
│   ├── domain/
│   │   ├── models.go               # Domain events (UserCreatedEvent, UserUpdatedEvent)
│   │   ├── eventpublisher.go       # Outgoing port interface (EventPublisher)
│   │   └── userservice.go          # Domain service interface & implementation
│   └── transport/nats/
│       ├── config.go               # NATS JetStream config struct
│       ├── publisher.go            # EventPublisher implementation wrapping AppController
│       └── subscriber.go           # Subscribes to topics and delegates to UserService
├── go.mod
└── README.md
```

---

## 4. Architecture & Implementation Details

### AsyncAPI Contract (`api/v1/asyncapi-v1.0.0.yaml` & `internal/api/async/`)
- **Channels:**
  - `userCreated` (`users.events.created`) -> `UserCreated` message (`UserCreatedPayload`)
  - `userUpdated` (`users.events.updated`) -> `UserUpdated` message (`UserUpdatedPayload`)
- **Operations:**
  - `PublishUserCreated` / `SubscribeUserCreated`
  - `PublishUserUpdated` / `SubscribeUserUpdated`
- Uses `x-go-name`, `x-go-type`, and `x-go-type-import` extensions for `uuid.UUID` and `time.Time`.

### Domain Layer (`internal/domain/`)
- **Events (`models.go`):** `UserCreatedEvent`, `UserUpdatedEvent`.
- **Outgoing Port (`eventpublisher.go`):** `EventPublisher` interface with `PublishUserCreated` and `PublishUserUpdated`.
- **Service (`userservice.go`):** `UserService` interface & `userService` struct:
  - Inbound event handlers: `HandleUserCreated`, `HandleUserUpdated` (currently log to stdout via `fmt.Printf`).
  - Outbound business methods: `RegisterUser`, `UpdateUserProperties` (construct domain events and publish via `EventPublisher`).

### Transport Layer (`internal/transport/nats/`)
- **Config (`config.go`):** `URL`, `UserName`, `Password`, `JSStreamName`, `JSStreamSubj`, `JSConsumerName`, `JSConsumerDurable`.
- **Publisher (`publisher.go`):** `Publisher` implements `domain.EventPublisher` by mapping domain events to `asyncapi.UserCreatedMessage` / `asyncapi.UserUpdatedMessage` and calling `ctrl.Publish*`.
- **Subscriber (`subscriber.go`):** `Subscriber.Start(ctx)` registers `ctrl.SubscribeUserCreated` and `ctrl.SubscribeUserUpdated`, mapping incoming `asyncapi` messages to domain events and invoking `UserService.Handle*`.

### Entrypoint (`cmd/main.go`)
- Connects to NATS JetStream via `natsjetstream.NewController` with user/pass auth, stream config, and explicit-ack durable consumer config.
- Wraps broker in `asyncapi.NewAppController` with an error handler that calls `msg.Nak()`.
- Wires `Publisher` -> `UserService` -> `Subscriber`, calls `subscriber.Start(ctx)`, triggers a sample `userService.RegisterUser(ctx, "123", new("Hello"))`, and blocks until `ctx.Done()`.

---

## 5. Development Stage & Notable Observations

**Maturity Level:** **Early Prototype / Proof-of-Concept**
The AsyncAPI-to-NATS JetStream pipeline and clean separation between transport and domain are working, but the service is still a minimal skeleton:

1. **No Tests:** There are no `*_test.go` files in the repository.
2. **Stubbed Domain Handlers:** `HandleUserCreated` and `HandleUserUpdated` only print to stdout (`fmt.Printf`); there is no persistence/database layer yet.
3. **Demo Call in `main.go`:** `cmd/main.go` currently invokes `userService.RegisterUser(ctx, "123", new("Hello"))` on startup (and ignores the returned error) for testing/demonstration.
4. **Error Handling on Startup:** If `subscriber.Start(ctx)` fails, the error is logged, but execution continues instead of exiting.
5. **No Build/Release Automation:** Unlike `user-service`, this repo does not yet have a `Makefile`, `.ko.yaml`, or `release-please` config.
6. **Logging Level:** `main.go` sets `slog.LevelWarn`
