package natstransport

type Config struct {
	URL               string   `env:"URL" envDefault:"nats://localhost:4222"`
	UserName          string   `env:"USERNAME"`
	Password          string   `env:"PASSWORD"`
	JSStreamName      string   `env:"JS_STREAM_NAME"`
	JSStreamSubj      []string `env:"JS_STREAM_SUBJ"`
	JSConsumerName    string   `env:"JS_CONSUMER_NAME"`
	JSConsumerDurable string   `env:"JS_CONSUMER_DURABLE"`
}
