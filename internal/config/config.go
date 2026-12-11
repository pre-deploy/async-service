//go:build !goverter

package config

import (
	"github.com/caarlos0/env/v11"

	natstransport "github.com/pre-deploy/async-service/internal/transport/nats"
)

type Config struct {
	NATS natstransport.Config `envPrefix:"ASYNC_NATS_"`
}

func MustLoad() (Config, error) {
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return cfg, err
	}

	return cfg, nil
}
