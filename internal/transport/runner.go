package transport

import "context"

type Runner interface {
	Run(ctx context.Context) error
}
