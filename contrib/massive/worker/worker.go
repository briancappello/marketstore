package worker

import (
	"context"

	"github.com/alpacahq/marketstore/v4/utils/pool"
)

// Pool aliases the shared bounded goroutine worker pool in utils/pool.
type Pool = pool.FuncPool

// NewWorkerPool creates a Pool with poolSize worker goroutines.
func NewWorkerPool(ctx context.Context, poolSize int) *Pool {
	return pool.NewFuncPool(ctx, poolSize)
}
