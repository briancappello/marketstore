package pool

import (
	"context"
	"sync"
)

// FuncPool is a bounded goroutine worker pool that executes submitted
// functions concurrently up to a fixed parallelism limit. It supports context
// cancellation and safe concurrent Do/CloseAndWait calls.
type FuncPool struct {
	ctx       context.Context
	input     chan func()
	waitGroup sync.WaitGroup
	mu        sync.RWMutex
	closed    bool
}

// NewFuncPool creates a FuncPool with poolSize worker goroutines (minimum 1).
// Workers stop accepting new work once ctx is cancelled or CloseAndWait is called.
func NewFuncPool(ctx context.Context, poolSize int) *FuncPool {
	if poolSize <= 0 {
		poolSize = 1
	}
	wp := &FuncPool{
		ctx:   ctx,
		input: make(chan func()),
	}

	for range poolSize {
		wp.waitGroup.Add(1)
		go wp.work()
	}

	return wp
}

// Do submits fn to the pool for execution. It returns false if the pool is
// already closed or its context has been cancelled.
func (p *FuncPool) Do(fn func()) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.ctx.Err() != nil {
		return false
	}

	select {
	case <-p.ctx.Done():
		return false
	case p.input <- fn:
		return true
	}
}

// CloseAndWait signals that no more work will be submitted, then waits for all
// in-progress work to complete. It is safe to call multiple times.
func (p *FuncPool) CloseAndWait() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.input)
	}
	p.mu.Unlock()
	p.waitGroup.Wait()
}

func (p *FuncPool) work() {
	defer p.waitGroup.Done()
	for fn := range p.input {
		fn()
	}
}
