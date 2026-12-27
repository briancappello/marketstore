package pool_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/alpacahq/marketstore/v4/utils/pool"
)

func TestFuncPoolDoAndClose(t *testing.T) {
	wp := pool.NewFuncPool(context.Background(), 2)
	assert.NotNil(t, wp)

	var counter atomic.Int32
	for range 10 {
		ok := wp.Do(func() {
			counter.Add(1)
		})
		assert.True(t, ok)
	}

	wp.CloseAndWait()
	assert.Equal(t, int32(10), counter.Load())
	assert.False(t, wp.Do(func() {}))
	// Idempotent close.
	wp.CloseAndWait()
}

func TestFuncPoolContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	wp := pool.NewFuncPool(ctx, 2)

	var counter atomic.Int32
	for range 3 {
		assert.True(t, wp.Do(func() {
			counter.Add(1)
		}))
	}

	cancel()
	assert.False(t, wp.Do(func() {
		counter.Add(1)
	}))

	wp.CloseAndWait()
	assert.GreaterOrEqual(t, counter.Load(), int32(3))
}

func TestFuncPoolConcurrentDoAndCloseRaceFree(t *testing.T) {
	wp := pool.NewFuncPool(context.Background(), 4)

	var submitWG sync.WaitGroup
	for range 4 {
		submitWG.Add(1)
		go func() {
			defer submitWG.Done()
			for range 50 {
				wp.Do(func() {
					time.Sleep(time.Microsecond)
				})
			}
		}()
	}

	time.Sleep(time.Millisecond)
	wp.CloseAndWait()
	submitWG.Wait()
}
