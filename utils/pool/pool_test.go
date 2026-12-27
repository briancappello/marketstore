package pool_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/alpacahq/marketstore/v4/utils/pool"
)

func TestPool(t *testing.T) {
	t.Parallel()
	var jobCount atomic.Int32

	job := func(input []byte) {
		jobCount.Add(1)
	}
	p := pool.NewPool(10, job)

	cc := make(chan interface{})
	go p.Work(cc)

	for i := 0; i < 10; i++ {
		cc <- []byte{}
	}

	close(cc)
	<-time.After(time.Second)

	assert.Equal(t, int32(10), jobCount.Load())
}
