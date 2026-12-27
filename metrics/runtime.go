package metrics

import (
	"context"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"time"
)

// runtimeThreadsMetric is the runtime/metrics name for the count of OS
// threads owned by the Go runtime (available on Go >= 1.26; falls back to
// pprof "threadcreate" on older Go toolchains such as Go 1.24).
const runtimeThreadsMetric = "/sched/threads/total:threads"

// StartRuntimeMonitor periodically samples runtime-level counters
// (live goroutine count and OS thread count) and publishes them to the
// Goroutines and OSThreads Prometheus gauges.
//
// The sampler runs until ctx is cancelled. Sampling cost is negligible
// (a single runtime call plus a runtime/metrics.Read for one sample),
// so a fairly tight interval (e.g. 15-30s) is safe.
func StartRuntimeMonitor(ctx context.Context, interval time.Duration) {
	sample := []metrics.Sample{{Name: runtimeThreadsMetric}}

	publish := func() {
		Goroutines.Set(float64(runtime.NumGoroutine()))

		metrics.Read(sample)
		if sample[0].Value.Kind() == metrics.KindUint64 {
			OSThreads.Set(float64(sample[0].Value.Uint64()))
		} else if p := pprof.Lookup("threadcreate"); p != nil {
			OSThreads.Set(float64(p.Count()))
		}
	}

	publish() // emit an initial sample immediately

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			publish()
		}
	}
}
