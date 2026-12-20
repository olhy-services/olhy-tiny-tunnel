package main

import (
	"context"
	"flag"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

type benchResult struct {
	Topic             string  `json:"topic"`
	Messages          int     `json:"messages"`
	Concurrency       int     `json:"concurrency"`
	Batch             int     `json:"batch"`
	Requests          int     `json:"requests"`
	ValueBytes        int     `json:"value_bytes"`
	DurationMs        int64   `json:"duration_ms"`
	MessagesPerSecond float64 `json:"messages_per_second"`
	BytesPerSecond    float64 `json:"bytes_per_second"`
	P50Ms             float64 `json:"p50_ms"`
	P95Ms             float64 `json:"p95_ms"`
	P99Ms             float64 `json:"p99_ms"`
	MaxMs             float64 `json:"max_ms"`
}

// cmdBench publishes a fixed number of messages from several workers and
// reports throughput and per-request latency, the same questions nats bench
// answers for NATS.
func cmdBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	r := bindRemote(fs)
	count := fs.Int("n", 1000, "messages to publish")
	size := fs.Int("size", 256, "value size in bytes")
	concurrency := fs.Int("c", 16, "concurrent publishers")
	batch := fs.Int("batch", 1, "messages per publish request")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel bench <topic> [flags]")
	}
	topic := pos[0]
	if *count < 1 {
		return fmt.Errorf("--n must be at least 1")
	}
	if *size < 1 || *size > 1<<20 {
		return fmt.Errorf("--size must be between 1 and %d", 1<<20)
	}
	if *concurrency < 1 || *concurrency > 256 {
		return fmt.Errorf("--c must be between 1 and 256")
	}
	if *batch < 1 || *batch > 1000 {
		return fmt.Errorf("--batch must be between 1 and 1000")
	}

	c, err := r.client()
	if err != nil {
		return err
	}
	value := make([]byte, *size)
	for i := range value {
		value[i] = 'x'
	}
	msgs := make([]client.PublishMessage, *batch)
	for i := range msgs {
		msgs[i] = client.PublishMessage{Value: value}
	}

	// Each job is one request carrying n messages; latency is per request.
	jobs := make(chan int)
	var published atomic.Int64
	var wg sync.WaitGroup
	var mu sync.Mutex
	latencies := make([]time.Duration, 0, *count)
	var failures atomic.Int64
	var firstErr error

	start := time.Now()
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range jobs {
				t0 := time.Now()
				_, err := c.Publish(context.Background(), topic, msgs[:n]...)
				if err != nil {
					failures.Add(1)
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					continue
				}
				d := time.Since(t0)
				published.Add(int64(n))
				mu.Lock()
				latencies = append(latencies, d)
				mu.Unlock()
			}
		}()
	}
	for left := *count; left > 0; left -= *batch {
		jobs <- min(left, *batch)
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)

	if firstErr != nil {
		return fmt.Errorf("%d publish(es) failed, first error: %w", failures.Load(), firstErr)
	}
	if len(latencies) == 0 {
		return fmt.Errorf("no successful publishes")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	percentile := func(p float64) float64 {
		idx := int(float64(len(latencies)-1) * p)
		return float64(latencies[idx].Microseconds()) / 1000
	}
	seconds := elapsed.Seconds()
	result := benchResult{
		Topic:             topic,
		Messages:          int(published.Load()),
		Concurrency:       *concurrency,
		Batch:             *batch,
		Requests:          len(latencies),
		ValueBytes:        *size,
		DurationMs:        elapsed.Milliseconds(),
		MessagesPerSecond: float64(published.Load()) / seconds,
		BytesPerSecond:    float64(published.Load()*int64(*size)) / seconds,
		P50Ms:             percentile(0.50),
		P95Ms:             percentile(0.95),
		P99Ms:             percentile(0.99),
		MaxMs:             float64(latencies[len(latencies)-1].Microseconds()) / 1000,
	}
	if *r.asJSON {
		return printJSON(result)
	}
	fmt.Printf("topic:       %s\n", result.Topic)
	fmt.Printf("messages:    %d\n", result.Messages)
	fmt.Printf("concurrency: %d\n", result.Concurrency)
	fmt.Printf("batch:       %d (%d requests)\n", result.Batch, result.Requests)
	fmt.Printf("value:       %d B\n", result.ValueBytes)
	fmt.Printf("duration:    %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("throughput:  %.0f msg/s\n", result.MessagesPerSecond)
	fmt.Printf("bytes:       %s/s\n", humanBytes(int64(result.BytesPerSecond)))
	fmt.Printf("latency:     (per request) p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
		result.P50Ms, result.P95Ms, result.P99Ms, result.MaxMs)
	return nil
}
