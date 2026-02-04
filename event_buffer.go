package toggletest

// event_buffer.go implements a batching buffer for analytics events. Events
// are collected in memory and flushed to the ToggleTest backend either when
// a configurable batch-size threshold is reached or on a periodic timer --
// whichever comes first. The buffer is safe for concurrent use.

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// defaultFlushInterval is the fallback flush period when the caller does
	// not specify Config.FlushInterval.
	defaultFlushInterval = 10 * time.Second

	// defaultMaxBatchSize is the fallback batch size when the caller does
	// not specify Config.MaxBatchSize.
	defaultMaxBatchSize = 100

	// maxBufferSize is the hard upper limit on buffered events. When this
	// limit is reached the oldest events are dropped.
	maxBufferSize = 10000
)

// eventBuffer collects Event values and periodically sends them to the
// ToggleTest ingest endpoint (POST /sdk/events).
type eventBuffer struct {
	// baseURL is the root API URL (no trailing slash).
	baseURL string

	// apiKey is sent as the x-api-key header for authentication.
	apiKey string

	// flushInterval is how often the background goroutine flushes.
	flushInterval time.Duration

	// maxBatchSize triggers an immediate flush when the buffer reaches
	// this many events.
	maxBatchSize int

	// mu protects the events slice.
	mu sync.Mutex

	// events is the in-memory buffer of pending events.
	events []Event

	// done signals the flush goroutine to exit.
	done chan struct{}

	// running tracks whether the flush loop is active.
	running bool

	// flushing is an atomic flag to prevent concurrent flush calls.
	flushing int32

	// stopOnce ensures the done channel is only closed once.
	stopOnce sync.Once

	// httpClient is the shared HTTP client for sending events.
	httpClient *http.Client
}

// newEventBuffer creates a new buffer that will post events to the given
// baseURL using the supplied apiKey. It does NOT start the background flush
// goroutine -- call start() separately.
func newEventBuffer(baseURL, apiKey string, flushInterval time.Duration, maxBatchSize int, httpClient *http.Client) *eventBuffer {
	if flushInterval <= 0 {
		flushInterval = defaultFlushInterval
	}
	if maxBatchSize <= 0 {
		maxBatchSize = defaultMaxBatchSize
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &eventBuffer{
		baseURL:       baseURL,
		apiKey:        apiKey,
		flushInterval: flushInterval,
		maxBatchSize:  maxBatchSize,
		done:          make(chan struct{}),
		httpClient:    httpClient,
	}
}

// start launches the periodic flush goroutine.
func (b *eventBuffer) start() {
	b.running = true
	go b.flushLoop()
}

// push appends an event to the buffer. If the buffer reaches maxBatchSize an
// immediate flush is triggered (in a separate goroutine so the caller is not
// blocked by network I/O).
func (b *eventBuffer) push(event Event) {
	b.mu.Lock()
	// Drop oldest events if we are at the hard capacity limit.
	if len(b.events) >= maxBufferSize {
		b.events = b.events[1:]
	}
	b.events = append(b.events, event)
	shouldFlush := len(b.events) >= b.maxBatchSize
	b.mu.Unlock()

	if shouldFlush {
		// Flush in the background so Track() returns immediately.
		go b.flush()
	}
}

// flush sends all buffered events to the backend. On failure the events are
// prepended back into the buffer so they will be retried on the next flush.
func (b *eventBuffer) flush() {
	// Prevent concurrent flushes.
	if !atomic.CompareAndSwapInt32(&b.flushing, 0, 1) {
		return
	}
	defer atomic.StoreInt32(&b.flushing, 0)

	b.mu.Lock()
	if len(b.events) == 0 {
		b.mu.Unlock()
		return
	}
	// Swap out the current batch so new events can accumulate while we
	// are sending.
	batch := b.events
	b.events = nil
	b.mu.Unlock()

	payload := trackEventsRequest{Events: batch}
	body, err := json.Marshal(payload)
	if err != nil {
		// Re-queue on marshal failure (should never happen).
		b.requeue(batch)
		return
	}

	req, err := http.NewRequest("POST", b.baseURL+"/sdk/events", bytes.NewReader(body))
	if err != nil {
		b.requeue(batch)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", b.apiKey)

	resp, err := b.httpClient.Do(req)
	if err != nil {
		b.requeue(batch)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == 429 {
		// Evaluation limit reached — drop events, don't retry.
		// The WASM engine still evaluates flags locally; only tracking is affected.
		log.Println("[ToggleTest] Evaluation limit reached. Events dropped.")
	} else if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Other server error — re-queue for retry.
		b.requeue(batch)
	}
}

// stop signals the flush goroutine to exit and performs one final flush so
// no events are lost on shutdown.
func (b *eventBuffer) stop() {
	b.running = false
	b.stopOnce.Do(func() {
		close(b.done)
	})

	// Final flush to drain any remaining events.
	b.flush()
}

// flushLoop runs on a background goroutine and flushes periodically.
func (b *eventBuffer) flushLoop() {
	ticker := time.NewTicker(b.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.done:
			return
		case <-ticker.C:
			b.flush()
		}
	}
}

// requeue prepends the given events back into the buffer so they are
// retried on the next flush cycle.
func (b *eventBuffer) requeue(events []Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Prepend so the original ordering is preserved.
	b.events = append(events, b.events...)
}
