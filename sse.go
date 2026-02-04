package toggletest

// sse.go implements a lightweight SSE (Server-Sent Events) client that
// listens to the ToggleTest backend for "rules_updated" notifications.
//
// In the WASM-based architecture the SSE stream is intentionally thin: the
// server only sends version hashes. When the SDK sees a new version it
// triggers a rules re-fetch via the fetchRules callback. This decouples
// the SSE transport from the rules payload, keeping the stream lightweight
// and making reconnection trivial (no need to replay missed events).

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// sseMaxBackoff caps the exponential reconnection delay.
	sseMaxBackoff = 30 * time.Second

	// sseInitialBackoff is the delay before the first reconnection attempt.
	sseInitialBackoff = 1 * time.Second
)

// sseConnection manages a long-lived SSE connection to the ToggleTest
// backend. When a "rules_updated" event arrives it calls the supplied
// onRulesUpdated callback with the new version hash. The connection is
// automatically re-established with exponential back-off on failure.
type sseConnection struct {
	// baseURL is the root API URL (no trailing slash).
	baseURL string

	// apiKey is sent as the x-api-key header for authentication.
	apiKey string

	// onRulesUpdated is invoked when the SSE stream reports a new rules
	// version. The callback receives the version hash string.
	onRulesUpdated func(version string)

	// onError is an optional callback for surfacing connection errors to
	// the host application.
	onError func(error)

	// mu protects the running flag.
	mu sync.Mutex

	// running is true while the SSE goroutine should stay alive.
	running bool

	// cancel cancels the context used by the SSE goroutine, causing the
	// in-flight HTTP request to abort promptly.
	cancel context.CancelFunc

	// done is closed when the SSE goroutine exits.
	done chan struct{}

	// httpClient is the shared HTTP client used for SSE connections.
	httpClient *http.Client
}

// newSSEConnection creates a new (not yet connected) SSE connection.
func newSSEConnection(baseURL, apiKey string, httpClient *http.Client, onRulesUpdated func(string), onError func(error)) *sseConnection {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &sseConnection{
		baseURL:        baseURL,
		apiKey:         apiKey,
		onRulesUpdated: onRulesUpdated,
		onError:        onError,
		done:           make(chan struct{}),
		httpClient:     httpClient,
	}
}

// connect starts the background SSE goroutine. It returns immediately.
func (s *sseConnection) connect(ctx context.Context) {
	s.mu.Lock()
	s.running = true
	s.mu.Unlock()

	// Use context.Background so the SSE goroutine is not bound to the
	// Start() context which may be short-lived.
	sseCtx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel

	go s.run(sseCtx)
}

// close signals the SSE goroutine to stop and waits for it to exit.
func (s *sseConnection) close() {
	s.mu.Lock()
	s.running = false
	s.mu.Unlock()

	// Cancel the in-flight HTTP request so the goroutine unblocks.
	if s.cancel != nil {
		s.cancel()
	}

	// Wait for the goroutine to finish. Use a timeout to avoid hanging
	// indefinitely in degenerate cases.
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
	}
}

// run is the main SSE loop. It reconnects with exponential back-off until
// running is set to false.
func (s *sseConnection) run(ctx context.Context) {
	defer close(s.done)

	backoff := sseInitialBackoff
	for {
		// Check if we should stop before attempting to connect.
		s.mu.Lock()
		alive := s.running
		s.mu.Unlock()
		if !alive {
			return
		}

		err := s.stream(ctx)

		// After stream returns, check again.
		s.mu.Lock()
		alive = s.running
		s.mu.Unlock()
		if !alive {
			return
		}

		// Report errors to the host application.
		if err != nil && s.onError != nil {
			s.onError(fmt.Errorf("toggletest: SSE stream error: %w", err))
		}

		// Wait before reconnecting, respecting context cancellation.
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}

		// Exponential back-off with cap.
		backoff *= 2
		if backoff > sseMaxBackoff {
			backoff = sseMaxBackoff
		}
	}
}

// stream opens a single SSE connection, parses events, and returns when the
// connection drops or an error occurs.
func (s *sseConnection) stream(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, "GET", s.baseURL+"/sdk/stream", nil)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("x-api-key", s.apiKey)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SSE connect failed: status %d", resp.StatusCode)
	}

	// Parse the SSE text stream line by line. The SSE protocol is simple:
	//
	//   event: <type>\n
	//   data: <payload>\n
	//   \n                 <- empty line dispatches the event
	//
	scanner := bufio.NewScanner(resp.Body)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 1024*1024) // 1MB max line size
	var eventType, data string

	for scanner.Scan() {
		// Check for shutdown between lines.
		s.mu.Lock()
		alive := s.running
		s.mu.Unlock()
		if !alive {
			return nil
		}

		line := scanner.Text()

		switch {
		case strings.HasPrefix(line, "event: "):
			eventType = strings.TrimSpace(line[7:])
		case strings.HasPrefix(line, "data: "):
			data = line[6:]
		case line == "" && eventType != "" && data != "":
			// Dispatch the accumulated event.
			s.handleEvent(eventType, data)
			eventType = ""
			data = ""
		}
	}

	return scanner.Err()
}

// handleEvent processes a single dispatched SSE event. In the WASM
// architecture the only event type we care about is "rules_updated".
func (s *sseConnection) handleEvent(eventType, data string) {
	switch eventType {
	case "rules_updated":
		var payload sseRulesUpdated
		if err := json.Unmarshal([]byte(data), &payload); err != nil {
			// Malformed payload -- skip silently.
			return
		}
		if s.onRulesUpdated != nil {
			s.onRulesUpdated(payload.Version)
		}

	default:
		// Unknown event types are silently ignored per the SSE spec.
	}
}
