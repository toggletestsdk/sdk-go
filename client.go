package toggletest

// client.go is the main entry-point for the ToggleTest Go SDK. It ties
// together the WASM evaluation engine, rules store, SSE connection, and
// event buffer into a single, easy-to-use Client.
//
// Usage:
//
//	client := toggletest.NewClient(toggletest.Config{
//	    APIKey:      "tt_live_...",
//	    BaseURL:     "http://localhost:3001",
//	    Environment: "production",
//	})
//	if err := client.Start(ctx); err != nil { ... }
//
//	enabled := client.IsEnabled("dark-mode", toggletest.EvalContext{
//	    UserID:     "user-123",
//	    Attributes: map[string]interface{}{"plan": "pro"},
//	})
//
//	client.Track("conversion", toggletest.TrackOpts{
//	    TestKey:   "pricing-test",
//	    EndUserID: "user-123",
//	})
//
//	client.Close()

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Client is the main ToggleTest SDK handle. After calling NewClient the
// caller must invoke Start to fetch the WASM binary and initial rules, and
// to begin listening for real-time updates over SSE.
type Client struct {
	// config holds the caller-supplied configuration.
	config Config

	// engine is the wazero-based WASM evaluator.
	engine *wasmEngine

	// rules is the RWMutex-protected cache for rules JSON.
	rules *rulesStore

	// sse is the SSE connection for real-time version notifications.
	sse *sseConnection

	// eventBuf batches analytics events for periodic flushing.
	eventBuf *eventBuffer

	// httpClient is a shared HTTP client with timeouts and TLS config.
	httpClient *http.Client

	// started is set to true once Start completes successfully.
	started bool

	// mu protects the started flag and provides orderly shutdown.
	mu sync.Mutex
}

// NewClient creates a new ToggleTest client with the given configuration.
// The client is inert until Start is called.
func NewClient(config Config) *Client {
	return &Client{
		config: config,
		rules:  newRulesStore(),
	}
}

// Start initialises the SDK. It performs three sequential steps:
//
//  1. Fetches the WASM evaluator binary from GET /sdk/evaluator.wasm and
//     instantiates the wazero engine.
//  2. Fetches the initial rules JSON from GET /sdk/rules and populates the
//     rules store.
//  3. Starts the SSE goroutine that listens for "rules_updated" events and
//     triggers rules re-fetches, and starts the event buffer flush loop.
//
// Start blocks until steps 1 and 2 complete. If either fails an error is
// returned and the client should not be used.
func (c *Client) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.started {
		return fmt.Errorf("toggletest: client already started")
	}

	// Warn if using plain HTTP in a non-local environment.
	if strings.HasPrefix(c.config.BaseURL, "http://") &&
		!strings.Contains(c.config.BaseURL, "localhost") &&
		!strings.Contains(c.config.BaseURL, "127.0.0.1") {
		log.Println("[ToggleTest] WARNING: Using HTTP. API key will be transmitted insecurely. Use HTTPS in production.")
	}

	// Create a shared HTTP client with sensible timeouts and TLS settings.
	c.httpClient = &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
			},
		},
	}

	// --- Step 1: Fetch and compile the WASM evaluator binary ---
	wasmBytes, err := c.fetchWASM(ctx)
	if err != nil {
		return fmt.Errorf("toggletest: fetch wasm: %w", err)
	}

	engine, err := newWASMEngine(ctx, wasmBytes)
	if err != nil {
		return err
	}
	c.engine = engine

	// --- Step 2: Fetch the initial rules ---
	if err := c.fetchRules(ctx); err != nil {
		// Clean up the engine we just created.
		c.engine.Close(ctx)
		c.engine = nil
		return fmt.Errorf("toggletest: initial rules fetch: %w", err)
	}

	// Cache rules in the WASM module for fast-path evaluation (pre-sort, pre-topo).
	c.cacheRulesInEngine(ctx)

	// --- Step 3: Start background goroutines ---

	// Event buffer.
	c.eventBuf = newEventBuffer(
		c.config.BaseURL,
		c.config.APIKey,
		c.config.FlushInterval,
		c.config.MaxBatchSize,
		c.httpClient,
	)
	c.eventBuf.start()

	// SSE connection. When the server broadcasts a new version the
	// callback checks if the version differs from the local cache and
	// re-fetches rules if necessary.
	c.sse = newSSEConnection(
		c.config.BaseURL,
		c.config.APIKey,
		c.httpClient,
		func(version string) {
			if c.rules.NeedsUpdate(version) {
				// Re-fetch rules in the background. Use a detached
				// context because this runs inside the SSE goroutine
				// and must not be bound to the Start context.
				if err := c.fetchRules(context.Background()); err != nil {
					if c.config.OnError != nil {
						c.config.OnError(fmt.Errorf("toggletest: rules re-fetch: %w", err))
					}
				} else {
					// Re-cache rules in the WASM module after successful re-fetch.
					c.cacheRulesInEngine(context.Background())
				}
			}
		},
		c.config.OnError,
	)
	c.sse.connect(ctx)

	c.started = true
	return nil
}

// ---------------------------------------------------------------------------
// Flag evaluation -- all local, no network calls
// ---------------------------------------------------------------------------

// IsEnabled is a convenience method that evaluates a flag and returns
// whether it is enabled for the given context. If the flag does not exist
// or evaluation fails, false is returned.
func (c *Client) IsEnabled(flagKey string, evalCtx EvalContext) bool {
	result := c.EvaluateFlag(flagKey, evalCtx)
	if result == nil {
		return false
	}
	return result.Enabled
}

// EvaluateFlag evaluates a single flag by key inside the WASM engine and
// returns the detailed EvalResult. Uses the single-flag WASM exports when
// available for better performance. Returns nil if the SDK is not started
// or if evaluation fails.
func (c *Client) EvaluateFlag(flagKey string, evalCtx EvalContext) *EvalResult {
	c.mu.Lock()
	engine := c.engine
	c.mu.Unlock()

	if engine == nil {
		return nil
	}

	rulesJSON := c.rules.RulesJSON()
	if rulesJSON == nil {
		return nil
	}

	result, err := engine.EvaluateSingle(context.Background(), rulesJSON, flagKey, evalCtx)
	if err != nil {
		if c.config.OnError != nil {
			c.config.OnError(fmt.Errorf("toggletest: evaluate %q: %w", flagKey, err))
		}
		return nil
	}

	return result
}

// GetVariant is a convenience method that evaluates a test and returns the
// assigned variant name. Uses the full Evaluate path (not single-flag) because
// variant assignment may depend on other test results in the evaluation.
// Returns an empty string if the test does not exist or evaluation fails.
func (c *Client) GetVariant(testKey string, evalCtx EvalContext) string {
	c.mu.Lock()
	engine := c.engine
	c.mu.Unlock()

	if engine == nil {
		return ""
	}

	rulesJSON := c.rules.RulesJSON()
	if rulesJSON == nil {
		return ""
	}

	result, err := engine.Evaluate(context.Background(), rulesJSON, evalCtx)
	if err != nil {
		if c.config.OnError != nil {
			c.config.OnError(fmt.Errorf("toggletest: evaluate variant %q: %w", testKey, err))
		}
		return ""
	}
	if result == nil {
		return ""
	}
	return result.Variant
}

// ---------------------------------------------------------------------------
// Analytics tracking
// ---------------------------------------------------------------------------

// Track records an analytics event (e.g. "conversion"). Events are batched
// in memory and flushed periodically to the ToggleTest backend.
func (c *Client) Track(eventType string, opts TrackOpts) {
	if c.eventBuf == nil {
		return
	}
	c.eventBuf.push(Event{
		EventType:   eventType,
		EndUserID:   opts.EndUserID,
		FlagKey:     opts.FlagKey,
		TestKey:     opts.TestKey,
		VariantName: opts.VariantName,
		Metadata:    opts.Metadata,
	})
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

// Close gracefully shuts down the SDK. It stops the SSE connection, flushes
// remaining analytics events, and releases the WASM engine resources. Close
// is safe to call multiple times.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Stop SSE first to avoid triggering rules re-fetches during shutdown.
	if c.sse != nil {
		c.sse.close()
		c.sse = nil
	}

	// Flush and stop the event buffer.
	if c.eventBuf != nil {
		c.eventBuf.stop()
		c.eventBuf = nil
	}

	// Release WASM resources.
	if c.engine != nil {
		c.engine.Close(context.Background())
		c.engine = nil
	}

	c.started = false
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

// fetchWASM downloads the evaluator WASM binary from GET /sdk/evaluator.wasm.
func (c *Client) fetchWASM(ctx context.Context) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.config.BaseURL+"/sdk/evaluator.wasm", nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("x-api-key", c.config.APIKey)
	req.Header.Set("Accept", "application/wasm")
	if c.config.Environment != "" {
		req.Header.Set("x-environment", c.config.Environment)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB max
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}

	return body, nil
}

// fetchRules downloads the rules JSON from GET /sdk/rules. It uses ETag /
// If-None-Match caching: if the server responds with 304 Not Modified the
// local cache is left untouched.
func (c *Client) fetchRules(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, "GET", c.config.BaseURL+"/sdk/rules", nil)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("x-api-key", c.config.APIKey)
	req.Header.Set("Accept", "application/json")
	if c.config.Environment != "" {
		req.Header.Set("x-environment", c.config.Environment)
	}

	// Send the cached ETag for conditional fetch.
	if etag := c.rules.ETag(); etag != "" {
		req.Header.Set("If-None-Match", etag)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	// 304 Not Modified -- the locally cached rules are still current.
	if resp.StatusCode == http.StatusNotModified {
		return nil
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 5*1024*1024)) // 5MB max
	if err != nil {
		return fmt.Errorf("read body: %w", err)
	}

	// Extract caching metadata from response headers.
	etag := resp.Header.Get("ETag")
	version := resp.Header.Get("X-Rules-Version")
	// Fall back to ETag as the version identifier if the server does not
	// provide a dedicated version header.
	if version == "" {
		version = etag
	}

	c.rules.Update(body, etag, version)
	return nil
}

// cacheRulesInEngine pushes the current rules JSON into the WASM module's
// internal cache, enabling the fast evaluation path (context-only parsing).
// No-op if rules are not yet available or the WASM binary doesn't support caching.
func (c *Client) cacheRulesInEngine(ctx context.Context) {
	rulesJSON := c.rules.RulesJSON()
	if rulesJSON == nil {
		return
	}

	c.mu.Lock()
	engine := c.engine
	c.mu.Unlock()

	if engine == nil {
		return
	}

	if err := engine.SetRules(ctx, rulesJSON); err != nil {
		if c.config.OnError != nil {
			c.config.OnError(fmt.Errorf("toggletest: cache rules in wasm: %w", err))
		}
	}
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

// mergeAttributes returns a new map containing all entries from base with
// the entries from extra overlaid on top. Neither input is mutated.
func mergeAttributes(base, extra map[string]interface{}) map[string]interface{} {
	merged := make(map[string]interface{}, len(base)+len(extra))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range extra {
		merged[k] = v
	}
	return merged
}
