# ToggleTest Go SDK

A Go SDK for the ToggleTest feature flag and A/B testing platform. All flag evaluation happens locally via a WASM engine powered by [wazero](https://wazero.io/), eliminating network round-trips on hot paths.

## Installation

```bash
go get github.com/toggletest/sdk-go
```

Requires Go 1.21 or later.

## Quick Start

```go
package main

import (
    "context"
    "log"

    "github.com/toggletest/sdk-go"
)

func main() {
    // Initialize the client with your API key and base URL
    client := toggletest.NewClient(toggletest.Config{
        APIKey:      "tt_live_...",
        BaseURL:     "https://api.toggletest.com",
        Environment: "production",
    })

    // Start the SDK (fetches WASM evaluator and rules)
    ctx := context.Background()
    if err := client.Start(ctx); err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    // Evaluate a flag
    enabled := client.IsEnabled("dark-mode", toggletest.EvalContext{
        UserID:     "user-123",
        Attributes: map[string]interface{}{"plan": "pro"},
    })

    if enabled {
        log.Println("Dark mode is enabled for this user")
    }

    // Get a test variant
    variant := client.GetVariant("pricing-test", toggletest.EvalContext{
        UserID: "user-123",
    })
    log.Printf("User assigned to variant: %s\n", variant)

    // Track an event
    client.Track("conversion", toggletest.TrackOpts{
        EndUserID:   "user-123",
        TestKey:     "pricing-test",
        VariantName: variant,
        Metadata:    map[string]interface{}{"revenue": 99.99},
    })
}
```

## API Reference

### Client Creation

#### `NewClient(config Config) *Client`

Creates a new ToggleTest client. The client is inert until `Start()` is called.

```go
client := toggletest.NewClient(toggletest.Config{
    APIKey:      "tt_live_...",
    BaseURL:     "https://api.toggletest.com",
    Environment: "production",
})
```

#### `(*Client) Start(ctx context.Context) error`

Initializes the SDK by:
1. Fetching the WASM evaluator binary from `/sdk/evaluator.wasm`
2. Fetching initial rules from `/sdk/rules`
3. Starting SSE connection for real-time updates
4. Starting event buffer flush loop

Returns an error if initialization fails. The client should not be used if `Start()` fails.

```go
if err := client.Start(context.Background()); err != nil {
    log.Fatal(err)
}
```

### Flag Evaluation

#### `(*Client) IsEnabled(flagKey string, evalCtx EvalContext) bool`

Evaluates a flag and returns whether it is enabled for the given context. Returns `false` if the flag does not exist or evaluation fails.

```go
enabled := client.IsEnabled("new-feature", toggletest.EvalContext{
    UserID:     "user-123",
    Attributes: map[string]interface{}{"country": "US"},
})
```

#### `(*Client) EvaluateFlag(flagKey string, evalCtx EvalContext) *EvalResult`

Evaluates a flag and returns detailed results including the enabled state, variant, and reason. Returns `nil` if the SDK is not started or evaluation fails.

```go
result := client.EvaluateFlag("new-feature", toggletest.EvalContext{
    UserID: "user-123",
})

if result != nil {
    log.Printf("Flag: %s, Enabled: %t, Variant: %s, Reason: %s\n",
        result.FlagKey, result.Enabled, result.Variant, result.Reason)
}
```

#### `(*Client) GetVariant(testKey string, evalCtx EvalContext) string`

Evaluates an A/B test and returns the assigned variant name. Returns an empty string if the test does not exist or evaluation fails.

```go
variant := client.GetVariant("homepage-test", toggletest.EvalContext{
    UserID:     "user-123",
    Attributes: map[string]interface{}{"segment": "enterprise"},
})
```

### Analytics

#### `(*Client) Track(eventType string, opts TrackOpts)`

Records an analytics event. Events are batched in memory and flushed periodically to the ToggleTest backend.

```go
client.Track("conversion", toggletest.TrackOpts{
    EndUserID:   "user-123",
    TestKey:     "pricing-test",
    VariantName: "variant-b",
    Metadata:    map[string]interface{}{"revenue": 199.99},
})
```

### Lifecycle

#### `(*Client) Close()`

Gracefully shuts down the SDK:
- Stops the SSE connection
- Flushes remaining analytics events
- Releases WASM engine resources

Safe to call multiple times.

```go
defer client.Close()
```

## Configuration Options

### Config

```go
type Config struct {
    // APIKey is the SDK authentication key (required)
    APIKey string

    // BaseURL is the root URL of the ToggleTest API (required)
    BaseURL string

    // Environment selects which rules set to fetch (optional)
    Environment string

    // OnError is called when background operations encounter errors (optional)
    OnError func(error)

    // FlushInterval controls event buffer flush frequency (default: 10s)
    FlushInterval time.Duration

    // MaxBatchSize triggers automatic flush when reached (default: 100)
    MaxBatchSize int
}
```

### EvalContext

```go
type EvalContext struct {
    // UserID is the unique identifier for the end-user (required)
    UserID string

    // Attributes holds arbitrary key/value pairs for targeting (optional)
    Attributes map[string]interface{}
}
```

### TrackOpts

```go
type TrackOpts struct {
    // EndUserID identifies the user (required)
    EndUserID string

    // TestKey ties the event to an A/B test (optional)
    TestKey string

    // FlagKey ties the event to a feature flag (optional)
    FlagKey string

    // VariantName records which variant was shown (optional)
    VariantName string

    // Metadata holds arbitrary extra data (optional)
    Metadata map[string]interface{}
}
```

## Features

- **Local Evaluation**: All flag evaluation happens locally via WASM, no network latency
- **Real-Time Updates**: SSE connection receives rule changes instantly
- **Automatic Batching**: Analytics events are batched and flushed efficiently
- **ETag Caching**: Uses conditional requests to minimize bandwidth
- **Error Handling**: Optional error callback for monitoring background operations
- **Thread-Safe**: Safe for concurrent use across goroutines
