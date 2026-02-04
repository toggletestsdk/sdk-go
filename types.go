// Package toggletest provides a Go SDK for the ToggleTest feature flag and
// A/B testing platform. All flag evaluation happens locally via a WASM engine
// powered by wazero, so there are no network round-trips on hot paths.
package toggletest

import "time"

// ---------------------------------------------------------------------------
// SDK configuration
// ---------------------------------------------------------------------------

// Config holds the SDK configuration supplied by the caller when creating a
// new Client via NewClient.
type Config struct {
	// APIKey is the SDK authentication key (e.g. "tt_live_..."). It is sent
	// to the ToggleTest backend as an x-api-key header on every request.
	APIKey string

	// BaseURL is the root URL of the ToggleTest API (e.g.
	// "https://api.toggletest.com" or "http://localhost:3001" for local dev).
	BaseURL string

	// Environment selects which rules set to fetch (e.g. "production",
	// "staging"). The value is included in the evaluation context that is
	// passed to the WASM evaluator.
	Environment string

	// OnError is an optional callback invoked when a background operation
	// (SSE reconnect, rules fetch, event flush) encounters an error. The
	// callback MUST NOT block.
	OnError func(error)

	// FlushInterval controls how often the event buffer is flushed. When
	// zero the default of 10 seconds is used.
	FlushInterval time.Duration

	// MaxBatchSize is the maximum number of events buffered before an
	// automatic flush is triggered. When zero the default of 100 is used.
	MaxBatchSize int
}

// ---------------------------------------------------------------------------
// Evaluation context
// ---------------------------------------------------------------------------

// EvalContext carries the information required to evaluate a flag or test
// locally inside the WASM engine. It is serialised to JSON before being
// passed across the WASM boundary.
type EvalContext struct {
	// UserID is the unique identifier for the end-user being evaluated.
	UserID string `json:"user_id"`

	// Attributes holds arbitrary key/value pairs (plan, country, beta flag,
	// etc.) that targeting rules may reference.
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

// ---------------------------------------------------------------------------
// Evaluation results
// ---------------------------------------------------------------------------

// EvalResult is the full result returned by the WASM evaluator for a single
// flag key. It covers both simple on/off flags and multi-variant tests.
type EvalResult struct {
	// FlagKey is the key that was evaluated.
	FlagKey string `json:"flag_key"`

	// Enabled is true when the flag is on for the given context.
	Enabled bool `json:"enabled"`

	// Variant is the assigned variant name for A/B tests. It is empty for
	// simple boolean flags.
	Variant string `json:"variant,omitempty"`

	// Reason is an optional explanation string set by the evaluator (e.g.
	// "rule_match", "default", "disabled").
	Reason string `json:"reason,omitempty"`
}

// ---------------------------------------------------------------------------
// Analytics events
// ---------------------------------------------------------------------------

// Event represents an analytics event to be tracked. Events are batched in
// the EventBuffer and flushed periodically or when the batch is full.
type Event struct {
	// EventType describes what happened (e.g. "flag_evaluation",
	// "variant_assignment", "conversion").
	EventType string `json:"event_type"`

	// EndUserID identifies the user the event relates to.
	EndUserID string `json:"end_user_id"`

	// FlagKey optionally ties the event to a feature flag.
	FlagKey string `json:"flag_key,omitempty"`

	// TestKey optionally ties the event to an A/B test.
	TestKey string `json:"test_key,omitempty"`

	// VariantName records which variant was shown, if applicable.
	VariantName string `json:"variant_name,omitempty"`

	// Metadata holds arbitrary extra data attached to the event.
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

// TrackOpts are the optional fields accepted by Client.Track. At minimum
// the caller should set EndUserID; the remaining fields add context.
type TrackOpts struct {
	// EndUserID identifies the user the event relates to.
	EndUserID string

	// TestKey optionally ties the event to an A/B test.
	TestKey string

	// FlagKey optionally ties the event to a feature flag.
	FlagKey string

	// VariantName records which variant was shown, if applicable.
	VariantName string

	// Metadata holds arbitrary extra data attached to the event.
	Metadata map[string]interface{}
}

// trackEventsRequest is the JSON body sent to POST /sdk/events.
type trackEventsRequest struct {
	Events []Event `json:"events"`
}

// ---------------------------------------------------------------------------
// SSE event payload
// ---------------------------------------------------------------------------

// sseRulesUpdated is the payload of a "rules_updated" SSE event. It carries
// only a version hash so the SDK knows whether it needs to re-fetch rules.
type sseRulesUpdated struct {
	// Version is a content-addressable hash of the rules JSON. The SDK
	// compares it against the locally cached version to decide if a new
	// fetch is needed.
	Version string `json:"version"`
}
