package toggletest

// rules_store.go implements an RWMutex-protected cache for the rules JSON
// blob fetched from the ToggleTest backend. The store keeps:
//
//   - The raw rules JSON (passed verbatim to the WASM evaluator).
//   - The ETag from the last successful GET /sdk/rules response (used for
//     conditional requests via If-None-Match).
//   - The version hash broadcast by the SSE "rules_updated" event.
//
// The store is safe for concurrent use by multiple goroutines.

import "sync"

// rulesStore holds the latest rules JSON and associated caching metadata.
// All fields are protected by an RWMutex so reads (which happen on every
// flag evaluation) are cheap and non-blocking relative to each other.
type rulesStore struct {
	// mu protects all mutable state.
	mu sync.RWMutex

	// rulesJSON is the raw JSON byte slice returned by GET /sdk/rules. It
	// is passed as-is to the WASM evaluator without any interpretation on
	// the SDK side.
	rulesJSON []byte

	// etag is the HTTP ETag header value from the most recent successful
	// rules response. It is sent as If-None-Match on subsequent requests
	// so the server can respond with 304 Not Modified when nothing changed.
	etag string

	// version is the content-addressable version hash for the rules. It is
	// set either from the ETag header on fetch or from the SSE
	// "rules_updated" event payload. Comparing versions lets the SDK skip
	// redundant fetches.
	version string
}

// newRulesStore returns an empty, ready-to-use rules store.
func newRulesStore() *rulesStore {
	return &rulesStore{}
}

// Update replaces the cached rules JSON and associated caching metadata
// atomically. It is called after a successful GET /sdk/rules response.
func (s *rulesStore) Update(rulesJSON []byte, etag string, version string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.rulesJSON = rulesJSON
	s.etag = etag
	s.version = version
}

// RulesJSON returns a copy of the cached rules JSON. The copy is important
// because the WASM engine may read the slice concurrently while a background
// goroutine replaces it.
func (s *rulesStore) RulesJSON() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.rulesJSON == nil {
		return nil
	}

	// Return a copy so the caller cannot mutate the stored slice.
	cp := make([]byte, len(s.rulesJSON))
	copy(cp, s.rulesJSON)
	return cp
}

// ETag returns the cached ETag string for use in If-None-Match headers.
func (s *rulesStore) ETag() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.etag
}

// Version returns the current rules version hash.
func (s *rulesStore) Version() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

// HasRules returns true if rules have been loaded at least once.
func (s *rulesStore) HasRules() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rulesJSON != nil
}

// NeedsUpdate returns true when the given version differs from the locally
// cached version, indicating the SDK should re-fetch rules.
func (s *rulesStore) NeedsUpdate(newVersion string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version != newVersion
}
