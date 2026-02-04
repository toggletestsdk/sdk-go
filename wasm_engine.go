package toggletest

// wasm_engine.go implements the WASM-based local evaluation engine using
// wazero (a pure-Go WebAssembly runtime -- no CGo required). The engine
// manages a pool of WASM instances for concurrent evaluation, eliminating
// the single-mutex bottleneck. Each instance has its own linear memory and
// is protected by its own mutex.
//
// The engine loads a .wasm binary fetched from the ToggleTest backend and
// exposes raw WASM exports:
//
// Required:
//
//	tt_alloc(size u32) -> u32          allocate `size` bytes, return ptr
//	tt_dealloc(ptr u32, size u32)      free a previous allocation
//	tt_evaluate(rules_ptr, rules_len,
//	            ctx_ptr, ctx_len u32)
//	            -> u32                 evaluate; returns ptr to result
//
// Optional (fast path -- full evaluation):
//
//	tt_set_rules(rules_ptr, rules_len u32) -> u32
//	     Cache parsed rules. Returns 0=ok, 1=error.
//	tt_evaluate_ctx(ctx_ptr, ctx_len u32) -> u32
//	     Evaluate using cached rules. Same result format as tt_evaluate.
//
// Optional (single-flag evaluation):
//
//	tt_evaluate_single(rules_ptr, rules_len,
//	                   flag_key_ptr, flag_key_len,
//	                   ctx_ptr, ctx_len u32) -> u32
//	     One-shot single-flag eval. Returns ptr to result.
//	tt_evaluate_single_ctx(flag_key_ptr, flag_key_len,
//	                       ctx_ptr, ctx_len u32) -> u32
//	     Cached-rules single-flag eval. Returns ptr to result.
//
// The result pointer points to a block laid out as:
//
//	[4 bytes little-endian u32 = len][len bytes of UTF-8 JSON]

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// wasmEngine manages a pool of WASM instances for concurrent evaluation.
// Instances are selected via atomic round-robin dispatch, so multiple
// goroutines can evaluate in parallel without contending on a single lock.
type wasmEngine struct {
	// runtime is the wazero runtime that owns the compiled module.
	runtime wazero.Runtime

	// instances is the pool of WASM module instances.
	instances []*wasmInstance

	// nextIdx is an atomic counter for round-robin instance dispatch.
	nextIdx uint64
}

// wasmInstance is a single WASM module instance with its own linear memory.
// Each instance is independently mutex-protected so that evaluations across
// different instances can proceed in parallel.
type wasmInstance struct {
	// mu protects this instance -- WASM memory is not goroutine-safe.
	mu sync.Mutex

	// module is the instantiated WASM module with exported functions.
	module api.Module

	// fnAlloc is the exported tt_alloc function.
	fnAlloc api.Function

	// fnDealloc is the exported tt_dealloc function.
	fnDealloc api.Function

	// fnEvaluate is the exported tt_evaluate function.
	fnEvaluate api.Function

	// fnSetRules is the optional tt_set_rules function (may be nil for older WASM binaries).
	fnSetRules api.Function

	// fnEvaluateCtx is the optional tt_evaluate_ctx function (may be nil for older WASM binaries).
	fnEvaluateCtx api.Function

	// fnEvalSingle is the optional tt_evaluate_single function (may be nil for older WASM binaries).
	fnEvalSingle api.Function

	// fnEvalSingleCtx is the optional tt_evaluate_single_ctx function (may be nil for older WASM binaries).
	fnEvalSingleCtx api.Function

	// rulesCached is true when rules have been successfully cached via SetRules.
	rulesCached bool
}

// TODO: Add WASM binary integrity verification (Content-Digest header or SHA-256 checksum)

// newWASMEngine compiles and instantiates a pool of WASM evaluator instances.
// The module is compiled once and then instantiated poolSize times, where
// poolSize is runtime.NumCPU() clamped to [1, 16]. The caller must
// eventually call Close to release wazero resources.
func newWASMEngine(ctx context.Context, wasmBytes []byte) (*wasmEngine, error) {
	// Create a new wazero runtime with the default configuration. Wazero
	// will use an optimising compiler on supported platforms and fall back
	// to an interpreter otherwise -- all in pure Go.
	rt := wazero.NewRuntime(ctx)

	// Compile the module once so we can instantiate it multiple times.
	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		rt.Close(ctx)
		return nil, fmt.Errorf("toggletest: wasm compile: %w", err)
	}

	// Determine pool size: number of CPUs, clamped to [1, 16].
	poolSize := runtime.NumCPU()
	if poolSize < 1 {
		poolSize = 1
	}
	if poolSize > 16 {
		poolSize = 16
	}

	instances := make([]*wasmInstance, 0, poolSize)

	for i := 0; i < poolSize; i++ {
		// Each instance needs a unique name within the runtime.
		mod, err := rt.InstantiateModule(ctx, compiled, wazero.NewModuleConfig().WithName(fmt.Sprintf("eval_%d", i)))
		if err != nil {
			// Clean up any instances we already created, then close the runtime.
			for _, inst := range instances {
				inst.module.Close(ctx)
			}
			rt.Close(ctx)
			return nil, fmt.Errorf("toggletest: wasm instantiate instance %d: %w", i, err)
		}

		// Look up the three required exports. If any is missing the WASM
		// binary is not a valid ToggleTest evaluator.
		fnAlloc := mod.ExportedFunction("tt_alloc")
		fnDealloc := mod.ExportedFunction("tt_dealloc")
		fnEvaluate := mod.ExportedFunction("tt_evaluate")

		if fnAlloc == nil || fnDealloc == nil || fnEvaluate == nil {
			// Clean up everything.
			mod.Close(ctx)
			for _, inst := range instances {
				inst.module.Close(ctx)
			}
			rt.Close(ctx)
			return nil, fmt.Errorf("toggletest: wasm module missing required exports (tt_alloc, tt_dealloc, tt_evaluate)")
		}

		// Look up optional fast-path exports (backward-compatible with older WASM binaries).
		fnSetRules := mod.ExportedFunction("tt_set_rules")
		fnEvaluateCtx := mod.ExportedFunction("tt_evaluate_ctx")

		// Look up optional single-flag evaluation exports.
		fnEvalSingle := mod.ExportedFunction("tt_evaluate_single")
		fnEvalSingleCtx := mod.ExportedFunction("tt_evaluate_single_ctx")

		instances = append(instances, &wasmInstance{
			module:          mod,
			fnAlloc:         fnAlloc,
			fnDealloc:       fnDealloc,
			fnEvaluate:      fnEvaluate,
			fnSetRules:      fnSetRules,
			fnEvaluateCtx:   fnEvaluateCtx,
			fnEvalSingle:    fnEvalSingle,
			fnEvalSingleCtx: fnEvalSingleCtx,
		})
	}

	return &wasmEngine{
		runtime:   rt,
		instances: instances,
	}, nil
}

// getInstance returns the next instance in the pool via atomic round-robin.
func (e *wasmEngine) getInstance() *wasmInstance {
	idx := atomic.AddUint64(&e.nextIdx, 1) - 1
	return e.instances[idx%uint64(len(e.instances))]
}

// SetRules caches the rules payload in ALL WASM instances for fast repeated
// evaluation. Pre-parses JSON, pre-sorts targeting rules by priority, and
// pre-computes the topological evaluation order. Subsequent Evaluate calls
// will use the fast path (context-only parsing).
//
// No-op if the WASM binary does not support the fast-path exports.
// The method is safe for concurrent use.
func (e *wasmEngine) SetRules(ctx context.Context, rulesJSON []byte) error {
	for _, inst := range e.instances {
		if err := inst.setRules(ctx, rulesJSON); err != nil {
			return err
		}
	}
	return nil
}

// Evaluate runs a flag evaluation inside a WASM instance from the pool. If
// rules have been cached via SetRules, uses the fast path (tt_evaluate_ctx)
// which only serialises the context. Otherwise falls back to the one-shot
// path (tt_evaluate) which sends both rules and context.
//
// The method is safe for concurrent use -- each instance has its own mutex,
// and instances are selected via round-robin dispatch.
func (e *wasmEngine) Evaluate(ctx context.Context, rulesJSON []byte, evalCtx EvalContext) (*EvalResult, error) {
	// Serialise the evaluation context to JSON.
	ctxJSON, err := json.Marshal(evalCtx)
	if err != nil {
		return nil, fmt.Errorf("toggletest: marshal eval context: %w", err)
	}

	inst := e.getInstance()
	inst.mu.Lock()
	defer inst.mu.Unlock()

	// Fast path: rules already cached, only send context.
	if inst.rulesCached && inst.fnEvaluateCtx != nil {
		return inst.evaluateCtx(ctx, ctxJSON)
	}

	// One-shot path: send both rules and context.
	return inst.evaluateOneShot(ctx, rulesJSON, ctxJSON)
}

// EvaluateSingle evaluates a single flag by key, using the most efficient
// WASM export available. Falls back to full Evaluate + flag extraction if
// the single-flag exports are not present.
//
// The method is safe for concurrent use.
func (e *wasmEngine) EvaluateSingle(ctx context.Context, rulesJSON []byte, flagKey string, evalCtx EvalContext) (*EvalResult, error) {
	// Serialise the evaluation context to JSON.
	ctxJSON, err := json.Marshal(evalCtx)
	if err != nil {
		return nil, fmt.Errorf("toggletest: marshal eval context: %w", err)
	}

	flagKeyBytes := []byte(flagKey)

	inst := e.getInstance()
	inst.mu.Lock()
	defer inst.mu.Unlock()

	// Fast path: rules cached + single-flag ctx export available.
	if inst.rulesCached && inst.fnEvalSingleCtx != nil {
		return inst.evaluateSingleCtx(ctx, flagKeyBytes, ctxJSON)
	}

	// One-shot single-flag export available.
	if inst.fnEvalSingle != nil {
		return inst.evaluateSingleOneShot(ctx, rulesJSON, flagKeyBytes, ctxJSON)
	}

	// Fallback: full evaluation, then extract the single flag result.
	// Use the fast-path full evaluation if rules are cached.
	var result *EvalResult
	if inst.rulesCached && inst.fnEvaluateCtx != nil {
		result, err = inst.evaluateCtx(ctx, ctxJSON)
	} else {
		result, err = inst.evaluateOneShot(ctx, rulesJSON, ctxJSON)
	}
	if err != nil {
		return nil, err
	}

	// The full evaluation result has the FlagKey field set; if it matches
	// we can return it directly. Otherwise return nil (flag not found).
	if result != nil && result.FlagKey == flagKey {
		return result, nil
	}

	return nil, nil
}

// Close releases all wazero resources (compiled code, memory, etc.).
func (e *wasmEngine) Close(ctx context.Context) error {
	// Close each instance's module first.
	for _, inst := range e.instances {
		inst.mu.Lock()
		inst.module.Close(ctx)
		inst.mu.Unlock()
	}
	// Then close the runtime (frees compiled code, etc.).
	return e.runtime.Close(ctx)
}

// ---------------------------------------------------------------------------
// wasmInstance methods
// ---------------------------------------------------------------------------

// setRules caches the rules payload in this instance's WASM module.
// Safe for concurrent use (acquires the instance mutex).
func (inst *wasmInstance) setRules(ctx context.Context, rulesJSON []byte) error {
	if inst.fnSetRules == nil {
		return nil // Fast path not available, silently skip.
	}

	inst.mu.Lock()
	defer inst.mu.Unlock()

	rulesPtr, err := inst.alloc(ctx, uint32(len(rulesJSON)))
	if err != nil {
		return fmt.Errorf("toggletest: alloc rules for set_rules: %w", err)
	}
	defer inst.dealloc(ctx, rulesPtr, uint32(len(rulesJSON)))

	if !inst.module.Memory().Write(rulesPtr, rulesJSON) {
		return fmt.Errorf("toggletest: failed to write rules to wasm memory")
	}

	results, err := inst.fnSetRules.Call(ctx, uint64(rulesPtr), uint64(len(rulesJSON)))
	if err != nil {
		inst.rulesCached = false
		return fmt.Errorf("toggletest: tt_set_rules call: %w", err)
	}
	if len(results) == 0 || uint32(results[0]) != 0 {
		inst.rulesCached = false
		return fmt.Errorf("toggletest: tt_set_rules failed (parse error)")
	}

	inst.rulesCached = true
	return nil
}

// evaluateCtx is the fast-path evaluation using cached rules.
// Caller must hold inst.mu.
func (inst *wasmInstance) evaluateCtx(ctx context.Context, ctxJSON []byte) (*EvalResult, error) {
	ctxPtr, err := inst.alloc(ctx, uint32(len(ctxJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc context: %w", err)
	}
	defer inst.dealloc(ctx, ctxPtr, uint32(len(ctxJSON)))

	if !inst.module.Memory().Write(ctxPtr, ctxJSON) {
		return nil, fmt.Errorf("toggletest: failed to write context to wasm memory")
	}

	results, err := inst.fnEvaluateCtx.Call(ctx, uint64(ctxPtr), uint64(len(ctxJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: tt_evaluate_ctx call: %w", err)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("toggletest: tt_evaluate_ctx returned no result")
	}

	return inst.readResult(results[0])
}

// evaluateOneShot is the original evaluation path that sends both rules and context.
// Caller must hold inst.mu.
func (inst *wasmInstance) evaluateOneShot(ctx context.Context, rulesJSON, ctxJSON []byte) (*EvalResult, error) {
	// --- Write rules JSON into WASM memory ---
	rulesPtr, err := inst.alloc(ctx, uint32(len(rulesJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc rules: %w", err)
	}
	defer inst.dealloc(ctx, rulesPtr, uint32(len(rulesJSON)))

	if !inst.module.Memory().Write(rulesPtr, rulesJSON) {
		return nil, fmt.Errorf("toggletest: failed to write rules to wasm memory")
	}

	// --- Write context JSON into WASM memory ---
	ctxPtr, err := inst.alloc(ctx, uint32(len(ctxJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc context: %w", err)
	}
	defer inst.dealloc(ctx, ctxPtr, uint32(len(ctxJSON)))

	if !inst.module.Memory().Write(ctxPtr, ctxJSON) {
		return nil, fmt.Errorf("toggletest: failed to write context to wasm memory")
	}

	// --- Call tt_evaluate ---
	results, err := inst.fnEvaluate.Call(ctx,
		uint64(rulesPtr), uint64(len(rulesJSON)),
		uint64(ctxPtr), uint64(len(ctxJSON)),
	)
	if err != nil {
		return nil, fmt.Errorf("toggletest: tt_evaluate call: %w", err)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("toggletest: tt_evaluate returned no result")
	}

	return inst.readResult(results[0])
}

// evaluateSingleCtx evaluates a single flag using cached rules.
// Caller must hold inst.mu.
func (inst *wasmInstance) evaluateSingleCtx(ctx context.Context, flagKeyBytes, ctxJSON []byte) (*EvalResult, error) {
	// --- Write flag key into WASM memory ---
	flagKeyPtr, err := inst.alloc(ctx, uint32(len(flagKeyBytes)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc flag key: %w", err)
	}
	defer inst.dealloc(ctx, flagKeyPtr, uint32(len(flagKeyBytes)))

	if !inst.module.Memory().Write(flagKeyPtr, flagKeyBytes) {
		return nil, fmt.Errorf("toggletest: failed to write flag key to wasm memory")
	}

	// --- Write context JSON into WASM memory ---
	ctxPtr, err := inst.alloc(ctx, uint32(len(ctxJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc context: %w", err)
	}
	defer inst.dealloc(ctx, ctxPtr, uint32(len(ctxJSON)))

	if !inst.module.Memory().Write(ctxPtr, ctxJSON) {
		return nil, fmt.Errorf("toggletest: failed to write context to wasm memory")
	}

	// --- Call tt_evaluate_single_ctx ---
	results, err := inst.fnEvalSingleCtx.Call(ctx,
		uint64(flagKeyPtr), uint64(len(flagKeyBytes)),
		uint64(ctxPtr), uint64(len(ctxJSON)),
	)
	if err != nil {
		return nil, fmt.Errorf("toggletest: tt_evaluate_single_ctx call: %w", err)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("toggletest: tt_evaluate_single_ctx returned no result")
	}

	return inst.readResult(results[0])
}

// evaluateSingleOneShot evaluates a single flag with rules + key + context.
// Caller must hold inst.mu.
func (inst *wasmInstance) evaluateSingleOneShot(ctx context.Context, rulesJSON, flagKeyBytes, ctxJSON []byte) (*EvalResult, error) {
	// --- Write rules JSON into WASM memory ---
	rulesPtr, err := inst.alloc(ctx, uint32(len(rulesJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc rules: %w", err)
	}
	defer inst.dealloc(ctx, rulesPtr, uint32(len(rulesJSON)))

	if !inst.module.Memory().Write(rulesPtr, rulesJSON) {
		return nil, fmt.Errorf("toggletest: failed to write rules to wasm memory")
	}

	// --- Write flag key into WASM memory ---
	flagKeyPtr, err := inst.alloc(ctx, uint32(len(flagKeyBytes)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc flag key: %w", err)
	}
	defer inst.dealloc(ctx, flagKeyPtr, uint32(len(flagKeyBytes)))

	if !inst.module.Memory().Write(flagKeyPtr, flagKeyBytes) {
		return nil, fmt.Errorf("toggletest: failed to write flag key to wasm memory")
	}

	// --- Write context JSON into WASM memory ---
	ctxPtr, err := inst.alloc(ctx, uint32(len(ctxJSON)))
	if err != nil {
		return nil, fmt.Errorf("toggletest: alloc context: %w", err)
	}
	defer inst.dealloc(ctx, ctxPtr, uint32(len(ctxJSON)))

	if !inst.module.Memory().Write(ctxPtr, ctxJSON) {
		return nil, fmt.Errorf("toggletest: failed to write context to wasm memory")
	}

	// --- Call tt_evaluate_single ---
	results, err := inst.fnEvalSingle.Call(ctx,
		uint64(rulesPtr), uint64(len(rulesJSON)),
		uint64(flagKeyPtr), uint64(len(flagKeyBytes)),
		uint64(ctxPtr), uint64(len(ctxJSON)),
	)
	if err != nil {
		return nil, fmt.Errorf("toggletest: tt_evaluate_single call: %w", err)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("toggletest: tt_evaluate_single returned no result")
	}

	return inst.readResult(results[0])
}

// readResult reads and parses the evaluation result from WASM memory.
// The result pointer points to: [4 bytes LE uint32 = payload length][payload bytes].
// Caller must hold inst.mu.
func (inst *wasmInstance) readResult(rawPtr uint64) (*EvalResult, error) {
	resultPtr := uint32(rawPtr)

	// Read the 4-byte length prefix.
	lenBuf, ok := inst.module.Memory().Read(resultPtr, 4)
	if !ok {
		return nil, fmt.Errorf("toggletest: failed to read result length from wasm memory")
	}
	payloadLen := binary.LittleEndian.Uint32(lenBuf)

	const maxResultSize = 10 * 1024 * 1024 // 10MB
	if payloadLen > maxResultSize {
		return nil, fmt.Errorf("toggletest: WASM result size %d exceeds maximum %d", payloadLen, maxResultSize)
	}

	// Read the JSON payload.
	payload, ok := inst.module.Memory().Read(resultPtr+4, payloadLen)
	if !ok {
		return nil, fmt.Errorf("toggletest: failed to read result payload from wasm memory")
	}

	// Free the result buffer that the WASM module allocated.
	// Total allocation is 4 (length prefix) + payloadLen.
	// Use a background context since this is just cleanup.
	inst.dealloc(context.Background(), resultPtr, 4+payloadLen)

	// Deserialise the JSON into an EvalResult.
	var result EvalResult
	if err := json.Unmarshal(payload, &result); err != nil {
		return nil, fmt.Errorf("toggletest: unmarshal eval result: %w", err)
	}

	return &result, nil
}

// alloc calls the exported tt_alloc(size) function and returns the pointer
// to the allocated block inside WASM linear memory.
// Caller must hold inst.mu.
func (inst *wasmInstance) alloc(ctx context.Context, size uint32) (uint32, error) {
	results, err := inst.fnAlloc.Call(ctx, uint64(size))
	if err != nil {
		return 0, err
	}
	if len(results) == 0 {
		return 0, fmt.Errorf("tt_alloc returned no value")
	}
	return uint32(results[0]), nil
}

// dealloc calls the exported tt_dealloc(ptr, size) function to free a
// previously allocated block. Errors are silently ignored because there is
// nothing the caller can meaningfully do if deallocation fails.
// Caller must hold inst.mu.
func (inst *wasmInstance) dealloc(ctx context.Context, ptr, size uint32) {
	// Best-effort -- ignore errors.
	_, _ = inst.fnDealloc.Call(ctx, uint64(ptr), uint64(size))
}
