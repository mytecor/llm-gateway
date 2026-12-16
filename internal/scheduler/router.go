package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/mytecor/llm-gateway/internal/model"
	"github.com/mytecor/llm-gateway/internal/policy"
	"github.com/mytecor/llm-gateway/internal/subsystem"
	"github.com/mytecor/llm-gateway/internal/telemetry"
)

type Runner struct {
	plan     policy.RuntimePlan
	catalog  *subsystem.Catalog
	executor model.Executor
	logger   *slog.Logger
	now      func() time.Time
	sleep    func(context.Context, time.Duration) error
	mu       sync.Mutex
	// cooling maps a (provider, native model) pair to the absolute deadline
	// until which that pair is excluded from candidate pools. The window is
	// lazy: no timer rearms it, entries are checked at request time and an
	// expired entry is dropped on the pair's next success.
	cooling      map[cooldownKey]time.Time
	retryAfter   map[cooldownKey]time.Time
	halfOpen     map[cooldownKey]*halfOpenState
	probeSeq     uint64
	authStreaks  map[string]int
	failStreaks  map[cooldownKey]int
	consecFails  map[cooldownKey]int
	leases       *subsystem.LeaseStore
	scores       *subsystem.ScoreStore
	hedgeLatency *subsystem.HedgeLatencyStore
	capacity     *subsystem.ProviderCapacity
	affinity     *subsystem.AffinityStore
	metrics      *telemetry.Metrics
	admission    *subsystem.AdmissionController
	ownsAffinity bool
}

// cooldownKey identifies the unit of provider failure isolation: one native
// model served by one provider. A provider that serves several logical models
// keeps serving the healthy ones while a broken mapping cools down alone.
type cooldownKey struct {
	provider string
	model    string
}

// Dependencies are owned by the application composition root. Defaults in New
// are in-memory and make isolated runners straightforward to construct.
type Dependencies struct {
	Catalog      *subsystem.Catalog
	Executor     model.Executor
	Logger       *slog.Logger
	Metrics      *telemetry.Metrics
	Capacity     *subsystem.ProviderCapacity
	Scores       *subsystem.ScoreStore
	HedgeLatency *subsystem.HedgeLatencyStore
	Leases       *subsystem.LeaseStore
	Affinity     *subsystem.AffinityStore
	Admission    *subsystem.AdmissionController
}

func NewRunner(plan policy.RuntimePlan, catalog *subsystem.Catalog, executor model.Executor) *Runner {
	return New(plan, Dependencies{Catalog: catalog, Executor: executor})
}

func NewRunnerMetrics(plan policy.RuntimePlan, catalog *subsystem.Catalog, executor model.Executor, metrics *telemetry.Metrics) *Runner {
	return New(plan, Dependencies{Catalog: catalog, Executor: executor, Metrics: metrics})
}

func New(plan policy.RuntimePlan, deps Dependencies) *Runner {
	if deps.Logger == nil {
		deps.Logger = telemetry.NewGatewayLogger("silent")
	}
	if deps.Metrics == nil {
		deps.Metrics = telemetry.NewMetrics()
	}
	if deps.Capacity == nil {
		deps.Capacity = subsystem.NewProviderCapacity(deps.Metrics)
	}
	if deps.Scores == nil {
		deps.Scores = subsystem.NewScoreStoreWithOptions(time.Now, deps.Capacity, subsystem.ScoreStoreOptions{MaxWindow: plan.MaxBalanceWindow()})
	}
	if deps.HedgeLatency == nil {
		deps.HedgeLatency = subsystem.NewHedgeLatencyStore(time.Now, deps.Metrics)
	}
	if deps.Leases == nil {
		deps.Leases = subsystem.NewLeaseStore(time.Now)
	}
	ownsAffinity := deps.Affinity == nil
	if deps.Affinity == nil {
		deps.Affinity = subsystem.NewAffinityStore(time.Now, "", nil)
	}
	if deps.Admission == nil {
		deps.Admission = subsystem.NewAdmissionController(deps.Metrics, time.Now)
	}
	runner := &Runner{
		plan: plan, catalog: deps.Catalog, executor: deps.Executor, logger: deps.Logger,
		now: time.Now, sleep: sleepContext, cooling: make(map[cooldownKey]time.Time),
		retryAfter: make(map[cooldownKey]time.Time), halfOpen: make(map[cooldownKey]*halfOpenState),
		authStreaks: make(map[string]int), failStreaks: make(map[cooldownKey]int),
		consecFails: make(map[cooldownKey]int),
		metrics:     deps.Metrics, capacity: deps.Capacity, scores: deps.Scores,
		hedgeLatency: deps.HedgeLatency,
		leases:       deps.Leases, affinity: deps.Affinity, admission: deps.Admission, ownsAffinity: ownsAffinity,
	}
	if registry, ok := deps.Executor.(interface {
		UseCatalog(model.ProviderModelLister)
	}); ok {
		registry.UseCatalog(deps.Catalog)
	}
	for id, p := range plan.Providers {
		if p.MaxConcurrent > 0 {
			runner.capacity.SetLimit(id, p.MaxConcurrent)
		} else {
			runner.metrics.ObserveProviderCapacity(id, runner.capacity.Limit(id))
		}
		runner.metrics.ObserveProviderEWMATTFT(id, time.Duration(runner.scores.LatencyOf(id)*float64(time.Second)))
	}
	return runner
}

// telemetry.Metrics exposes the runner's metric registry so the server can mount the
// /metrics endpoint and record request-level observations.
func (r *Runner) Metrics() *telemetry.Metrics {
	return r.metrics
}

// Affinity exposes the runner's affinity store.
func (r *Runner) Affinity() *subsystem.AffinityStore {
	return r.affinity
}

// Logger exposes the runner's logger.
func (r *Runner) Logger() *slog.Logger {
	return r.logger
}

// SetLogger sets the runner's logger.
func (r *Runner) SetLogger(logger *slog.Logger) {
	r.logger = logger
}

// Scores exposes the runner's score store.
func (r *Runner) Scores() *subsystem.ScoreStore {
	return r.scores
}

// AvailableTargets exposes the cooling-filtered targets.
func (r *Runner) AvailableTargets(targets []model.Target) []model.Target {
	return r.availableTargets(targets)
}

// observeBranch records the branch attempt counter (the empty error_type labels
// a success). The in-flight gauge slot is released by the branch's own defer in
// runBranch (scheduler.go), so every launched branch returns it exactly once on
// every exit path — including when a racing sibling wins and the main loop
// returns before draining this branch's result.
func (r *Runner) observeBranch(res *branchResult) {
	errorType := ""
	if res.err != nil {
		errorType = string(res.err.Class)
	}
	r.metrics.ObserveAttempt(res.provider, res.model, errorType)
}

// observeBranchCancelled records a cancelled branch (client cancel, loser
// cancel, route deadline) without updating health. The in-flight gauge slot is
// released by the branch's own defer in runBranch, not here.
func (r *Runner) observeBranchCancelled(res *branchResult) {
	r.metrics.ObserveAttempt(res.provider, res.model, "cancelled")
}

// RecordStreamFailure feeds a mid-stream (post-selection) failure of the
// winning stream back into the same health machinery that pre-selection branch
// failures use. The scheduler has already returned by the time the winner's
// stream breaks, so without this call the provider would keep a clean health
// record no matter how often it breaks streams mid-flight. Cancelled streams
// are health-neutral, exactly like cancelled branches. The lease (if enabled)
// is released per the entry route's ReleaseOn policy, and both the branch
// attempt counter and the dedicated stream-break counter are observed.
func (r *Runner) RecordStreamFailure(ctx context.Context, logical, provider, nativeModel string, callErr *model.CallError) {
	if callErr == nil || callErr.Class == model.ErrorCancelled || provider == "" {
		return
	}
	r.record(ctx, provider, nativeModel, callErr)
	if entry, ok := r.plan.Models[logical]; ok {
		r.observeLeaseFailure(logical, entry, provider, callErr)
	}
	r.scores.ObserveMode(provider, true, callErr, 0)
	r.capacity.ObserveOutcome(provider, callErr)
	r.metrics.ObserveAttempt(provider, nativeModel, string(callErr.Class))
	r.metrics.ObserveStreamBreak(provider, nativeModel, string(callErr.Class))
	telemetry.LogEvent(ctx, r.logger, slog.LevelWarn, "llm_stream_break",
		"provider", provider,
		"native_model", nativeModel,
		"error_type", string(callErr.Class),
		"status_code", model.CallErrorStatus(callErr),
	)
}

// RecordStructuredFailure feeds structured completeness or validation failures
// back into mode-aware provider scoring without putting aggregators into hard
// cooldown, so expected-ttft and health budgets steer traffic toward peers
// returning complete schema-valid responses.
func (r *Runner) RecordStructuredFailure(ctx context.Context, logical, provider, nativeModel string, stream bool, code string) {
	if provider == "" {
		return
	}
	callErr := &model.CallError{
		Class:  model.ErrorUpstream,
		Status: 502,
		Code:   code,
		Scope:  model.FailureScopeProvider,
	}
	r.scores.ObserveMode(provider, stream, callErr, 0)
	r.metrics.ObserveAttempt(provider, nativeModel, code)
	telemetry.LogEvent(ctx, r.logger, slog.LevelWarn, "llm_structured_failure",
		"logical_model", logical,
		"provider", provider,
		"native_model", nativeModel,
		"stream", stream,
		"error_code", code,
	)
}

// streamRetryable reports whether a fresh client request carrying the same
// failure would activate an explicit transition of the logical model's entry
// route (retry or fallback, gated by their own error filters). With no
// explicit transition configured it falls back to the shared retryable class
// set. The gateway itself never retries after the winner's first meaningful
// event (the SSE prelude is already flushed); this flag is emitted in the SSE
// error payload so a retry-capable client can decide on typed data instead of
// matching the message text.
func (r *Runner) StreamRetryable(logical string, callErr *model.CallError) bool {
	if callErr != nil && callErr.Replay == model.ReplayUnknown {
		return false
	}
	if route, ok := r.plan.Models[logical]; ok && route.Stateful {
		return false
	}
	if callErr == nil {
		return false
	}
	entry, ok := r.plan.Models[logical]
	if !ok {
		return policy.AllRetryableClasses()[callErr.Class]
	}
	hasTransition := false
	if entry.Retry.Attempts > 0 && entry.RetryTarget != nil {
		if entry.RetryTarget.Applicable(callErr, 0) {
			return true
		}
		hasTransition = true
	}
	if entry.FallbackTarget != nil {
		if entry.FallbackTarget.Applicable(callErr, 0) {
			return true
		}
		hasTransition = true
	}
	if hasTransition {
		// The entry route owns explicit transitions: their error filters are
		// authoritative, and an excluded class must not be advertised as
		// retryable.
		return false
	}
	return policy.AllRetryableClasses()[callErr.Class]
}

// Close shuts down the runner's persistent state: the affinity store flushes
// any recent mappings so a graceful restart does not lose them.
func (r *Runner) Close() error {
	if r.ownsAffinity && r.affinity != nil {
		return r.affinity.Close()
	}
	return nil
}

func (r *Runner) admit(ctx context.Context, logical string, runtime *routeRuntime, try bool) (func(), *model.CallError) {
	if r.admission == nil || r.plan.Models == nil {
		return func() {}, nil
	}
	entry, ok := r.plan.Models[logical]
	if !ok {
		return func() {}, nil
	}
	adm := entry.Admission
	if adm.Dynamic {
		dynamicCap := r.dynamicRouteCapacity(entry)
		if adm.MaxInFlight > 0 && adm.MaxInFlight < dynamicCap {
			dynamicCap = adm.MaxInFlight
		}
		adm.MaxInFlight = dynamicCap
	}
	deadline := time.Time{}
	if runtime != nil {
		deadline = runtime.deadline
	}
	if try {
		return r.admission.TryAdmit(ctx, entry.Name, adm)
	}
	return r.admission.Admit(ctx, entry.Name, adm, deadline)
}

func (r *Runner) dynamicRouteCapacity(entry *policy.CompiledRoute) int {
	if entry == nil || len(entry.Pool) == 0 {
		return 1
	}
	r.mu.Lock()
	now := r.now()
	seen := make(map[string]struct{}, len(entry.Pool))
	var candidates []string
	for _, target := range entry.Pool {
		if _, ok := seen[target.Provider]; ok {
			continue
		}
		seen[target.Provider] = struct{}{}
		if !r.coolingLocked(target.Provider, target.Model, now) {
			candidates = append(candidates, target.Provider)
		}
	}
	r.mu.Unlock()

	healthyTotal := 0
	allNonCoolingTotal := 0
	for _, provider := range candidates {
		limit := r.capacity.Limit(provider)
		allNonCoolingTotal += limit
		if entry.Balance.Enabled && entry.Balance.ErrorBudget > 0 && !r.scores.Healthy(provider, entry.Balance.Window, entry.Balance.ErrorBudget) {
			continue
		}
		healthyTotal += limit
	}
	if healthyTotal > 0 {
		return healthyTotal
	}
	if allNonCoolingTotal > 0 {
		return allNonCoolingTotal
	}
	return 1
}

// RouteCapacity returns the current effective concurrency limit for a logical
// model route, or 0 when admission is unbounded or the route is unknown.
func (r *Runner) RouteCapacity(logical string) int {
	if r.plan.Models == nil {
		return 0
	}
	entry, ok := r.plan.Models[logical]
	if !ok {
		return 0
	}
	adm := entry.Admission
	if adm.Dynamic {
		cap := r.dynamicRouteCapacity(entry)
		if adm.MaxInFlight > 0 && adm.MaxInFlight < cap {
			cap = adm.MaxInFlight
		}
		return cap
	}
	return adm.MaxInFlight
}

// BatchCapacity returns the effective concurrency limit for background batch
// execution on a logical model route, using dynamic provider capacity even
// when online admission is unbounded.
func (r *Runner) BatchCapacity(logical string) int {
	if r.plan.Models == nil {
		return 0
	}
	entry, ok := r.plan.Models[logical]
	if !ok {
		return 0
	}
	cap := r.dynamicRouteCapacity(entry)
	adm := entry.Admission
	if adm.MaxInFlight > 0 {
		if adm.Dynamic {
			cap = min(cap, adm.MaxInFlight)
		} else {
			cap = adm.MaxInFlight
		}
	}
	if adm.ReserveInteractive > 0 && cap > adm.ReserveInteractive {
		cap -= adm.ReserveInteractive
	}
	return max(cap, 1)
}

// Run executes the bounded non-streaming route graph and returns the winner
// body.
func (r *Runner) Run(ctx context.Context, logical string, request model.ExecuteRequest) ([]byte, *model.CallError) {
	outcome, err := r.RunWithResult(ctx, logical, request)
	if err != nil {
		return nil, err
	}
	return outcome.Body, nil
}

// RunWithResult executes the non-streaming route graph and also reports the
// winning provider, needed for lease and affinity bookkeeping.
func (r *Runner) RunWithResult(ctx context.Context, logical string, request model.ExecuteRequest) (*model.RunOutcome, *model.CallError) {
	outcome, err := r.RunGeneration(ctx, logical, request)
	if err != nil {
		return nil, err
	}
	return outcome, nil
}

// RunGeneration executes one complete non-stream route graph and preserves
// attempt metadata even on failure, without observing a client completion.
func (r *Runner) RunGeneration(ctx context.Context, logical string, request model.ExecuteRequest) (*model.RunOutcome, *model.CallError) {
	return r.runGeneration(ctx, logical, request, nil, nil)
}

const minBackgroundRouteTimeout = 5 * time.Minute

func effectiveRouteTimeout(ctx context.Context, routeTimeout time.Duration) time.Duration {
	if model.RequestPriority(ctx) == model.PriorityBackground &&
		routeTimeout > 0 && routeTimeout < minBackgroundRouteTimeout {
		return minBackgroundRouteTimeout
	}
	return routeTimeout
}

// EffectiveRouteTimeout returns the route timeout adjusted for request priority.
func (r *Runner) EffectiveRouteTimeout(ctx context.Context, logical string) time.Duration {
	entry := r.plan.Models[logical]
	if entry == nil {
		return 0
	}
	return effectiveRouteTimeout(ctx, entry.RouteTimeout)
}

func (r *Runner) runGeneration(ctx context.Context, logical string, request model.ExecuteRequest, budget *RequestBudget, exclude map[string]bool) (*model.RunOutcome, *model.CallError) {
	entry, ok := r.plan.Models[logical]
	if !ok {
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 404, Scope: model.FailureScopeRequest}
	}
	if !r.hasCompatibleRoute(entry, request, make(map[*policy.CompiledRoute]bool)) {
		return nil, noCompatibleProvider()
	}
	runtime := newRouteRuntimeWithExclude(entry, budget, exclude)
	if budget == nil {
		if timeout := effectiveRouteTimeout(ctx, entry.RouteTimeout); timeout > entry.RouteTimeout {
			deadline := r.now().Add(timeout)
			runtime.deadline = deadline
			runtime.budget.deadline = deadline
		}
	}
	release, admitErr := r.admit(ctx, logical, runtime, request.Serial && runtime.budget.calls == 0)
	if admitErr != nil {
		return nil, admitErr
	}
	defer release()
	startRoute := r.firstActiveRoute(entry, runtime.exclude, runtime.budget)
	outcome := r.executeRoute(ctx, logical, startRoute, request, false, runtime)
	ttft := time.Duration(0)
	if outcome.ttft > 0 {
		ttft = outcome.ttft
	}
	usage, hasUsage := model.ExtractUsageFull(outcome.body)
	return &model.RunOutcome{Body: outcome.body, Provider: outcome.provider, Model: outcome.model, Attempts: outcome.attempts, TTFT: ttft, Usage: usage, HasUsage: hasUsage}, outcome.err
}

// executeRoute uses one bounded transition engine for retry and fallback.
// Destination filters, request budgets and replay safety apply to every edge.
func (r *Runner) executeRoute(ctx context.Context, logical string, route *policy.CompiledRoute, request model.ExecuteRequest, streamMode bool, runtime *routeRuntime) *routeOutcome {
	outcome := r.raceRoute(ctx, logical, route, request, streamMode, runtime)
	if terminalOutcome(outcome) || outcome.empty {
		return outcome
	}
	original := outcome.err
	var transitions []routeTransition
	if route.Retry.Attempts > 0 {
		target := route.RetryTarget
		if route.Retry.Internal {
			target = route
		}
		if target != nil {
			transitions = append(transitions, routeTransition{kind: "retry", target: target, attempts: route.Retry.Attempts, backoff: route.Retry.Backoff, internal: route.Retry.Internal})
		}
	}
	if route.FallbackTarget != nil {
		transitions = append(transitions, routeTransition{kind: "fallback", target: route.FallbackTarget, attempts: 1})
	}
	for _, transition := range transitions {
		if outcome.fallbackOnly && transition.kind == "retry" {
			continue
		}
		outcome = r.followTransition(ctx, logical, route, transition, request, streamMode, runtime, outcome, original)
		if terminalOutcome(outcome) {
			return outcome
		}
	}
	return outcome
}

// buildPool produces the runtime candidate pool of a route for the request. A
// known affinity mapping narrows the route to the pinned provider for the
// whole request graph; an unknown state identifier is ignored (on_missing =
// "ignore"). The unused-provider routing policy excludes providers already
// used by this request graph; cooling (provider, model) pairs are skipped with
// fail-open so the route is never artificially idle. Exact catalog validation
// happens at branch execution, so a missing native produces a model_not_found failure
// that can activate the configured fallback.
func (r *Runner) buildPool(logical string, route *policy.CompiledRoute, request model.ExecuteRequest, runtime *routeRuntime) ([]model.Target, bool, *model.CallError) {
	if route.Affinity.Enabled && request.Kind == model.RequestResponses {
		if id := subsystem.RequestAffinityID(request.Body, request.Kind, route.Affinity.Sources); id != "" {
			if provider, ok := r.affinity.Lookup(id); ok {
				if _, exists := r.plan.Providers[provider]; !exists {
					// A mapping can outlive a configuration change that removes
					// or renames its provider. Only that structural case is
					// treated as missing affinity; runtime resolution failures
					// stay fail-closed.
					r.affinity.Forget(id)
				} else {
					for _, target := range route.Pool {
						if target.Provider == provider {
							if len(r.compatiblePool([]model.Target{target}, request)) == 0 {
								return nil, true, noCompatibleProvider()
							}
							return []model.Target{target}, true, nil
						}
					}
					// The pinned provider is not a member of the compiled pool:
					// treat the mapping as stale and forget it (same structural
					// boundary).
					r.affinity.Forget(id)
				}
			}
		}
	}
	pool, callErr := r.buildDynamicPool(route, request, runtime)
	if callErr != nil {
		return nil, false, callErr
	}
	return pool, false, nil
}

// buildDynamicPool applies the route's own runtime selection: the
// unused-provider policy (explicit routing policy, not a hidden retry
// property) and the cooling fail-open. An all-used pool returns empty with no
// error, so the caller can report the route as not applicable.
func (r *Runner) buildDynamicPool(route *policy.CompiledRoute, request model.ExecuteRequest, runtime *routeRuntime) ([]model.Target, *model.CallError) {
	pool := r.compatiblePool(route.Pool, request)
	if len(pool) == 0 {
		return nil, noCompatibleProvider()
	}
	if route.ProviderUnused {
		filtered := make([]model.Target, 0, len(pool))
		for _, target := range pool {
			if !runtime.used[target.Provider] {
				filtered = append(filtered, target)
			}
		}
		if len(filtered) == 0 {
			return nil, nil
		}
		pool = filtered
	}
	// The continuation exclusion set is provider-independent: a takeover
	// re-dispatch must never re-hit an upstream that already failed a previous
	// round of the same request, even when the route does not carry the unused
	// policy. Empty for fresh requests, so the normal path is untouched.
	if len(runtime.exclude) > 0 || len(runtime.excludeTargets) > 0 || (runtime.budget != nil && runtime.budget.maxCallsPerProvider > 0) {
		filtered := make([]model.Target, 0, len(pool))
		for _, target := range pool {
			if runtime.exclude[target.Provider] {
				continue
			}
			if runtime.excludeTargets[targetKey{provider: target.Provider, model: target.Model}] {
				continue
			}
			if runtime.budget != nil && runtime.budget.maxCallsPerProvider > 0 && runtime.budget.perProvider[target.Provider] >= runtime.budget.maxCallsPerProvider {
				continue
			}
			filtered = append(filtered, target)
		}
		if len(filtered) == 0 {
			return nil, nil
		}
		pool = filtered
	}
	pool, retryErr := r.respectRetryAfter(pool)
	if retryErr != nil {
		return nil, retryErr
	}
	return r.availableFromPool(pool, runtime.strictAvailability), nil
}

// availableFromPool filters the pool against cooling (provider, model) pairs.
// A non-strict pool fails open with the full pool when every target is
// cooling, so a route is never artificially idle because one provider cools.
// A strict pool (a continuation with the cached-exclusion strictAvailability
// policy) does NOT fail open: when everything is cooling, it returns no
// targets, so the continuation never re-races a still-cooling provider that
// just broke. The caller then decides (chain-retry budget, terminal error)
// instead of burning the re-dispatch on known-dead carriers.
func (r *Runner) availableFromPool(pool []model.Target, strict bool) []model.Target {
	pool, _ = r.respectRetryAfter(pool)
	available := r.availableTargets(pool)
	if len(available) == 0 && !strict {
		return append([]model.Target(nil), pool...)
	}
	return available
}

// buildHedgeBatch derives the hedge target route's runtime pool (the full
// ordered selection, not yet capped): the hedge target's unused routing policy
// and race count are applied at launch time, because the request's used set
// grows while the source route races. Here only cooling (honoring
// strictAvailability) and the lease promotion are applied.
func (r *Runner) buildHedgeBatch(logical string, target *policy.CompiledRoute, request model.ExecuteRequest, runtime *routeRuntime) []model.Target {
	pool := r.availableFromPool(r.compatiblePool(target.Pool, request), runtime.strictAvailability)
	if len(pool) == 0 {
		return nil
	}
	return r.applyLease(logical, target, pool)
}

// applyLease promotes the current lease holder to the top of the ranking.
func (r *Runner) applyLease(logical string, route *policy.CompiledRoute, pool []model.Target) []model.Target {
	if !route.Lease.Enabled {
		return pool
	}
	holder, ok := r.leases.Holder(logical)
	if !ok {
		return pool
	}
	return subsystem.PromoteFront(pool, holder)
}

// applyBalance performs the runtime provider selection of the balance action:
// it promotes the balanced choice to the front of the pool for this request.
// Balance and lease are mutually exclusive per route (checked at compile
// stage), so it never runs on a route that also has a lease. Static weights
// default to equal (1): provider priority does not feed the runtime choice —
// f7-13 showed priority-weighted selection concentrates on one provider —
// it only shapes the compile-time pool order.
func (r *Runner) applyBalance(route string, routeConfig *policy.CompiledRoute, pool []model.Target, stream bool) []model.Target {
	// The health snapshot is recorded whether or not the pool is large enough
	// for the balance action to reorder it: the pool state is observable even
	// for a single-provider balance route.
	if routeConfig.Balance.Enabled {
		r.observeBalanceHealth(routeConfig, pool, stream)
	}
	if !routeConfig.Balance.Enabled || len(pool) < 2 {
		return pool
	}
	selected := r.scores.SelectForMode(route, pool, routeConfig.Balance, stream)
	// The balanced choice is the front of the returned order; record it so the
	// cursor movement is observable.
	if len(selected) > 0 {
		r.metrics.ObserveBalanceSelection(route, selected[0].Provider)
	}
	return selected
}

// observeBalanceHealth snapshots the current balance health of every pool
// member under the route's policy. It must not be confused with the
// request-level outcome: it describes the provider pool state, not the final
// winner.
func (r *Runner) observeBalanceHealth(routeConfig *policy.CompiledRoute, pool []model.Target, stream bool) {
	for _, target := range pool {
		health := r.scores.HealthForMode(target.Provider, stream, routeConfig.Balance.Window, routeConfig.Balance.ErrorBudget)
		r.metrics.ObserveBalanceHealth(target.Provider, health)
	}
}

// validateTarget checks the explicit native model of a target against the
// provider's last-known-good catalog snapshot before dispatch:
//   - snapshot available, native present: valid;
//   - snapshot available, native absent: model_not_found (may activate fallback);
//   - implicit catalog not yet available: optimistic call of the configured ID;
//   - explicit catalog unavailable without a snapshot: fail closed.
func (r *Runner) validateTarget(target model.Target) *model.CallError {
	return r.catalog.Validate(target.Provider, target.Model)
}

// availableTargets filters the pool against cooling (provider, native model)
// pairs. The cooling map is consulted lazily at request time — no timer rearms
// it — so an expired window is simply no longer filtered out. An empty Model
// (callers without a native mapping) matches any cooling entry for the
// provider, the conservative direction for an unkeyed lookup.
func (r *Runner) availableTargets(targets []model.Target) []model.Target {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	r.promoteExpiredCoolingLocked(now)
	available := make([]model.Target, 0, len(targets))
	for _, target := range targets {
		if !r.unavailableLocked(target.Provider, target.Model, now) {
			available = append(available, target)
		}
	}
	return available
}

// coolingLocked reports whether the (provider, model) pair is cooling at now.
// The caller must hold r.mu. An empty model matches any cooling entry for the
// provider (conservative for callers without a native mapping).
func (r *Runner) coolingLocked(providerID, model string, now time.Time) bool {
	for key, until := range r.cooling {
		if key.provider != providerID {
			continue
		}
		if key.model == "" || model == "" || key.model == model {
			if now.Before(until) {
				return true
			}
		}
	}
	return false
}

func (r *Runner) record(ctx context.Context, providerID, nativeModel string, callErr *model.CallError) {
	key := cooldownKey{provider: providerID, model: nativeModel}
	providerKey := cooldownKey{provider: providerID, model: ""}
	before := r.cooldownUntil(providerID, nativeModel)
	var recentTotal, recentFailures uint64
	if callErr != nil && r.scores != nil {
		recentTotal, recentFailures = r.scores.WindowCounts(providerID, 2*time.Minute)
	}
	r.mu.Lock()
	newUntil := time.Time{}
	var cooldown time.Duration
	wasHalfOpen := false
	halfOpenDomain := "inference"
	if st := r.halfOpen[providerKey]; st != nil {
		wasHalfOpen = true
		halfOpenDomain = st.domain
	} else if st := r.halfOpen[key]; st != nil {
		wasHalfOpen = true
		halfOpenDomain = st.domain
	}
	domain := failureDomain(callErr)
	if callErr == nil {
		delete(r.cooling, key)
		delete(r.retryAfter, key)
		delete(r.cooling, providerKey)
		delete(r.halfOpen, key)
		delete(r.halfOpen, providerKey)
		delete(r.authStreaks, providerID)
		delete(r.failStreaks, key)
		delete(r.failStreaks, providerKey)
		delete(r.consecFails, key)
	} else if policy.AllRetryableClasses()[callErr.Class] {
		delete(r.halfOpen, key)
		delete(r.halfOpen, providerKey)
		consec := r.consecFails[key] + 1
		r.consecFails[key] = consec
		// A single isolated transient error on a proven-healthy provider (5+ recent
		// observations with <25% error rate) does not black out the whole provider
		// for cooldown; AIMD capacity and balance scoring absorb it softly.
		// Auth/billing errors, explicit Retry-After, failed half-open probes, and
		// consecutive or elevated failures always enter cooldown immediately.
		isolatedHealthy := !wasHalfOpen &&
			!isAuthBillingStatus(callErr.Status) &&
			callErr.RetryAfter == 0 &&
			consec < 2 &&
			recentTotal >= 5 &&
			float64(recentFailures)/float64(recentTotal) < 0.25
		if !isolatedHealthy {
			cooldown = max(r.plan.Providers[providerID].Cooldown, callErr.RetryAfter)
			if wasHalfOpen && cooldown > 0 {
				streak := r.failStreaks[key] + 1
				r.failStreaks[key] = streak
				expCooldown := cooldown << min(streak, 4)
				if expCooldown > 5*time.Minute {
					expCooldown = 5 * time.Minute
				}
				if cooldown < expCooldown {
					cooldown = expCooldown
				}
			} else if !wasHalfOpen {
				delete(r.failStreaks, key)
			}
			// Auth/billing failures (401/402/403) affect the entire provider across models
			// and back off exponentially (10m -> 20m -> 40m -> ... -> 6h) so dead keys
			// or empty balances stop poisoning live requests every 10 minutes.
			if isAuthBillingStatus(callErr.Status) {
				const (
					authBillingCooldown    = 10 * time.Minute
					maxAuthBillingCooldown = 6 * time.Hour
				)
				streak := r.authStreaks[providerID] + 1
				r.authStreaks[providerID] = streak
				shift := min(streak-1, 6)
				expCooldown := authBillingCooldown << shift
				if expCooldown > maxAuthBillingCooldown {
					expCooldown = maxAuthBillingCooldown
				}
				if cooldown < expCooldown {
					cooldown = expCooldown
				}
				key = providerKey
			}
			if callErr.RetryAfter > 0 {
				r.retryAfter[key] = r.now().Add(callErr.RetryAfter)
			}
			newUntil = r.now().Add(cooldown)
			r.cooling[key] = newUntil
		}
	}
	r.mu.Unlock()
	if wasHalfOpen {
		if callErr == nil {
			r.metrics.ObserveHalfOpenProbe(providerID, halfOpenDomain, "recovered")
			telemetry.LogEvent(ctx, r.logger, slog.LevelInfo, "half_open_recovered",
				"provider", providerID,
				"native_model", nativeModel,
			)
		} else if policy.AllRetryableClasses()[callErr.Class] {
			r.metrics.ObserveHalfOpenProbe(providerID, halfOpenDomain, "failed")
		}
	}
	// Snapshot the cooldown gauge on every cooldown-state transition the
	// request produced: enter, extend and clear. The gauge carries the absolute
	// deadline; a panel computes the remaining window at scrape time with
	// deadline − time(), so the value decays truthfully between snapshots and
	// a stale deadline never outlives its window. A cleared window drops the
	// series.
	if newUntil.IsZero() {
		if before.IsZero() {
			return
		}
		r.metrics.ObserveCooldownUntil(providerID, nativeModel, time.Time{})
		return
	}
	r.metrics.ObserveCooldownUntil(providerID, nativeModel, newUntil)
	// Emit cooldown_put only when the provider actually enters the cooling
	// window (was not cooling, now is); re-extending an active window is not a
	// new event worth a line.
	if !before.IsZero() || newUntil.IsZero() {
		return
	}
	telemetry.LogEvent(ctx, r.logger, slog.LevelWarn, "cooldown_put",
		"provider", providerID,
		"native_model", nativeModel,
		"domain", domain,
		"half_open_failed", wasHalfOpen,
		"error_type", string(callErr.Class),
		"cooldown_ms", int64(cooldown.Milliseconds()),
	)
}

// cooldownUntil reports the current cooling deadline of a (provider, model)
// pair (zero when not cooling), read under the runner lock.
func (r *Runner) cooldownUntil(providerID, nativeModel string) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if until := r.cooling[cooldownKey{provider: providerID, model: nativeModel}]; !until.IsZero() {
		return until
	}
	return r.cooling[cooldownKey{provider: providerID, model: ""}]
}

// observeLeaseFailure releases the model lease when its holder fails with a
// configured hard-failure class. Cancelled losers never reach this method.
func (r *Runner) observeLeaseFailure(logical string, route *policy.CompiledRoute, provider string, callErr *model.CallError) {
	if !route.Lease.Enabled || callErr == nil || callErr.Class == model.ErrorCancelled {
		return
	}
	if route.Lease.ReleaseOn[callErr.Class] {
		r.leases.ReleaseIfHolder(logical, provider)
	}
}

// observeLeaseWinner renews or acquires the lease for the winner and accounts
// its start-to-meaningful time for the consecutive slow-start counter.
func (r *Runner) observeLeaseWinner(logical string, route *policy.CompiledRoute, provider string, res *branchResult) {
	if !route.Lease.Enabled {
		return
	}
	if route.Lease.RenewOnSuccess || !r.leases.Exists(logical) {
		r.leases.Renew(logical, provider, route.Lease.Duration)
	}
	if route.Lease.ReleaseAfterSlowStarts > 0 && route.Lease.SlowStart > 0 {
		if res.finished.Sub(res.started) > route.Lease.SlowStart {
			r.leases.ObserveSlowStart(logical, provider, route.Lease.ReleaseAfterSlowStarts)
		} else {
			r.leases.ResetSlowStarts(logical, provider)
		}
	}
}

// affinityBindTTL returns the affinity TTL for a logical model when affinity is
// enabled, so the server can persist response id mappings.
func (r *Runner) AffinityBindTTL(logical string) (time.Duration, bool) {
	entry, ok := r.plan.Models[logical]
	if !ok || !entry.Affinity.Enabled {
		return 0, false
	}
	return entry.Affinity.TTL, true
}

func backoffDuration(config policy.BackoffConfig, retryIndex int) time.Duration {
	initial := config.Initial.Duration
	if initial <= 0 {
		initial = 100 * time.Millisecond
	}
	maximum := config.Max.Duration
	if maximum <= 0 {
		maximum = time.Second
	}
	if strings.ToLower(config.Type) != "exponential" {
		return min(initial, maximum)
	}
	delay := initial
	for range retryIndex {
		if delay >= maximum/2 {
			return maximum
		}
		delay *= 2
	}
	return min(delay, maximum)
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	if duration <= 0 {
		return nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func normalizeContextError(ctx context.Context, callErr *model.CallError) *model.CallError {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &model.CallError{Class: model.ErrorTimeout, Status: 504, Cause: ctx.Err()}
	}
	if errors.Is(ctx.Err(), context.Canceled) && callErr != nil {
		return &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
	}
	return callErr
}

func streamSelectionContextError(ctx context.Context) *model.CallError {
	if ctx.Err() == context.DeadlineExceeded {
		return &model.CallError{Class: model.ErrorTimeout, Status: 504, Cause: context.DeadlineExceeded}
	}
	return &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
}

func isReschedulableError(callErr *model.CallError) bool {
	if callErr != nil && callErr.Replay == model.ReplayUnknown {
		return false
	}
	if callErr == nil {
		return false
	}
	if callErr.Class == model.ErrorCancelled || callErr.Scope == model.FailureScopeRequest {
		return false
	}
	// Preserve the historical meaning of an unscoped invalid_response as a
	// terminal request/configuration failure. model.Executor-originated failures set
	// an explicit provider/target scope.
	return callErr.Class != model.ErrorInvalid || callErr.Scope != ""
}

// probeStream reads one streaming branch until the first meaningful content,
// reasoning or tool-call event, buffering the prelude. Cancellations of losers
// are neutral for health and lease state.
func (r *Runner) probeStream(ctx context.Context, target model.Target, request model.ExecuteRequest, executor model.Executor) *branchResult {
	stream, callErr := executor.Stream(ctx, target, request)
	res := &branchResult{}
	if callErr != nil {
		res.err = callErr
		return res
	}
	buffered := make([]model.StreamEvent, 0, 4)
	bufferedBytes := 0
	for {
		select {
		case <-ctx.Done():
			class := model.ErrorCancelled
			status := 499
			if ctx.Err() == context.DeadlineExceeded {
				class = model.ErrorTimeout
				status = 504
			}
			res.err = &model.CallError{Class: class, Status: status, Cause: ctx.Err()}
			return res
		case event, ok := <-stream:
			if !ok {
				res.err = &model.CallError{Class: model.ErrorInvalid, Status: 502}
				return res
			}
			if event.Err != nil {
				res.err = normalizeContextError(ctx, event.Err)
				return res
			}
			bufferedBytes += len(event.Data) + 128
			if request.MaxBufferBytes > 0 && bufferedBytes > request.MaxBufferBytes {
				res.err = &model.CallError{Class: model.ErrorInvalid, Status: 502, Code: "structured_output_buffer_exceeded", Scope: model.FailureScopeRequest}
				return res
			}
			buffered = append(buffered, event)
			meaningful := event.Meaningful
			if !meaningful {
				if delta, err := model.DecodeStreamDelta(event.Data); err == nil {
					for _, choice := range delta.Choices {
						meaningful = meaningful || choice.Delta.Refusal != ""
					}
				}
			}
			if meaningful {
				res.winner = true
				res.finished = r.now()
				res.selected = &SelectedStream{Buffered: buffered, Remaining: stream}
				return res
			}
		}
	}
}

// ModelDetails returns optional native metadata for a single-target logical model.
func (r *Runner) ModelDetails(ctx context.Context, logical string) (model.ModelInfo, error) {
	route, ok := r.plan.Models[logical]
	if !ok || len(route.Pool) != 1 {
		return model.ModelInfo{}, nil
	}
	models, err := r.catalog.Models(ctx, route.Pool[0].Provider)
	if err != nil {
		return model.ModelInfo{}, err
	}
	for _, m := range models {
		if m.ID == route.Pool[0].Model {
			return m, nil
		}
	}
	return model.ModelInfo{}, nil
}
