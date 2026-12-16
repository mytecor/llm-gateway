package scheduler

import (
	"github.com/mytecor/llm-gateway/internal/testsupport/configtest"
	"github.com/mytecor/llm-gateway/internal/testsupport/policytest"

	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mytecor/llm-gateway/internal/config"
	"github.com/mytecor/llm-gateway/internal/model"
	"github.com/mytecor/llm-gateway/internal/policy"
	"github.com/mytecor/llm-gateway/internal/subsystem"
	"github.com/mytecor/llm-gateway/internal/telemetry"
)

func boolPtr(v bool) *bool { return &v }

type fakeExecutor struct {
	do     func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError)
	stream func(context.Context, model.Target, model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError)
}

func (f *fakeExecutor) Do(ctx context.Context, target model.Target, request model.ExecuteRequest) ([]byte, *model.CallError) {
	return f.do(ctx, target, request)
}

func (f *fakeExecutor) Stream(ctx context.Context, target model.Target, request model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
	return f.stream(ctx, target, request)
}

func (*fakeExecutor) Close() error { return nil }

type callResult struct {
	provider string
	body     []byte
	err      *model.CallError
}

func leaseRule(route string, modify func(*policy.LeaseRule)) policy.Rule {
	return policytest.LeaseRuleCustom(route, modify)
}

func affinityRule(route string, modify func(*policy.AffinityRule)) policy.Rule {
	return policytest.AffinityRuleCustom(route, modify)
}

func semaphoreRule(route string, maxCalls, maxInFlight, maxCallsPerProvider int) policy.Rule {
	return policytest.SemaphoreRuleHelper(route, maxCalls, maxInFlight, maxCallsPerProvider)
}

func retryRuleBackoff(route, target string, attempts int, backoff *policy.BackoffConfig) policy.Rule {
	return policytest.RetryRuleBackoff(route, target, attempts, backoff)
}

func scrape(t *testing.T, m *telemetry.Metrics) string {
	t.Helper()
	var b bytes.Buffer
	if err := m.WriteExposition(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// retryRules appends the bounded retry transition and the retry subroute.
func retryRules(route string, on []string, providers []string, attempts int) []policy.Rule {
	return append(retryRulesUnused(route, on, providers, attempts),
		policytest.RetryRuleHelper(route, route+".retry", attempts))
}

// retryRulesUnused returns the retry subroute rules (with the unused provider
// policy) without the transition rule itself.
func retryRulesUnused(route string, on []string, providers []string, _ int) []policy.Rule {
	return []policy.Rule{
		policytest.FilterError(route+".retry", on...),
		policytest.FilterProviderUnused(route+".retry", providers...),
		policytest.MapRuleHelper(route+".retry", "native-model"),
		policytest.RankRuleHelper(route + ".retry"),
		policytest.RaceRuleHelper(route+".retry", 1),
	}
}

// fallbackRules returns the fallback transition plus the fallback subroute
// over the given providers, admitting the given error classes.
func fallbackRules(route string, on []string, providers []string) []policy.Rule {
	return []policy.Rule{
		policytest.FallbackRuleHelper(route, route+".fallback"),
		policytest.FilterError(route+".fallback", on...),
		policytest.FilterProvider(route+".fallback", providers...),
		policytest.MapRuleHelper(route+".fallback", "native-model"),
		policytest.RankRuleHelper(route + ".fallback"),
		policytest.RaceRuleHelper(route+".fallback", 1),
	}
}

func successBody(winner string) []byte {
	return []byte(`{"winner":"` + winner + `"}`)
}

// ---------------------------------------------------------------------------
// race bounds and first-success semantics
// ---------------------------------------------------------------------------

func TestBoundedRaceStartsExactlyTopCount(t *testing.T) {
	compiled := configtest.RulesConfig(t, 3, policytest.EntryRules([]string{"a", "b", "c"}, 2))
	started := make(chan string, 3)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		select {
		case <-release:
			if target.Provider == "a" {
				return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
			}
			return successBody(target.Provider), nil
		case <-ctx.Done():
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	result := make(chan callResult, 1)
	go func() {
		body, err := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
		result <- callResult{body: body, err: err}
	}()

	seen := map[string]bool{}
	for range 2 {
		select {
		case provider := <-started:
			seen[provider] = true
		case <-time.After(time.Second):
			t.Fatal("top-count providers did not start")
		}
	}
	if !seen["a"] || !seen["b"] {
		t.Fatalf("race must start the top-2 targets, got %#v", seen)
	}
	select {
	case provider := <-started:
		t.Fatalf("race launched a target outside the top-count batch: %s", provider)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	got := <-result
	if got.err != nil {
		t.Fatalf("race failed: %v", got.err)
	}
	var payload map[string]any
	if err := json.Unmarshal(got.body, &payload); err != nil || payload["winner"] != "b" {
		t.Fatalf("unexpected winner: %s, %v", got.body, err)
	}
}

func TestBoundedRaceFirstErrorDoesNotFinishRequest(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	started := make(chan string, 2)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		select {
		case <-release:
			if target.Provider == "a" {
				return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
			}
			return successBody("b"), nil
		case <-ctx.Done():
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	result := make(chan callResult, 1)
	go func() {
		body, err := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
		result <- callResult{body: body, err: err}
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("providers did not start concurrently")
		}
	}
	close(release)
	got := <-result
	if got.err != nil {
		t.Fatalf("first error incorrectly won race: %v", got.err)
	}
	var payload map[string]any
	if err := json.Unmarshal(got.body, &payload); err != nil || payload["winner"] != "b" {
		t.Fatalf("unexpected winner: %s, %v", got.body, err)
	}
}

func TestBoundedRaceCancelsLosers(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	started := make(chan string, 2)
	releaseWinner := make(chan struct{})
	loserCancelled := make(chan struct{})
	var once sync.Once
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		if target.Provider == "a" {
			<-releaseWinner
			return successBody("a"), nil
		}
		<-ctx.Done()
		once.Do(func() { close(loserCancelled) })
		return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	result := make(chan *model.CallError, 1)
	go func() {
		_, err := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
		result <- err
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("providers did not start")
		}
	}
	close(releaseWinner)
	if err := <-result; err != nil {
		t.Fatalf("race failed: %v", err)
	}
	select {
	case <-loserCancelled:
	case <-time.After(time.Second):
		t.Fatal("loser was not cancelled")
	}
}

// TestRaceReleasesInFlightGauge verifies that every launched branch returns
// its in-flight slot even when a racing sibling wins and the main loop returns
// before draining the loser's result. Regression for the slow monotonic growth
// of llm_requests_in_flight: the decrement used to live only in the main loop,
// so a cancelled loser (winner already returned) left +1 in the gauge forever.
func TestRaceReleasesInFlightGauge(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	started := make(chan string, 2)
	releaseWinner := make(chan struct{})
	loserDone := make(chan struct{})
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		if target.Provider == "a" {
			<-releaseWinner
			return successBody("a"), nil
		}
		<-ctx.Done()
		close(loserDone)
		return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
	}})
	defer runner.Close()
	go func() {
		_, _ = runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("providers did not start")
		}
	}
	close(releaseWinner)
	select {
	case <-loserDone:
	case <-time.After(time.Second):
		t.Fatal("loser never returned after being cancelled")
	}
	// The executor signals before returning to runBranch. Wait for the actual
	// permit release (which also updates metrics), rather than racing its defer.
	timeout := time.NewTimer(time.Second)
	defer timeout.Stop()
	for {
		changed := runner.capacity.Changed()
		if runner.capacity.Count("a") == 0 && runner.capacity.Count("b") == 0 {
			break
		}
		select {
		case <-changed:
		case <-timeout.C:
			t.Fatal("branch permits were not released")
		}
	}
	body := scrape(t, runner.Metrics())
	if strings.Contains(body, `llm_requests_in_flight{provider="a"} 1`) {
		t.Errorf("winner provider in-flight slot leaked:\n%s", body)
	}
	if strings.Contains(body, `llm_requests_in_flight{provider="b"} 1`) {
		t.Errorf("loser provider in-flight slot leaked:\n%s", body)
	}
}

// ---------------------------------------------------------------------------
// entry route selection
// ---------------------------------------------------------------------------

func TestEntryRouteSelectionByModel(t *testing.T) {
	cfg := configtest.TestConfig()
	cfg.Rules = append(policytest.EntryRules([]string{"a", "b"}, 1),
		policytest.FilterModel("stupid", "stupid"),
		policytest.FilterProvider("stupid", "c"),
		policytest.MapRuleHelper("stupid", "native-model"),
		policytest.RankRuleHelper("stupid"),
		policytest.RaceRuleHelper("stupid", 1),
	)
	compiled, err := config.PrepareAndCompile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(compiled.LogicalIDs, ","); got != "standard,stupid" {
		t.Fatalf("entry model registry mismatch: %s", got)
	}
	started := make(chan string, 4)
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	// model=standard resolves the standard entry route (pool a,b, race 1).
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatalf("standard route failed: %v", callErr)
	}
	if provider := <-started; provider != "a" && provider != "b" {
		t.Fatalf("standard route must use its own pool, got %q", provider)
	}
	// model=stupid resolves the stupid entry route (pool c).
	if _, callErr := runner.Run(context.Background(), "stupid", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatalf("stupid route failed: %v", callErr)
	}
	if provider := <-started; provider != "c" {
		t.Fatalf("stupid route must use its own pool, got %q", provider)
	}
}

func TestDuplicateEntryModelRejected(t *testing.T) {
	cfg := configtest.TestConfig()
	cfg.Rules = append(cfg.Rules,
		policytest.FilterModel("second", "standard"),
		policytest.FilterProvider("second", "c"),
		policytest.MapRuleHelper("second", "native-model"),
		policytest.RankRuleHelper("second"),
		policytest.RaceRuleHelper("second", 1),
	)
	if _, err := config.PrepareAndCompile(cfg); err == nil || !strings.Contains(err.Error(), "duplicate entry route") {
		t.Fatalf("expected duplicate entry route rejection, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// retry subroute
// ---------------------------------------------------------------------------

func TestRetrySubroute429FiresRetry(t *testing.T) {
	compiled := configtest.RulesConfig(t, 3, append(
		append(policytest.EntryRules([]string{"a", "b", "c"}, 2),
			policytest.RetryRuleHelper("standard", "standard.retry", 1)),
		retryRulesUnused("standard", []string{"429", "5xx"}, []string{"a", "b", "c"}, 1)...,
	))
	var mu sync.Mutex
	calls := map[string]int{}
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		calls[target.Provider]++
		mu.Unlock()
		if target.Provider == "c" {
			return successBody("c"), nil
		}
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("retry subroute did not recover: %v", callErr)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 || calls["a"] != 1 || calls["b"] != 1 || calls["c"] != 1 {
		t.Fatalf("expected primary a,b plus retry c, got %#v", calls)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "c" {
		t.Fatalf("retry target did not win: %s", body)
	}
}

func TestRetrySubroute400NotApplicableReturnsOriginal(t *testing.T) {
	compiled := configtest.RulesConfig(t, 3, append(
		append(policytest.EntryRules([]string{"a", "b", "c"}, 2),
			policytest.RetryRuleHelper("standard", "standard.retry", 2)),
		retryRulesUnused("standard", []string{"429", "5xx"}, []string{"a", "b", "c"}, 1)...,
	))
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 400}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorInvalid || callErr.Status != 400 {
		t.Fatalf("original 400 must be returned, got %#v", callErr)
	}
	if calls.Load() != 2 {
		t.Fatalf("retry fired for a non-applicable failure: %d calls", calls.Load())
	}
}

func TestRetrySubrouteAttemptsAndBackoff(t *testing.T) {
	var mu sync.Mutex
	var backoffs []time.Duration
	compiled := configtest.RulesConfig(t, 3, append(
		append(policytest.EntryRules([]string{"a", "b"}, 2),
			retryRuleBackoff("standard", "standard.retry", 2,
				&policy.BackoffConfig{Type: "exponential", Initial: policy.Duration{Duration: time.Millisecond}, Max: policy.Duration{Duration: 4 * time.Millisecond}})),
		retryRulesUnused("standard", []string{"429"}, []string{"a", "b", "c"}, 2)...,
	))
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, _ model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(_ context.Context, duration time.Duration) error {
		mu.Lock()
		backoffs = append(backoffs, duration)
		mu.Unlock()
		return nil
	}
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorRateLimit {
		t.Fatalf("expected terminal 429 after attempts, got %#v", callErr)
	}
	mu.Lock()
	defer mu.Unlock()
	// a,b fail 429; attempt 1 runs c (only unused target), attempt 2 finds the
	// unused pool empty and stops there; two backoff sleeps ran.
	if len(backoffs) != 2 {
		t.Fatalf("expected two retry backoff sleeps, got %d", len(backoffs))
	}
	if calls.Load() != 3 {
		t.Fatalf("expected a,b,c calls, got %d", calls.Load())
	}
}

func TestRetrySubrouteUnusedPoolExhaustionReturnsOriginal(t *testing.T) {
	// The retry pool exactly equals the primary pool (a,b), so after the
	// primary uses them the retry subroute has no unused targets left: the
	// original failure must come back, never a spurious 502.
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		policytest.RetryRuleHelper("standard", "standard.retry", 2))
	rules = append(rules, policytest.FilterError("standard.retry", "429"))
	rules = append(rules, policytest.FilterProviderUnused("standard.retry", "a", "b"))
	rules = append(rules, policytest.MapRuleHelper("standard.retry", "native-model"), policytest.RankRuleHelper("standard.retry"), policytest.RaceRuleHelper("standard.retry", 1))
	compiled := configtest.RulesConfig(t, 2, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, _ model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorRateLimit {
		t.Fatalf("expected original 429 after retry pool exhaustion, got %#v", callErr)
	}
	if calls.Load() != 2 {
		t.Fatalf("unused exhaustion must not repeat providers: %d calls", calls.Load())
	}
}

func TestRetrySubrouteUnusedPoolExhaustionContinuesToFallback(t *testing.T) {
	// The retry target is applicable to the 429 but cannot reuse a. That makes
	// only the retry transition unavailable; the sibling fallback must still
	// get the original 429 and recover through b.
	rules := append(policytest.EntryRules([]string{"a"}, 1),
		policytest.RetryRuleHelper("standard", "standard.retry", 1),
		policytest.FallbackRuleHelper("standard", "standard.fallback"))
	rules = append(rules,
		policytest.FilterError("standard.retry", "429"),
		policytest.FilterProviderUnused("standard.retry", "a"),
		policytest.MapRuleHelper("standard.retry", "native-model"),
		policytest.RankRuleHelper("standard.retry"),
		policytest.RaceRuleHelper("standard.retry", 1),
		policytest.FilterError("standard.fallback", "429"),
		policytest.FilterProvider("standard.fallback", "b"),
		policytest.MapRuleHelper("standard.fallback", "native-model"),
		policytest.RankRuleHelper("standard.fallback"),
		policytest.RaceRuleHelper("standard.fallback", 1),
	)
	compiled := configtest.RulesConfig(t, 2, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		if target.Provider == "b" {
			return successBody("b"), nil
		}
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil || string(body) != string(successBody("b")) {
		t.Fatalf("fallback did not recover after empty retry target: body=%s err=%v", body, callErr)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected one primary and one fallback call, got %d", calls.Load())
	}
}

func TestRouteTimeoutInterruptsRetryBackoff(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 1),
		policytest.RetryRuleHelper("standard", "standard.retry", 1),
		policytest.TimeoutRuleHelper("standard", 30*time.Millisecond))
	rules = append(rules, policytest.FilterError("standard.retry", "429"))
	rules = append(rules, policytest.FilterProviderUnused("standard.retry", "a", "b"))
	rules = append(rules, policytest.MapRuleHelper("standard.retry", "native-model"), policytest.RankRuleHelper("standard.retry"), policytest.RaceRuleHelper("standard.retry", 1))
	compiled := configtest.RulesConfig(t, 2, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		if target.Provider == "b" {
			return successBody("b"), nil
		}
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	started := time.Now()
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorTimeout {
		t.Fatalf("route timeout during backoff was not preserved: %#v", callErr)
	}
	if elapsed := time.Since(started); elapsed >= 150*time.Millisecond {
		t.Fatalf("route timeout waited for full retry backoff: %s", elapsed)
	}
	if calls.Load() != 1 {
		t.Fatalf("new upstream call started after route timeout: %d", calls.Load())
	}
}

// ---------------------------------------------------------------------------
// hedge
// ---------------------------------------------------------------------------

func TestHedgeStartsOnlyTargetAfterDelay(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		policytest.HedgeRuleHelper("standard", "standard.hedge"))
	rules = append(rules, policytest.FilterError("standard.hedge", "429", "5xx"))
	rules = append(rules, policytest.FilterProviderUnused("standard.hedge", "b", "c"))
	rules = append(rules, policytest.MapRuleHelper("standard.hedge", "native-model"), policytest.RankRuleHelper("standard.hedge"), policytest.RaceRuleHelper("standard.hedge", 1))
	compiled := configtest.RulesConfig(t, 3, rules)
	started := make(chan string, 4)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		select {
		case <-release:
			if target.Provider == "c" {
				return successBody("c"), nil
			}
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		case <-ctx.Done():
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	warmHedge(runner, "native-model", false, 40*time.Millisecond, "a", "b")
	done := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
		done <- callErr
	}()
	startTimes := make([]time.Time, 0, 3)
	for len(startTimes) < 2 {
		select {
		case <-started:
			startTimes = append(startTimes, time.Now())
		case <-time.After(time.Second):
			t.Fatalf("initial race did not start")
		}
	}
	// The hedge target (c, since b is already used) must start only after the
	// learned thresholds while the first two branches are still running.
	select {
	case <-started:
		startTimes = append(startTimes, time.Now())
	case <-time.After(time.Second):
		t.Fatalf("hedged target never started")
	}
	if elapsed := startTimes[2].Sub(startTimes[1]); elapsed < 25*time.Millisecond {
		t.Fatalf("hedge target started before the delay: %s", elapsed)
	}
	// The hedge must not clone the pool: with unused only one new target appears.
	select {
	case provider := <-started:
		t.Fatalf("hedge started more than one unused target: %s", provider)
	case <-time.After(80 * time.Millisecond):
	}
	close(release)
	if callErr := <-done; callErr != nil {
		t.Fatalf("hedged route failed: %v", callErr)
	}
}

func TestHedgeFastTerminalFailureSkipsHedgeAndTransitions(t *testing.T) {
	// A fast terminal failure continues into the retry transition without
	// waiting for the hedge window: the hedge is latency-only. The hedge delay
	// is made large so the test proves the retry runs well before it.
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		policytest.RetryRuleHelper("standard", "standard.retry", 1),
		policytest.HedgeRuleHelper("standard", "standard.hedge"))
	rules = append(rules, retryRulesUnused("standard", []string{"5xx"}, []string{"a", "b", "c"}, 1)...)
	rules = append(rules, policytest.FilterError("standard.hedge", "5xx"))
	rules = append(rules, policytest.FilterProviderUnused("standard.hedge", "b", "c"))
	rules = append(rules, policytest.MapRuleHelper("standard.hedge", "native-model"), policytest.RankRuleHelper("standard.hedge"), policytest.RaceRuleHelper("standard.hedge", 1))
	compiled := configtest.RulesConfig(t, 3, rules)
	started := make(chan string, 4)
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		if target.Provider == "c" {
			return successBody("c"), nil
		}
		return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	warmHedge(runner, "native-model", false, 5*time.Second, "a", "b")
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	begin := time.Now()
	done := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
		done <- callErr
	}()
	// Primary a,b fail fast; the retry subroute must run (with unused it picks
	// c) and win, well before the 5s hedge window.
	primary := map[string]bool{}
	for len(primary) < 2 {
		select {
		case provider := <-started:
			primary[provider] = true
		case <-time.After(time.Second):
			t.Fatalf("primary race did not start: %#v", primary)
		}
	}
	if !primary["a"] || !primary["b"] {
		t.Fatalf("primary must race a,b: %#v", primary)
	}
	select {
	case provider := <-started:
		if provider != "c" {
			t.Fatalf("retry subroute must pick the only unused target c, got %q", provider)
		}
	case <-time.After(time.Second):
		t.Fatal("retry subroute never ran after a fast terminal failure")
	}
	if callErr := <-done; callErr != nil {
		t.Fatalf("route failed: %v", callErr)
	}
	if elapsed := time.Since(begin); elapsed >= time.Second {
		t.Fatalf("route waited for the hedge window: %s", elapsed)
	}
}

// ---------------------------------------------------------------------------
// semaphore bounds
// ---------------------------------------------------------------------------

func TestSemaphoreMaxCallsBoundsTotalCalls(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b", "c", "d"}, 2),
		policytest.RetryRuleHelper("standard", "standard.retry", 1),
		semaphoreRule("standard", 3, 3, 1))
	rules = append(rules, retryRulesUnused("standard", []string{"429"}, []string{"a", "b", "c", "d"}, 1)...)
	compiled := configtest.RulesConfig(t, 4, rules)
	var mu sync.Mutex
	calls := 0
	executor := &fakeExecutor{do: func(_ context.Context, _ model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		calls++
		mu.Unlock()
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil {
		t.Fatal("expected failure")
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 3 {
		t.Fatalf("semaphore max_calls bound violated: %d calls", calls)
	}
}

func TestSemaphoreMaxCallsPerProviderAcrossRequest(t *testing.T) {
	// The retry subroute without the unused policy would repeat provider a;
	// the request-wide per-provider budget must block the second call.
	rules := append(policytest.EntryRules([]string{"a"}, 1),
		policytest.RetryRuleHelper("standard", "standard.retry", 2),
		semaphoreRule("standard", 4, 4, 1))
	rules = append(rules, policytest.FilterError("standard.retry", "429"))
	rules = append(rules, policytest.FilterProvider("standard.retry", "a"))
	rules = append(rules, policytest.MapRuleHelper("standard.retry", "native-model"), policytest.RankRuleHelper("standard.retry"), policytest.RaceRuleHelper("standard.retry", 1))
	compiled := configtest.RulesConfig(t, 1, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, _ model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorRateLimit {
		t.Fatalf("expected rate limit, got %#v", callErr)
	}
	if calls.Load() != 1 {
		t.Fatalf("max_calls_per_provider bound violated: %d calls", calls.Load())
	}
}

func TestSemaphoreMaxInFlightGatesHedgeTarget(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		policytest.HedgeRuleHelper("standard", "standard.hedge"),
		semaphoreRule("standard", 3, 2, 1))
	rules = append(rules, policytest.FilterProviderUnused("standard.hedge", "a", "b", "c"))
	rules = append(rules, policytest.MapRuleHelper("standard.hedge", "native-model"), policytest.RankRuleHelper("standard.hedge"), policytest.RaceRuleHelper("standard.hedge", 1))
	compiled := configtest.RulesConfig(t, 3, rules)
	releaseA := make(chan struct{})
	releaseB := make(chan struct{})
	cStarted := make(chan struct{})
	releaseC := make(chan struct{})
	var once sync.Once
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		switch target.Provider {
		case "a":
			<-releaseA
			return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
		case "b":
			<-releaseB
			return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
		default:
			once.Do(func() { close(cStarted) })
			<-releaseC
			return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	warmHedge(runner, "native-model", false, 30*time.Millisecond, "a", "b")
	requestCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(requestCtx, "standard", model.ExecuteRequest{Kind: model.RequestChat})
		done <- callErr
	}()
	// a and b are in flight (maxInFlight=2); the hedge fires and tries c, which
	// must stay blocked until a slot frees.
	select {
	case <-cStarted:
		t.Fatal("hedge target started while maxInFlight was exhausted")
	case <-time.After(120 * time.Millisecond):
	}
	close(releaseA)
	select {
	case <-cStarted:
	case <-time.After(time.Second):
		t.Fatal("hedge target never started after an in-flight slot freed")
	}
	close(releaseC)
	close(releaseB)
	if callErr := <-done; callErr == nil {
		t.Fatal("expected failure")
	}
}

func TestSemaphoreRefillsPartiallyStartedInitialRace(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b", "c"}, 3),
		semaphoreRule("standard", 3, 1, 1))
	compiled := configtest.RulesConfig(t, 3, rules)
	var mu sync.Mutex
	var called []string
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		called = append(called, target.Provider)
		mu.Unlock()
		if target.Provider == "c" {
			return successBody("c"), nil
		}
		return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("semaphore-limited initial race dropped its successful target: %v", callErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "c" {
		t.Fatalf("unexpected winner: %s, %v", body, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(called, ","); got != "a,b,c" {
		t.Fatalf("initial batch was not refilled in rank order: %s", got)
	}
}

func TestNoUpstreamCallsAfterWinner(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 1),
		policytest.RetryRuleHelper("standard", "standard.retry", 3))
	rules = append(rules, policytest.FilterError("standard.retry", "429", "5xx"))
	rules = append(rules, policytest.FilterProviderUnused("standard.retry", "a", "b"))
	rules = append(rules, policytest.MapRuleHelper("standard.retry", "native-model"), policytest.RankRuleHelper("standard.retry"), policytest.RaceRuleHelper("standard.retry", 1))
	compiled := configtest.RulesConfig(t, 2, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		if target.Provider == "a" {
			return successBody("a"), nil
		}
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatal(callErr)
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls continued after the winner: %d", calls.Load())
	}
}

// ---------------------------------------------------------------------------
// streaming
// ---------------------------------------------------------------------------

func TestStreamingWinnerRequiresMeaningfulEvent(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	cancelled := make(chan struct{})
	executor := &fakeExecutor{
		do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) { return nil, nil },
		stream: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
			stream := make(chan model.StreamEvent, 3)
			go func() {
				defer close(stream)
				stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{"role":"assistant"}}]}`)}
				if target.Provider == "a" {
					<-ctx.Done()
					close(cancelled)
					return
				}
				time.Sleep(20 * time.Millisecond)
				stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{"content":"hello"}}]}`), Meaningful: true}
			}()
			return stream, nil
		},
	}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	selected, err := runner.SelectStream(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if err != nil {
		t.Fatal(err)
	}
	defer selected.Cancel()
	if len(selected.Buffered) != 2 || !selected.Buffered[1].Meaningful {
		t.Fatalf("winner buffer does not preserve prelude and meaningful event: %#v", selected.Buffered)
	}
	if selected.Provider != "b" {
		t.Fatalf("winner provider not reported: %q", selected.Provider)
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("streaming loser was not cancelled")
	}
}

func TestStreamingRaceIgnoresErrorBeforeWinner(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	executor := &fakeExecutor{
		do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) { return nil, nil },
		stream: func(_ context.Context, target model.Target, _ model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
			stream := make(chan model.StreamEvent, 1)
			if target.Provider == "a" {
				stream <- model.StreamEvent{Err: &model.CallError{Class: model.ErrorUpstream, Status: 503}}
				close(stream)
				return stream, nil
			}
			go func() {
				time.Sleep(10 * time.Millisecond)
				stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{"content":"winner"}}]}`), Meaningful: true}
				close(stream)
			}()
			return stream, nil
		},
	}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	selected, callErr := runner.SelectStream(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("first stream error incorrectly won: %v", callErr)
	}
	defer selected.Cancel()
	if len(selected.Buffered) != 1 || !strings.Contains(string(selected.Buffered[0].Data), "winner") {
		t.Fatalf("unexpected selected stream: %#v", selected.Buffered)
	}
}

func TestSelectedStreamHonorsClientCancellation(t *testing.T) {
	compiled := configtest.RulesConfig(t, 1, policytest.EntryRules([]string{"a"}, 1))
	upstreamCancelled := make(chan struct{})
	executor := &fakeExecutor{
		do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) { return nil, nil },
		stream: func(ctx context.Context, _ model.Target, _ model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
			stream := make(chan model.StreamEvent, 1)
			stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{"content":"hello"}}]}`), Meaningful: true}
			go func() {
				<-ctx.Done()
				close(upstreamCancelled)
				close(stream)
			}()
			return stream, nil
		},
	}
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	selected, callErr := runner.SelectStream(requestCtx, "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatal(callErr)
	}
	cancelRequest()
	defer selected.Cancel()
	select {
	case <-upstreamCancelled:
	case <-time.After(time.Second):
		t.Fatal("client cancellation did not reach selected upstream stream")
	}
}

func TestStreamingRouteTimeoutKeepsWinnerStreamAlive(t *testing.T) {
	compiled := configtest.RulesConfig(t, 1, append(policytest.EntryRules([]string{"a"}, 1),
		policytest.TimeoutRuleHelper("standard", 30*time.Millisecond)))
	executor := &fakeExecutor{
		do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) { return nil, nil },
		stream: func(ctx context.Context, _ model.Target, _ model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
			stream := make(chan model.StreamEvent, 2)
			go func() {
				defer close(stream)
				stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{"content":"hello"}}]}`), Meaningful: true}
				select {
				case <-ctx.Done():
					return
				case <-time.After(60 * time.Millisecond):
					stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{},"finish_reason":"stop"}]}`)}
				}
			}()
			return stream, nil
		},
	}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	selected, callErr := runner.SelectStream(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatal(callErr)
	}
	defer selected.Cancel()
	select {
	case event, open := <-selected.Remaining:
		if !open || !strings.Contains(string(event.Data), `"finish_reason":"stop"`) {
			t.Fatalf("winner stream was cut by the route timeout: %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("selected stream did not finish")
	}
}

func TestNonStreamingRouteTimeoutClassified(t *testing.T) {
	compiled := configtest.RulesConfig(t, 1, append(policytest.EntryRules([]string{"a"}, 1),
		policytest.TimeoutRuleHelper("standard", 20*time.Millisecond)))
	executor := &fakeExecutor{do: func(ctx context.Context, _ model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		<-ctx.Done()
		return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorTimeout || callErr.Status != 504 {
		t.Fatalf("route timeout classification mismatch: %#v", callErr)
	}
}

// ---------------------------------------------------------------------------
// cooldown, fallback, meaningful payload
// ---------------------------------------------------------------------------

func TestCooldownSkipsRecentlyFailedProvider(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	var mu sync.Mutex
	calls := map[string]int{}
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		calls[target.Provider]++
		mu.Unlock()
		if target.Provider == "a" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		time.Sleep(15 * time.Millisecond)
		return successBody("b"), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatal(callErr)
	}
	mu.Lock()
	firstA := calls["a"]
	mu.Unlock()
	if firstA != 1 {
		t.Fatalf("failed provider was not observed before winner: %#v", calls)
	}
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatal(callErr)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls["a"] != firstA || calls["b"] != 2 {
		t.Fatalf("cooldown did not skip failed provider: %#v", calls)
	}
}

// TestCooldownIsolatesByProviderModelPair pins the key isolation contract of
// the cooldown machinery: failure of one (provider, native model) pair cools
// only that pair, leaving the same provider's other native models available.
// Conversely, a success on the same pair clears only its own window.
func TestCooldownIsolatesByProviderModelPair(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) {
		return successBody("a"), nil
	}})

	coolA := []model.Target{{Provider: "a", Model: "model-x"}}
	coolB := []model.Target{{Provider: "a", Model: "model-y"}}

	// Nothing cooling: both native models of provider a are available.
	if got := runner.availableTargets(append(append([]model.Target{}, coolA...), coolB...)); len(got) != 2 {
		t.Fatalf("pristine pool must have both models available, got %#v", got)
	}

	// A retryable failure of (a, model-x) cools only that pair.
	runner.record(context.Background(), "a", "model-x", &model.CallError{Class: model.ErrorUpstream, Status: 503})
	if got := runner.availableTargets(coolA); len(got) != 0 {
		t.Fatalf("(a, model-x) must be cooling after its failure, available: %#v", got)
	}
	if got := runner.availableTargets(coolB); len(got) != 1 {
		t.Fatalf("(a, model-y) must stay available after (a, model-x) failed, available: %#v", got)
	}

	// Success on the cooling pair clears only its window; the other pair
	// remains available throughout.
	runner.record(context.Background(), "a", "model-x", nil)
	if got := runner.availableTargets(coolA); len(got) != 1 {
		t.Fatalf("(a, model-x) must re-enter the pool after success, available: %#v", got)
	}
	if got := runner.availableTargets(coolB); len(got) != 1 {
		t.Fatalf("(a, model-y) must stay available, available: %#v", got)
	}
}

func TestCooldownAppliesLongWindowForAuthAndBillingErrors(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) {
		return successBody("a"), nil
	}})
	now := time.Unix(1_700_000_000, 0)
	runner.now = func() time.Time { return now }

	for _, status := range []int{401, 402, 403} {
		runner.record(context.Background(), "a", "model-x", &model.CallError{Class: model.ErrorUpstream, Status: status})
		until := runner.cooldownUntil("a", "model-x")
		if got := until.Sub(now); got < 10*time.Minute {
			t.Fatalf("status %d cooldown = %v, want >= 10m", status, got)
		}
		runner.record(context.Background(), "a", "model-x", nil)
	}
}

// TestCooldownUntilGaugeFlow pins the metric feedback of the
// cooldown cycle: the gauge enters with the window, refreshes while the window
// re-extends, clears on success, and never reports a stale window as cooling.
func TestCooldownUntilGaugeFlow(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	// Freeze time so window math and the scrape are exact.
	current := time.Unix(1_000_000, 0)
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		if target.Provider == "a" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		// b wins slowly: a's failure must settle as a real (not cancelled)
		// branch before the winner is chosen.
		time.Sleep(15 * time.Millisecond)
		return successBody("b"), nil
	}})
	runner.now = func() time.Time { return current }

	run := func() {
		t.Helper()
		if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
			t.Fatal(callErr)
		}
	}
	remainingOf := func(body, provider string) (float64, bool) {
		t.Helper()
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, `llm_cooldown_until_seconds{provider="`+provider+`",native_model="native-model"} `) {
				value, err := strconv.ParseFloat(strings.Fields(line)[1], 64)
				if err != nil {
					t.Fatalf("cooldown deadline gauge parse: %v", err)
				}
				return value, true
			}
		}
		return 0, false
	}
	exposition := func() string {
		t.Helper()
		var buffer bytes.Buffer
		if err := runner.Metrics().WriteExposition(&buffer); err != nil {
			t.Fatal(err)
		}
		return buffer.String()
	}

	// First request: provider a fails into cooldown; the gauge must carry the
	// exact deadline (now + configured 15s), not a stale or absent value.
	run()
	value, ok := remainingOf(exposition(), "a")
	if !ok || value != 1_000_015 {
		t.Fatalf("after first failure cooldown deadline = %v (present %v), want 1000015", value, ok)
	}

	// Window extension re-snapshots rather than stacking a second value.
	runner.record(context.Background(), "a", "native-model", &model.CallError{Class: model.ErrorUpstream, Status: 503})
	value, ok = remainingOf(exposition(), "a")
	if !ok || value != 1_000_015 {
		t.Fatalf("cooldown deadline after extension = %v (present %v), want 1000015", value, ok)
	}

	// After the window passes, a success path clears the gauge: record with a
	// nil error is exactly what the scheduler feeds on a winner's success, and
	// the metric must drop the series rather than keep a stale deadline.
	current = current.Add(16 * time.Second)
	runner.record(context.Background(), "a", "native-model", nil)
	if _, ok := remainingOf(exposition(), "a"); ok {
		t.Fatalf("expired cooldown must drop the series after a success reset")
	}
}

func TestFallbackRunsOnlyAfterMatchingFailure(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		fallbackRules("standard", []string{"5xx"}, []string{"c"})...)
	compiled := configtest.RulesConfig(t, 3, rules)
	order := make(chan string, 3)
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		order <- target.Provider
		if target.Provider != "c" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		return successBody("c"), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatalf("fallback failed: %v", callErr)
	}
	first, second, third := <-order, <-order, <-order
	if third != "c" || !((first == "a" && second == "b") || (first == "b" && second == "a")) {
		t.Fatalf("unexpected fallback order: %q, %q, %q", first, second, third)
	}
}

func TestFallback400NotApplicableReturnsOriginal(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		fallbackRules("standard", []string{"5xx"}, []string{"c"})...)
	compiled := configtest.RulesConfig(t, 3, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, _ model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 400}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorInvalid || callErr.Status != 400 {
		t.Fatalf("original 400 must be returned, got %#v", callErr)
	}
	if calls.Load() != 2 {
		t.Fatalf("fallback fired for a non-applicable failure: %d calls", calls.Load())
	}
}

func TestFallbackSharesPrimarySemaphoreBudget(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		semaphoreRule("standard", 2, 2, 1))
	rules = append(rules, fallbackRules("standard", []string{"5xx"}, []string{"c"})...)
	compiled := configtest.RulesConfig(t, 3, rules)
	var mu sync.Mutex
	calls := map[string]int{}
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		calls[target.Provider]++
		mu.Unlock()
		if target.Provider == "c" {
			return successBody("c"), nil
		}
		return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr == nil {
		t.Fatal("fallback bypassed exhausted request-wide call budget")
	}
	mu.Lock()
	defer mu.Unlock()
	if calls["a"] != 1 || calls["b"] != 1 || calls["c"] != 0 {
		t.Fatalf("fallback did not share primary semaphore counters: %#v", calls)
	}
}

func TestRouteTimeoutBoundsFallback(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		policytest.TimeoutRuleHelper("standard", 40*time.Millisecond))
	rules = append(rules, fallbackRules("standard", []string{"5xx"}, []string{"c"})...)
	compiled := configtest.RulesConfig(t, 3, rules)
	fallbackCancelled := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		if target.Provider != "c" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		<-ctx.Done()
		close(fallbackCancelled)
		return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	started := time.Now()
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorTimeout {
		t.Fatalf("fallback escaped route timeout: %#v", callErr)
	}
	if elapsed := time.Since(started); elapsed >= 150*time.Millisecond {
		t.Fatalf("fallback exceeded route timeout: %s", elapsed)
	}
	select {
	case <-fallbackCancelled:
	case <-time.After(time.Second):
		t.Fatal("route timeout did not cancel fallback upstream")
	}
}

func TestFailedBatchAggregationIsIndependentOfCompletionOrder(t *testing.T) {
	for _, notFoundLast := range []bool{false, true} {
		name := "not-found-first"
		if notFoundLast {
			name = "not-found-last"
		}
		t.Run(name, func(t *testing.T) {
			rules := append(policytest.EntryRules([]string{"a", "b", "c"}, 2),
				policytest.RetryRuleHelper("standard", "standard.retry", 1))
			rules = append(rules, retryRulesUnused("standard", []string{"429"}, []string{"a", "b", "c"}, 1)...)
			compiled := configtest.RulesConfig(t, 3, rules)
			var calls atomic.Int32
			executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
				calls.Add(1)
				switch target.Provider {
				case "a":
					if notFoundLast {
						time.Sleep(20 * time.Millisecond)
					}
					return nil, &model.CallError{Class: model.ErrorNotFound, Status: 404}
				case "b":
					if !notFoundLast {
						time.Sleep(20 * time.Millisecond)
					}
					return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
				default:
					return successBody(target.Provider), nil
				}
			}}
			runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
			runner.sleep = func(context.Context, time.Duration) error { return nil }
			_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
			if callErr == nil || callErr.Class != model.ErrorNotFound {
				t.Fatalf("mixed batch produced timing-dependent error: %#v", callErr)
			}
			if calls.Load() != 2 {
				t.Fatalf("retry started despite a non-retryable batch failure: %d calls", calls.Load())
			}
		})
	}
}

func TestStreamingFallbackReturnsCancellationHandle(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		fallbackRules("standard", []string{"5xx"}, []string{"c"})...)
	compiled := configtest.RulesConfig(t, 3, rules)
	upstreamCancelled := make(chan struct{})
	executor := &fakeExecutor{
		do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) { return nil, nil },
		stream: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
			if target.Provider != "c" {
				return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
			}
			stream := make(chan model.StreamEvent, 1)
			stream <- model.StreamEvent{Data: []byte(`{"choices":[{"delta":{"content":"fallback"}}]}`), Meaningful: true}
			go func() {
				<-ctx.Done()
				close(upstreamCancelled)
				close(stream)
			}()
			return stream, nil
		},
	}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	selected, callErr := runner.SelectStream(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("streaming fallback failed: %v", callErr)
	}
	if selected.Cancel == nil || selected.Provider != "c" {
		t.Fatalf("fallback winner has no usable cancellation handle: %#v", selected)
	}
	selected.Cancel()
	select {
	case <-upstreamCancelled:
	case <-time.After(time.Second):
		t.Fatal("fallback cancellation did not reach the selected upstream")
	}
}

func TestMeaningfulPayloadRecognizesReasoningAndTools(t *testing.T) {
	tests := []struct {
		name  string
		data  string
		event string
	}{
		{name: "chat reasoning", data: `{"choices":[{"delta":{"reasoning":"thinking"}}]}`},
		{name: "chat tool", data: `{"choices":[{"delta":{"tool_calls":[{"id":"call"}]}}]}`},
		{name: "responses reasoning", data: `{"delta":"thinking"}`, event: "response.reasoning_summary_text.delta"},
		{name: "responses tool", data: `{"delta":"{\"x\":"}`, event: "response.function_call_arguments.delta"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if !model.MeaningfulPayload([]byte(test.data), test.event) {
				t.Fatalf("payload was not meaningful: %s", test.data)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// lease
// ---------------------------------------------------------------------------

func leasePipeline(rules []policy.Rule) []policy.Rule {
	lease := leaseRule("standard", func(r *policy.LeaseRule) {
		r.Source = "winner"
		r.Duration = policy.Duration{Duration: time.Minute}
		r.RenewOnSuccess = boolPtr(true)
		r.ReleaseOn = []string{"429", "5xx", "timeout", "connection_error"}
	})
	// splice lease between rank and race
	return append(rules[:4], append([]policy.Rule{lease}, rules[4:]...)...)
}

func TestLeasePromotesHolderToFront(t *testing.T) {
	compiled := configtest.RulesConfig(t, 3, leasePipeline(policytest.EntryRules([]string{"a", "b", "c"}, 1)))
	var mu sync.Mutex
	called := []string{}
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		called = append(called, target.Provider)
		mu.Unlock()
		if target.Provider == "b" {
			return successBody("b"), nil
		}
		return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	// b is the low-priority holder; with race count 1 it must be the only
	// target of the batch and win.
	runner.leases.Renew("standard", "b", time.Minute)
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatal(callErr)
	}
	mu.Lock()
	defer mu.Unlock()
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "b" {
		t.Fatalf("lease holder did not win: %s", body)
	}
	if len(called) != 1 || called[0] != "b" {
		t.Fatalf("lease holder was not promoted to the front: %#v", called)
	}
}

func TestLeaseAcquiredByWinnerAndReleasedOnHardFailure(t *testing.T) {
	compiled := configtest.RulesConfig(t, 3, leasePipeline(policytest.EntryRules([]string{"a", "b", "c"}, 2)))
	var failAll atomic.Bool
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		if failAll.Load() {
			return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
		}
		if target.Provider == "a" {
			return successBody("a"), nil
		}
		return nil, &model.CallError{Class: model.ErrorRateLimit, Status: 429}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatal(callErr)
	}
	if holder, ok := runner.leases.Holder("standard"); !ok || holder != "a" {
		t.Fatalf("winner did not acquire the lease: %q %v", holder, ok)
	}
	failAll.Store(true)
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr == nil {
		t.Fatal("expected failure")
	}
	if _, ok := runner.leases.Holder("standard"); ok {
		t.Fatal("lease was not released on hard failure of the holder")
	}
}

func TestLeaseLoserCancellationIsNeutral(t *testing.T) {
	compiled := configtest.RulesConfig(t, 2, leasePipeline(policytest.EntryRules([]string{"a", "b"}, 2)))
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		if target.Provider == "b" {
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499}
		}
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.leases.Renew("standard", "a", time.Minute)
	if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
		t.Fatal(callErr)
	}
	if holder, ok := runner.leases.Holder("standard"); !ok || holder != "a" {
		t.Fatalf("cancelled loser affected the lease: %q %v", holder, ok)
	}
}

func TestLeaseReleasedAfterConsecutiveSlowStarts(t *testing.T) {
	lease := leaseRule("standard", func(r *policy.LeaseRule) {
		r.Source = "winner"
		r.Duration = policy.Duration{Duration: time.Minute}
		r.RenewOnSuccess = boolPtr(true)
		r.ReleaseOn = []string{"429", "5xx", "timeout", "connection_error"}
		r.ReleaseAfterSlowStarts = 2
		r.SlowStart = policy.Duration{Duration: 30 * time.Millisecond}
	})
	rules := policytest.EntryRules([]string{"a", "b"}, 1)
	rules = append(rules[:4], append([]policy.Rule{lease}, rules[4:]...)...)
	compiled := configtest.RulesConfig(t, 2, rules)
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		if target.Provider == "a" {
			time.Sleep(60 * time.Millisecond) // slow winner
		}
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.leases.Renew("standard", "a", time.Minute)
	for i := 0; i < 2; i++ {
		if _, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat}); callErr != nil {
			t.Fatal(callErr)
		}
	}
	if _, ok := runner.leases.Holder("standard"); ok {
		t.Fatal("lease survived two consecutive slow starts")
	}
	if count := runner.leases.HolderCount(); count != 0 {
		t.Fatalf("expected no live leases, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// affinity pinning
// ---------------------------------------------------------------------------

func affinityPipeline(t *testing.T) *config.CompiledConfig {
	t.Helper()
	affinity := affinityRule("standard", func(r *policy.AffinityRule) {
		r.Sources = []string{"responses.previous_response_id"}
		r.TTL = policy.Duration{Duration: time.Hour}
		r.OnMissing = "ignore"
		r.OnProviderFailure = "fail-closed"
	})
	rules := policytest.EntryRules([]string{"a", "b"}, 2)
	rules = append(rules[:4], append([]policy.Rule{affinity}, rules[4:]...)...)
	return configtest.RulesConfig(t, 2, rules)
}

func responsesRequest(previousResponseID string) model.ExecuteRequest {
	body := []byte(`{"model":"standard","previous_response_id":"` + previousResponseID + `","input":"hi"}`)
	return model.ExecuteRequest{Kind: model.RequestResponses, Body: body}
}

func TestAffinityPinsRouteAndFailsClosed(t *testing.T) {
	compiled := affinityPipeline(t)
	var recover atomic.Bool
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		if !recover.Load() && target.Provider == "a" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.affinity.Bind("resp_1", "a", time.Hour)
	_, callErr := runner.Run(context.Background(), "standard", responsesRequest("resp_1"))
	if callErr == nil {
		t.Fatal("known affinity route must fail closed when the pinned provider fails")
	}
	recover.Store(true)
	body, callErr := runner.Run(context.Background(), "standard", responsesRequest("resp_1"))
	if callErr != nil {
		t.Fatal(callErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "a" {
		t.Fatalf("pinned provider did not win: %s", body)
	}
}

func TestAffinityUnknownIdRoutesNormally(t *testing.T) {
	compiled := affinityPipeline(t)
	started := make(chan string, 2)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		select {
		case <-release:
			if target.Provider == "b" {
				return successBody("b"), nil
			}
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		case <-ctx.Done():
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	result := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(context.Background(), "standard", responsesRequest("unknown-id"))
		result <- callErr
	}()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case provider := <-started:
			seen[provider] = true
		case <-time.After(time.Second):
			t.Fatalf("unknown affinity id must not narrow the route: %#v", seen)
		}
	}
	if !seen["a"] || !seen["b"] {
		t.Fatalf("unknown affinity id must not narrow the route: %#v", seen)
	}
	close(release)
	if callErr := <-result; callErr != nil {
		t.Fatalf("unknown affinity request failed: %v", callErr)
	}
}

func TestChatNeverUsesAffinity(t *testing.T) {
	compiled := affinityPipeline(t)
	started := make(chan string, 2)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		select {
		case <-release:
			if target.Provider == "b" {
				return successBody("b"), nil
			}
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		case <-ctx.Done():
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.affinity.Bind("resp_1", "a", time.Hour)
	chat := model.ExecuteRequest{Kind: model.RequestChat, Body: []byte(`{"model":"standard","previous_response_id":"resp_1","messages":[{"role":"user","content":"hi"}]}`)}
	result := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(context.Background(), "standard", chat)
		result <- callErr
	}()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case provider := <-started:
			seen[provider] = true
		case <-time.After(time.Second):
			t.Fatalf("chat route was narrowed despite no affinity support: %#v", seen)
		}
	}
	close(release)
	if callErr := <-result; callErr != nil {
		t.Fatalf("chat request failed: %v", callErr)
	}
}

func TestAffinityPinnedRouteNeverUsesFallback(t *testing.T) {
	// Known affinity narrows the route to the pinned provider; the fallback
	// subroute must not pick up the stateful chain (no state replay).
	affinity := affinityRule("standard", func(r *policy.AffinityRule) {
		r.Sources = []string{"responses.previous_response_id"}
		r.TTL = policy.Duration{Duration: time.Hour}
		r.OnMissing = "ignore"
		r.OnProviderFailure = "fail-closed"
	})
	rules := policytest.EntryRules([]string{"a", "b"}, 2)
	rules = append(rules[:4], append([]policy.Rule{affinity}, rules[4:]...)...)
	rules = append(rules, fallbackRules("standard", []string{"5xx", "timeout"}, []string{"c"})...)
	compiled := configtest.RulesConfig(t, 3, rules)
	var mu sync.Mutex
	called := map[string]int{}
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		called[target.Provider]++
		mu.Unlock()
		if target.Provider == "a" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.affinity.Bind("resp_1", "a", time.Hour)
	_, callErr := runner.Run(context.Background(), "standard", responsesRequest("resp_1"))
	if callErr == nil {
		t.Fatal("pinned provider failure must fail closed and skip the fallback")
	}
	mu.Lock()
	defer mu.Unlock()
	if called["c"] != 0 {
		t.Fatalf("fallback ran for a pinned route: backup provider called %d times", called["c"])
	}
	if called["b"] != 0 {
		t.Fatalf("pinned route reached a non-pinned provider b: %d calls", called["b"])
	}
}

func TestAffinityResolutionFailureRemainsPinned(t *testing.T) {
	cfg := configtest.TestConfig()
	// An explicit catalog requires a last-known-good snapshot. Leaving the
	// fresh catalog empty makes target resolution fail before executor dispatch.
	cfg.Providers[0].ModelsURL = "https://catalog.invalid/v1/models"
	affinity := affinityRule("standard", func(r *policy.AffinityRule) {
		r.Sources = []string{"responses.previous_response_id"}
		r.TTL = policy.Duration{Duration: time.Hour}
		r.OnMissing = "ignore"
		r.OnProviderFailure = "fail-closed"
	})
	rules := policytest.EntryRules([]string{"a", "b"}, 2)
	rules = append(rules[:4], append([]policy.Rule{affinity}, rules[4:]...)...)
	cfg.Rules = rules
	compiled, err := config.PrepareAndCompile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.affinity.Bind("resp_1", "a", time.Hour)
	if _, callErr := runner.Run(context.Background(), "standard", responsesRequest("resp_1")); callErr == nil {
		t.Fatal("pinned resolution failure incorrectly opened the fallback route")
	}
	if calls.Load() != 0 {
		t.Fatalf("resolution failure dispatched %d upstream calls", calls.Load())
	}
	if provider, ok := runner.affinity.Lookup("resp_1"); !ok || provider != "a" {
		t.Fatalf("runtime resolution failure removed affinity mapping: %q %v", provider, ok)
	}
}

func TestAffinityStaleMappingFallsBackToPool(t *testing.T) {
	compiled := affinityPipeline(t)
	started := make(chan string, 2)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(ctx context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		started <- target.Provider
		select {
		case <-release:
			if target.Provider == "b" {
				return successBody("b"), nil
			}
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		case <-ctx.Done():
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499, Cause: ctx.Err()}
		}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	// Mapping to a provider that no longer exists in the config must not fail
	// the request: it is dropped and the request routes normally.
	runner.affinity.Bind("resp_1", "ghost", time.Hour)
	result := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(context.Background(), "standard", responsesRequest("resp_1"))
		result <- callErr
	}()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case provider := <-started:
			seen[provider] = true
		case <-time.After(time.Second):
			t.Fatalf("stale mapping did not fall back to the pool: %#v", seen)
		}
	}
	close(release)
	if callErr := <-result; callErr != nil {
		t.Fatalf("stale affinity mapping failed the request: %v", callErr)
	}
	if _, ok := runner.affinity.Lookup("resp_1"); ok {
		t.Fatal("stale mapping was not dropped")
	}
}

// ---------------------------------------------------------------------------
// f7-10: route-native-provider mapping (map action, exact catalogs, fallback
// through model_not_found, and per-provider native aliases).
// ---------------------------------------------------------------------------

// catalogServer returns a provider-scoped catalog serving the given model ids.
func catalogServer(t *testing.T, ids ...string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(writer, `{"object":"list","data":[%s]}`, func() string {
			items := make([]string, 0, len(ids))
			for _, id := range ids {
				items = append(items, `{"id":"`+id+`"}`)
			}
			return strings.Join(items, ",")
		}())
	}))
	return server
}

// compiledWithCatalogs builds a compiled config whose catalog sources are set
// directly so tests can prove exact native validation without real HTTP. It
// returns the shared catalog instance so the runner uses the same snapshots.
func compiledWithCatalogs(t *testing.T, rules []policy.Rule, catalogs map[string][]string) (*config.CompiledConfig, *subsystem.Catalog) {
	t.Helper()
	cfg := configtest.TestConfig()
	cfg.Rules = rules
	compiled, err := config.PrepareAndCompile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sources := make(map[string]subsystem.CatalogSource, len(catalogs))
	for providerID, ids := range catalogs {
		sources[providerID] = subsystem.CatalogSource{Required: true, Validate: true, Lister: model.ModelListFunc(func(context.Context) ([]model.ModelInfo, error) {
			models := make([]model.ModelInfo, 0, len(ids))
			for _, id := range ids {
				models = append(models, model.ModelInfo{ID: id})
			}
			return models, nil
		})}
	}
	catalog := subsystem.NewCatalogWithSources(sources)
	if failures := catalog.Refresh(context.Background()); len(failures) != 0 {
		t.Fatalf("catalog refresh failed: %v", failures)
	}
	return compiled, catalog
}

func TestMapGivesDifferentProvidersDifferentNatives(t *testing.T) {
	rules := []policy.Rule{
		policytest.FilterModel("standard", "standard"),
		policytest.FilterProvider("standard", "a"),
		policytest.MapRuleHelper("standard", "native-a"),
		policytest.FilterProvider("standard", "b"),
		policytest.MapRuleHelper("standard", "native-b"),
		policytest.RankRuleHelper("standard"),
		policytest.RaceRuleHelper("standard", 2),
	}
	compiled, catalog := compiledWithCatalogs(t, rules, map[string][]string{"a": {"native-a"}, "b": {"native-b"}})
	called := make(chan model.Target, 2)
	release := make(chan struct{})
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		called <- target
		<-release
		if target.Provider == "a" {
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		}
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	result := make(chan *model.CallError, 1)
	go func() {
		_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
		result <- callErr
	}()
	dispatched := map[string]string{}
	for len(dispatched) < 2 {
		select {
		case target := <-called:
			dispatched[target.Provider] = target.Model
		case <-time.After(time.Second):
			t.Fatalf("both mapped providers did not dispatch: %#v", dispatched)
		}
	}
	if dispatched["a"] != "native-a" || dispatched["b"] != "native-b" {
		t.Fatalf("each provider must receive its own mapped native: %#v", dispatched)
	}
	close(release)
	if callErr := <-result; callErr != nil {
		t.Fatalf("route failed: %v", callErr)
	}
}

func TestModelNotFoundTriggersExplicitFallback(t *testing.T) {
	// Provider a's snapshot lacks the primary alias but carries the fallback
	// alias; provider b lacks both. All primary targets locally fail
	// model_not_found, which must activate the fallback subroute and dispatch
	// its target with the subroute's own native.
	compiled, catalog := compiledWithCatalogs(t, []policy.Rule{
		policytest.FilterModel("standard", "standard"),
		policytest.FilterProvider("standard", "a", "b"),
		policytest.MapRuleHelper("standard", "alias-a"),
		policytest.RankRuleHelper("standard"),
		policytest.RaceRuleHelper("standard", 2),
		policytest.FallbackRuleHelper("standard", "standard.fallback"),
		policytest.FilterError("standard.fallback", "model_not_found"),
		policytest.FilterProvider("standard.fallback", "a"),
		policytest.MapRuleHelper("standard.fallback", "alias-b"),
		policytest.RankRuleHelper("standard.fallback"),
		policytest.RaceRuleHelper("standard.fallback", 1),
	}, map[string][]string{"a": {"alias-b"}, "b": {"unrelated"}})
	var mu sync.Mutex
	var called []model.Target
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		called = append(called, target)
		mu.Unlock()
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("fallback did not recover: %v", callErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "a" {
		t.Fatalf("fallback winner mismatch: %s", body)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(called) != 1 {
		t.Fatalf("expected exactly one upstream call (fallback a with alias-b), got %#v", called)
	}
	if got := called[0]; got.Provider != "a" || got.Model != "alias-b" {
		t.Fatalf("fallback must use the mapped native of its own route: %#v", got)
	}
}

func TestModelNotFoundWithMatchingRetryStaysBounded(t *testing.T) {
	// All primary targets fail model_not_found and the retry subroute opts in:
	// the unused provider policy keeps the calls bounded and no provider is
	// ever dispatched twice.
	rules := append(policytest.EntryRules([]string{"a", "b", "c"}, 2),
		policytest.RetryRuleHelper("standard", "standard.retry", 1),
		semaphoreRule("standard", 4, 3, 1))
	rules = append(rules, retryRulesUnused("standard", []string{"model_not_found"}, []string{"a", "b", "c"}, 1)...)
	compiled, catalog := compiledWithCatalogs(t, rules, map[string][]string{"a": {"other"}, "b": {"other"}, "c": {"other"}})
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorModelNotFound {
		t.Fatalf("expected model_not_found after bounded retry, got %v", callErr)
	}
	if calls.Load() != 0 {
		t.Fatalf("catalog-rejected targets were dispatched upstream: %d calls", calls.Load())
	}
}

func TestModelNotFoundNeverSelectsUnrelatedModel(t *testing.T) {
	compiled, catalog := compiledWithCatalogs(t, policytest.EntryRules([]string{"a"}, 1), map[string][]string{"a": {"alpha", "zeta"}})
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr == nil || callErr.Class != model.ErrorModelNotFound {
		t.Fatalf("expected model_not_found, got %v (never substitute alpha/zeta)", callErr)
	}
	if calls.Load() != 0 {
		t.Fatalf("unrelated model was dispatched to upstream: %d calls", calls.Load())
	}
}

func TestDualAliasFallbackUsesSameProviderOnce(t *testing.T) {
	// Hyperfusion-style scenario: the provider appears in the entry route with
	// one alias and in the fallback subroute with a second alias. When the
	// entry alias is locally absent, the fallback reaches the same provider
	// once with its other native; the per-provider budget is not burned by the
	// pre-validated entry target.
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		semaphoreRule("standard", 4, 3, 1),
		policytest.FallbackRuleHelper("standard", "standard.fallback"),
		policytest.FilterError("standard.fallback", "model_not_found", "5xx"),
		policytest.FilterProvider("standard.fallback", "a"),
		policytest.MapRuleHelper("standard.fallback", "gonka/deepseek-ai/DeepSeek-V4"),
		policytest.RankRuleHelper("standard.fallback"),
		policytest.RaceRuleHelper("standard.fallback", 1),
	)
	compiled, catalog := compiledWithCatalogs(t, rules, map[string][]string{
		"a": {"gonka/deepseek-ai/DeepSeek-V4"},
		"b": {"deepseek-ai/DeepSeek-V3"},
	})
	var mu sync.Mutex
	var called []model.Target
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		called = append(called, target)
		mu.Unlock()
		return successBody(target.Provider), nil
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("dual-alias fallback failed: %v", callErr)
	}
	mu.Lock()
	if len(called) != 1 {
		t.Fatalf("expected exactly one upstream call, got %#v", called)
	}
	if got := called[0]; got.Provider != "a" || got.Model != "gonka/deepseek-ai/DeepSeek-V4" {
		t.Fatalf("fallback must use the mapped native of its own stage once: %#v", got)
	}
	mu.Unlock()
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "a" {
		t.Fatalf("fallback winner mismatch: %s", body)
	}
}

// ---------------------------------------------------------------------------
// nested explicit transitions
// ---------------------------------------------------------------------------

func TestNestedTransitionStandardFallbackThenRetry(t *testing.T) {
	// standard → standard.fallback → standard.fallback.retry is just a graph of
	// named routes compiled by the same mechanism; the fallback subroute has
	// its own retry target.
	var order []string
	rules := append(policytest.EntryRules([]string{"a", "b"}, 2),
		policytest.FallbackRuleHelper("standard", "standard.fallback"),
		// fallback subroute
		policytest.FilterError("standard.fallback", "5xx"),
		policytest.FilterProvider("standard.fallback", "c"),
		policytest.MapRuleHelper("standard.fallback", "native-model"),
		policytest.RankRuleHelper("standard.fallback"),
		policytest.RaceRuleHelper("standard.fallback", 1),
		// fallback subroute retries the same provider without the unused policy
		policytest.RetryRuleHelper("standard.fallback", "standard.fallback.retry", 1),
		policytest.FilterError("standard.fallback.retry", "5xx"),
		policytest.FilterProvider("standard.fallback.retry", "c"),
		policytest.MapRuleHelper("standard.fallback.retry", "native-model"),
		policytest.RankRuleHelper("standard.fallback.retry"),
		policytest.RaceRuleHelper("standard.fallback.retry", 1),
	)
	compiled := configtest.RulesConfig(t, 3, rules)
	var mu sync.Mutex
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		mu.Lock()
		order = append(order, target.Provider)
		mu.Unlock()
		switch target.Provider {
		case "a", "b":
			return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
		case "c":
			if len(order) < 4 {
				return nil, &model.CallError{Class: model.ErrorUpstream, Status: 503}
			}
			return successBody("c"), nil
		}
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 500}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	body, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("nested fallback→retry did not recover: %v", callErr)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 || order[2] != "c" || order[3] != "c" {
		t.Fatalf("unexpected nested transition order: %#v", order)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload["winner"] != "c" {
		t.Fatalf("unexpected winner: %s", body)
	}
}

func TestSmart404FallbackToUnusedCarrier(t *testing.T) {
	// Mirrors the `smart` (GLM-5.3-Flash) topology: the entry route races one
	// provider chosen by round_robin from the full universe. A provider that
	// advertises GLM in its catalog but rejects the upstream call with 404 is
	// selected; the retry subroute's error filter excludes 404/model_not_found
	// (so retry does not fire) and the hedge is latency-only (abandoned on a
	// fast terminal failure). The explicit fallback to the unused exact-ID
	// carriers is the only transition that rescues a fast 404: it must skip the
	// just-failed provider (it is marked used after the upstream call) and hand
	// the request to a carrier that actually serves GLM.
	//
	// Providers a..c: `a` is the non-carrier that 404s upstream; `b`, `c` are
	// exact-ID carriers. Entry route picks `a` first via round_robin cursor 0.
	rules := []policy.Rule{
		policytest.FilterModel("smart", "smart"),
		policytest.FilterProvider("smart", "a", "b", "c"),
		policytest.MapRuleHelper("smart", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart"),
		policytest.RaceRuleHelper("smart", 1),
		// retry excludes 404/model_not_found exactly like primaryRules.
		policytest.RetryRuleHelper("smart", "smart.retry", 2),
		policytest.HedgeRuleHelper("smart", "smart.hedge"),
		policytest.FallbackRuleHelper("smart", "smart.fallback"),
		// retry subroute: applies only to non-404 failures, re-selects unused.
		policytest.FilterError("smart.retry", "429", "5xx", "timeout", "connection_error", "invalid_response"),
		policytest.FilterProviderUnused("smart.retry", "a", "b", "c"),
		policytest.MapRuleHelper("smart.retry", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart.retry"),
		policytest.RaceRuleHelper("smart.retry", 1),
		// hedge subroute: latency-only, unused.
		policytest.FilterProviderUnused("smart.hedge", "a", "b", "c"),
		policytest.MapRuleHelper("smart.hedge", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart.hedge"),
		policytest.RaceRuleHelper("smart.hedge", 1),
		// fallback subroute: admits 404/model_not_found and re-routes through
		// unused carriers.
		policytest.FilterError("smart.fallback", "404", "model_not_found", "429", "5xx", "timeout", "connection_error", "invalid_response"),
		policytest.FilterProviderUnused("smart.fallback", "b", "c"),
		policytest.MapRuleHelper("smart.fallback", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart.fallback"),
		policytest.RaceRuleHelper("smart.fallback", 1),
	}
	compiled := configtest.RulesConfig(t, 3, rules)
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		switch target.Provider {
		case "b", "c":
			return successBody(target.Provider), nil
		case "a":
			return nil, &model.CallError{Class: model.ErrorNotFound, Status: 404}
		}
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 500}
	}}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	// Force the round_robin cursor to land on `a` first: with a fresh store,
	// cursor 0 picks the first healthy member in pool (priority order a,b,c).
	body, callErr := runner.Run(context.Background(), "smart", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("smart fallback did not recover from upstream 404: %v", callErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || (payload["winner"] != "b" && payload["winner"] != "c") {
		t.Fatalf("fallback winner must be a carrier b/c, got %s", body)
	}
	// Exactly 2 upstream calls: the failed `a` and one carrier. The retry must
	// not fire (404 excluded) and the hedge must not add a third call (fast
	// terminal failure abandons it).
	if calls.Load() != 2 {
		t.Fatalf("expected 2 upstream calls (a 404, one carrier), got %d", calls.Load())
	}
}

func TestSmartModelNotFoundPreFailedThenUnusedFallback(t *testing.T) {
	// A provider whose catalog snapshot does not (yet) carry the exact native
	// ID is rejected locally as model_not_found before any upstream call and is
	// NOT marked used. With round_robin landing on that provider first, the
	// fallback's unused policy must still reach a real carrier (the pre-failed
	// provider is not a receiver, but the other carriers are).
	//
	// `a` catalog-rejected (no GLM), `b` carrier, `c` carrier.
	rules := []policy.Rule{
		policytest.FilterModel("smart", "smart"),
		policytest.FilterProvider("smart", "a", "b", "c"),
		policytest.MapRuleHelper("smart", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart"),
		policytest.RaceRuleHelper("smart", 1),
		policytest.RetryRuleHelper("smart", "smart.retry", 2),
		policytest.FallbackRuleHelper("smart", "smart.fallback"),
		policytest.FilterError("smart.retry", "429", "5xx", "timeout", "connection_error", "invalid_response"),
		policytest.FilterProviderUnused("smart.retry", "a", "b", "c"),
		policytest.MapRuleHelper("smart.retry", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart.retry"),
		policytest.RaceRuleHelper("smart.retry", 1),
		policytest.FilterError("smart.fallback", "404", "model_not_found", "429", "5xx", "timeout", "connection_error", "invalid_response"),
		policytest.FilterProviderUnused("smart.fallback", "b", "c"),
		policytest.MapRuleHelper("smart.fallback", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart.fallback"),
		policytest.RaceRuleHelper("smart.fallback", 1),
	}
	compiled, catalog := compiledWithCatalogs(t, rules, map[string][]string{
		"a": {"some-other-model"}, // has a catalog, but not GLM → local model_not_found
		"b": {"zai-org/GLM-5.3-Flash"},
		"c": {"zai-org/GLM-5.3-Flash"},
	})
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		if target.Provider == "b" || target.Provider == "c" {
			return successBody(target.Provider), nil
		}
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 500}
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	body, callErr := runner.Run(context.Background(), "smart", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("model_not_found did not fall back to an unused carrier: %v", callErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || (payload["winner"] != "b" && payload["winner"] != "c") {
		t.Fatalf("fallback winner must be a carrier b/c, got %s", body)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected exactly one upstream call (the carrier), got %d", calls.Load())
	}
}

func TestParallelRaceWholePoolHungCarrierDoesNotBlock(t *testing.T) {
	// Mirrors the `smart` fix: entry race count 0 (whole universe). A carrier
	// that is catalog-rejected pre-fails locally (no upstream); the valid
	// carriers race in parallel, and a healthy carrier's first meaningful token
	// wins even while another carrier hangs forever. This is what fixes the 504
	// timeout when a single GLM carrier hangs for the whole route deadline.
	rules := []policy.Rule{
		policytest.FilterModel("smart", "smart"),
		policytest.FilterProvider("smart", "a", "b", "c"),
		policytest.MapRuleHelper("smart", "zai-org/GLM-5.3-Flash"),
		policytest.RankRuleHelper("smart"),
		policytest.RaceRuleHelper("smart", 0),
	}
	compiled, catalog := compiledWithCatalogs(t, rules, map[string][]string{
		"a": {"unrelated"},                  // catalog-rejected, skipped locally
		"b": {"zai-org/GLM-5.3-Flash"},      // healthy carrier, fast
		"c": {"zai-org/GLM-5.3-Flash", "x"}, // hung carrier
	})
	var calls atomic.Int32
	executor := &fakeExecutor{do: func(_ context.Context, target model.Target, _ model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		if target.Provider == "b" {
			time.Sleep(20 * time.Millisecond)
			return successBody("b"), nil
		}
		if target.Provider == "c" {
			select {} // never returns: the hang that used to cause the 504
		}
		return nil, &model.CallError{Class: model.ErrorInvalid, Status: 500}
	}}
	runner := NewRunner(compiled.RoutingPlan(), catalog, executor)
	started := time.Now()
	outcome, callErr := runner.RunWithResult(context.Background(), "smart", model.ExecuteRequest{Kind: model.RequestChat})
	if callErr != nil {
		t.Fatalf("hung carrier blocked the request: %v", callErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(outcome.Body, &payload); err != nil || payload["winner"] != "b" {
		t.Fatalf("winner must be the fast carrier b, got %s", outcome.Body)
	}
	if elapsed := time.Since(started); elapsed >= time.Second {
		t.Fatalf("request waited for a hung carrier: %s", elapsed)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 upstream calls (b,c), got %d", calls.Load())
	}
}

func TestCooldownExponentialBackoffAndProviderScope(t *testing.T) {
	compiled := configtest.RaceOnlyConfig(t)
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) {
		return successBody("a"), nil
	}})
	now := time.Unix(1_700_000_000, 0)
	runner.now = func() time.Time { return now }

	// First 402 cools provider across all models for 10m.
	runner.record(context.Background(), "a", "model-x", &model.CallError{Class: model.ErrorUpstream, Status: 402})
	if got := runner.cooldownUntil("a", "model-y").Sub(now); got != 10*time.Minute {
		t.Fatalf("first 402 provider-wide cooldown = %v, want 10m", got)
	}
	// Second consecutive 402 doubles cooldown to 20m.
	runner.record(context.Background(), "a", "model-x", &model.CallError{Class: model.ErrorUpstream, Status: 402})
	if got := runner.cooldownUntil("a", "model-y").Sub(now); got != 20*time.Minute {
		t.Fatalf("second 402 provider-wide cooldown = %v, want 20m", got)
	}
	// Success resets streak and clears provider-wide cooldown.
	runner.record(context.Background(), "a", "model-y", nil)
	if until := runner.cooldownUntil("a", "model-x"); !until.IsZero() {
		t.Fatalf("success must clear provider-wide cooldown, got %v", until)
	}
	runner.record(context.Background(), "a", "model-x", &model.CallError{Class: model.ErrorUpstream, Status: 402})
	if got := runner.cooldownUntil("a", "model-x").Sub(now); got != 10*time.Minute {
		t.Fatalf("after reset, 402 cooldown = %v, want 10m", got)
	}
}

func TestDynamicAdmissionCapacityExcludesCoolingProviders(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 1),
		&policy.AdmissionRule{RuleBase: policy.RuleBase{Route: "standard", Action: policy.ActionAdmission}, MaxInFlight: 20, Dynamic: true},
	)
	compiled := configtest.RulesConfig(t, 2, rules)
	pa := compiled.Providers["a"]
	pa.MaxConcurrent = 4
	compiled.Providers["a"] = pa
	pb := compiled.Providers["b"]
	pb.MaxConcurrent = 6
	compiled.Providers["b"] = pb

	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) {
		return successBody("a"), nil
	}})
	entry := runner.plan.Models["standard"]
	if got := runner.dynamicRouteCapacity(entry); got != 10 {
		t.Fatalf("healthy dynamic capacity = %d, want 10", got)
	}

	runner.record(context.Background(), "a", "native-model", &model.CallError{Class: model.ErrorUpstream, Status: 402})
	if got := runner.dynamicRouteCapacity(entry); got != 6 {
		t.Fatalf("dynamic capacity with cooling provider a = %d, want 6", got)
	}
}

func TestDynamicAdmissionCapacityFallsBackWhenAllNonCoolingUnhealthy(t *testing.T) {
	rules := []policy.Rule{
		policytest.FilterModel("standard", "standard"),
		policytest.FilterProvider("standard", "a", "b"),
		policytest.MapRuleHelper("standard", "native-model"),
		policytest.RankRuleHelper("standard"),
		policytest.BalanceRuleCustom("standard", func(b *policy.BalanceRule) {
			b.Strategy = "expected-ttft"
			b.Window = policy.Duration{Duration: 5 * time.Minute}
			b.ErrorBudget = 0.2
		}),
		policytest.RaceRuleHelper("standard", 1),
		&policy.AdmissionRule{RuleBase: policy.RuleBase{Route: "standard", Action: policy.ActionAdmission}, MaxInFlight: 20, Dynamic: true},
	}
	compiled := configtest.RulesConfig(t, 2, rules)
	pa := compiled.Providers["a"]
	pa.MaxConcurrent = 4
	compiled.Providers["a"] = pa
	pb := compiled.Providers["b"]
	pb.MaxConcurrent = 6
	compiled.Providers["b"] = pb

	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) {
		return successBody("a"), nil
	}})
	entry := runner.plan.Models["standard"]

	// Put both non-cooling providers above error_budget (0.2) without putting them in cooldown.
	runner.observeProviderOutcome("a", &model.CallError{Class: model.ErrorTimeout, Status: 504}, time.Second)
	runner.observeProviderOutcome("b", &model.CallError{Class: model.ErrorTimeout, Status: 504}, time.Second)

	// Capacity limits halved once (4->2, 6->3); route must fail-open to sum non-cooling capacity (2+3=5), not serialize to 1.
	if got := runner.dynamicRouteCapacity(entry); got != 5 {
		t.Fatalf("dynamic capacity fail-open = %d, want 5", got)
	}
}

func TestRouteTimeoutRecordsHealthAndCapacity(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 1),
		&policy.TimeoutRule{RuleBase: policy.RuleBase{Route: "standard", Action: policy.ActionTimeout}, Duration: policy.Duration{Duration: 25 * time.Millisecond}},
	)
	compiled := configtest.RulesConfig(t, 2, rules)
	pa := compiled.Providers["a"]
	pa.MaxConcurrent = 4
	compiled.Providers["a"] = pa

	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{
		do: func(ctx context.Context, target model.Target, req model.ExecuteRequest) ([]byte, *model.CallError) {
			<-ctx.Done()
			return nil, &model.CallError{Class: model.ErrorCancelled, Status: 499}
		},
	})
	_, callErr := runner.Run(context.Background(), "standard", model.ExecuteRequest{})
	if callErr == nil || callErr.Class != model.ErrorTimeout {
		t.Fatalf("expected route timeout error, got %#v", callErr)
	}
	if health := runner.scores.Health("a", 5*time.Minute, 0.2); health != 0 {
		t.Fatalf("expected provider a health=0 after route timeout, got %v", health)
	}
	if lim := runner.capacity.Limit("a"); lim != 2 {
		t.Fatalf("expected provider a effective capacity halved to 2, got %d", lim)
	}
}

func TestDynamicProviderWithoutMaxConcurrentUsesAdaptiveLimits(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a", "b"}, 1),
		&policy.AdmissionRule{RuleBase: policy.RuleBase{Route: "standard", Action: policy.ActionAdmission}, Dynamic: true, ReserveInteractive: 2},
	)
	compiled := configtest.RulesConfig(t, 2, rules)
	for id, p := range compiled.Providers {
		p.MaxConcurrent = 0
		compiled.Providers[id] = p
	}
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{do: func(context.Context, model.Target, model.ExecuteRequest) ([]byte, *model.CallError) {
		return successBody("a"), nil
	}})
	if got := runner.capacity.Limit("a"); got != 4 {
		t.Fatalf("initial dynamic capacity for a = %d, want 4", got)
	}
	// Two providers at 4 each = 8, minus reserve_interactive 2 = 6 batch slots.
	if got := runner.BatchCapacity("standard"); got != 6 {
		t.Fatalf("BatchCapacity = %d, want 6", got)
	}
	// Repeated timeouts halve a to floor 2 (not 1).
	now := time.Unix(1_700_000_000, 0)
	runner.capacity = subsystem.NewProviderCapacityWithClock(runner.metrics, func() time.Time { return now })
	runner.observeProviderOutcome("a", &model.CallError{Class: model.ErrorTimeout, Status: 504}, time.Second)
	now = now.Add(10 * time.Second)
	runner.observeProviderOutcome("a", &model.CallError{Class: model.ErrorTimeout, Status: 504}, time.Second)
	if got := runner.capacity.Limit("a"); got != 2 {
		t.Fatalf("dynamic floor after repeated timeouts = %d, want 2", got)
	}
}

func TestEffectiveRouteTimeoutBackgroundFloor(t *testing.T) {
	rules := append(policytest.EntryRules([]string{"a"}, 1),
		&policy.TimeoutRule{RuleBase: policy.RuleBase{Route: "standard", Action: policy.ActionTimeout}, Duration: policy.Duration{Duration: 3 * time.Minute}},
	)
	compiled := configtest.RulesConfig(t, 1, rules)
	runner := NewRunner(compiled.RoutingPlan(), subsystem.NewCatalog(compiled), &fakeExecutor{})
	fixedNow := time.Unix(1_700_000_000, 0)
	runner.now = func() time.Time { return fixedNow }

	if got := runner.EffectiveRouteTimeout(context.Background(), "standard"); got != 3*time.Minute {
		t.Fatalf("normal EffectiveRouteTimeout = %v, want 3m", got)
	}
	bgCtx := model.WithPriority(context.Background(), model.PriorityBackground)
	if got := runner.EffectiveRouteTimeout(bgCtx, "standard"); got != 5*time.Minute {
		t.Fatalf("background EffectiveRouteTimeout = %v, want 5m", got)
	}
	run := runner.NewRequestRun(bgCtx, "standard")
	if got := run.budget.deadline.Sub(fixedNow); got != 5*time.Minute {
		t.Fatalf("NewRequestRun background budget deadline = %v, want 5m", got)
	}
}

// warmHedge supplies successful branch observations without sleeping or changing policy.
func warmHedge(runner *Runner, native string, stream bool, latency time.Duration, providers ...string) {
	for _, provider := range providers {
		for i := 0; i < 20; i++ {
			runner.hedgeLatency.Begin(provider, native, stream).Success(latency)
		}
	}
}
