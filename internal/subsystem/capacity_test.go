package subsystem

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mytecor/llm-gateway/internal/model"
	"github.com/mytecor/llm-gateway/internal/telemetry"
)

func TestCapacityPermitReleaseIsIdempotentAndUpdatesMetrics(t *testing.T) {
	metrics := telemetry.NewMetrics()
	c := NewProviderCapacity(metrics)
	c.SetLimit("a", 1)
	permit := c.Acquire("a")
	if permit == nil || c.Acquire("a") != nil {
		t.Fatal("hard provider limit not enforced")
	}
	var before bytes.Buffer
	_ = metrics.WriteExposition(&before)
	if !strings.Contains(before.String(), `llm_requests_in_flight{provider="a"} 1`) {
		t.Fatal("metrics disagree with capacity")
	}
	changed := c.Changed()
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(permit.Release)
	}
	wg.Wait()
	select {
	case <-changed:
	default:
		t.Fatal("release did not wake capacity waiters")
	}
	var after bytes.Buffer
	_ = metrics.WriteExposition(&after)
	if c.Count("a") != 0 || !strings.Contains(after.String(), `llm_requests_in_flight{provider="a"} 0`) {
		t.Fatal("permit released more than once or metrics drifted")
	}
	next := c.Acquire("a")
	if next == nil {
		t.Fatal("released slot was unavailable")
	}
	next.Release()
}

func TestCapacityAIMD(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	c := NewProviderCapacityWithClock(nil, func() time.Time { return now })
	c.SetLimit("a", 8)
	if got := c.Limit("a"); got != 8 {
		t.Fatalf("initial limit = %d, want 8", got)
	}
	// Congestion halves effective limit down to floor 1 when separated by the halve cooldown.
	c.ObserveOutcome("a", &model.CallError{Class: model.ErrorRateLimit, Status: 429})
	if got := c.Limit("a"); got != 4 {
		t.Fatalf("after 429 limit = %d, want 4", got)
	}
	now = now.Add(defaultCapacityHalveCooldown)
	c.ObserveOutcome("a", &model.CallError{Class: model.ErrorTimeout, Status: 504})
	if got := c.Limit("a"); got != 2 {
		t.Fatalf("after 504 limit = %d, want 2", got)
	}
	// 4 consecutive successes gently recover +1 without exceeding configured ceiling.
	for range 4 {
		c.ObserveOutcome("a", nil)
	}
	if got := c.Limit("a"); got != 3 {
		t.Fatalf("after 4 successes limit = %d, want 3", got)
	}
}

func TestCapacityAIMDDebouncesConcurrentFailures(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	c := NewProviderCapacityWithClock(nil, func() time.Time { return now })
	c.SetLimit("a", 16)

	// Burst of concurrent failures within the cooldown window must halve only once.
	for range 5 {
		c.ObserveOutcome("a", &model.CallError{Class: model.ErrorTimeout, Status: 504})
	}
	if got := c.Limit("a"); got != 8 {
		t.Fatalf("after burst within cooldown limit = %d, want 8", got)
	}

	now = now.Add(defaultCapacityHalveCooldown - time.Millisecond)
	c.ObserveOutcome("a", &model.CallError{Class: model.ErrorUpstream, Status: 502})
	if got := c.Limit("a"); got != 8 {
		t.Fatalf("before cooldown elapsed limit = %d, want 8", got)
	}

	now = now.Add(time.Millisecond)
	c.ObserveOutcome("a", &model.CallError{Class: model.ErrorUpstream, Status: 502})
	if got := c.Limit("a"); got != 4 {
		t.Fatalf("after cooldown elapsed limit = %d, want 4", got)
	}
}

func TestCapacityDynamicWithoutConfiguredLimit(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	c := NewProviderCapacityWithClock(nil, func() time.Time { return now })
	if got := c.Limit("dyn"); got != defaultInitialCapacity {
		t.Fatalf("initial dynamic limit = %d, want %d", got, defaultInitialCapacity)
	}
	// Timeouts/5xx step down gently by 25% (at least 1) down to dynamic floor 2.
	c.ObserveOutcome("dyn", &model.CallError{Class: model.ErrorTimeout, Status: 504})
	if got := c.Limit("dyn"); got != 3 {
		t.Fatalf("after first timeout limit = %d, want 3", got)
	}
	now = now.Add(defaultCapacityHalveCooldown)
	c.ObserveOutcome("dyn", &model.CallError{Class: model.ErrorTimeout, Status: 504})
	if got := c.Limit("dyn"); got != 2 {
		t.Fatalf("after second timeout limit = %d, want 2", got)
	}
	now = now.Add(defaultCapacityHalveCooldown)
	c.ObserveOutcome("dyn", &model.CallError{Class: model.ErrorTimeout, Status: 504})
	if got := c.Limit("dyn"); got != 2 {
		t.Fatalf("after third timeout limit = %d, want floor 2", got)
	}
	// Dynamic providers recover +1 after 2 consecutive successes.
	c.ObserveOutcome("dyn", nil)
	c.ObserveOutcome("dyn", nil)
	if got := c.Limit("dyn"); got != 3 {
		t.Fatalf("after 2 successes limit = %d, want 3", got)
	}
	// Explicit 429 halves aggressively and can reach floor 1 for 1-slot providers.
	now = now.Add(defaultCapacityHalveCooldown)
	c.ObserveOutcome("dyn", &model.CallError{Class: model.ErrorRateLimit, Status: 429})
	if got := c.Limit("dyn"); got != 1 {
		t.Fatalf("after 429 limit = %d, want 1", got)
	}
}
