package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mytecor/llm-gateway/client"
	"github.com/mytecor/llm-gateway/internal/config"
	"github.com/mytecor/llm-gateway/internal/model"
	"github.com/mytecor/llm-gateway/internal/policy"
	"github.com/mytecor/llm-gateway/internal/scheduler"
	"github.com/mytecor/llm-gateway/internal/subsystem"
	"github.com/mytecor/llm-gateway/internal/telemetry"
)

func TestGatewayBatchResumesAndKeepsResultsScoped(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	cfg := strictConfig()
	cfg.ClientAPIKeys = []config.ClientKey{{ID: "owner", Key: "key"}, {ID: "other", Key: "other-key"}}
	cfg.Batch = &config.BatchConfig{
		Clients: []string{"owner", "other"}, Model: "standard", Prefix: "fixture", StateDir: filepath.Join(t.TempDir(), "state"),
		Routes: map[string]config.BatchRoute{"standard": {Backend: "gateway"}},
	}
	compiled, err := config.PrepareAndCompile(cfg)
	if err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	var interrupted atomic.Bool
	interrupted.Store(true)
	blocked := make(chan struct{}, 1)
	exec := &fakeExecutor{do: func(ctx context.Context, _ model.Target, req model.ExecuteRequest) ([]byte, *model.CallError) {
		calls.Add(1)
		if req.Kind != model.RequestChat || !req.Serial || model.RequestPriority(ctx) != model.PriorityBackground {
			t.Error("gateway batch bypassed background serial Chat execution")
			return nil, &model.CallError{Status: 400, Class: model.ErrorInvalid}
		}
		var body struct{ Messages []struct{ Content string } }
		_ = json.Unmarshal(req.Body, &body)
		switch body.Messages[len(body.Messages)-1].Content {
		case "interrupt":
			if interrupted.Load() {
				blocked <- struct{}{}
				<-ctx.Done()
				return nil, &model.CallError{Status: 499, Class: model.ErrorCancelled}
			}
		case "reject":
			return nil, &model.CallError{Status: 400, Class: model.ErrorInvalid}
		}
		return strictCompletion(`{"value":42}`), nil
	}}

	start := func() (*client.Client, *client.Client, func()) {
		catalog := subsystem.NewCatalog(compiled)
		met := telemetry.NewMetrics()
		runner := scheduler.New(compiled.RoutingPlan(), scheduler.Dependencies{
			Catalog: catalog, Executor: exec, Metrics: met, Admission: subsystem.NewAdmissionController(met, time.Now),
		})
		handler := NewServer(compiled, catalog, runner)
		if err := handler.EnableBatch(exec); err != nil {
			t.Fatal(err)
		}
		stopWorker := handler.StartBatchWorker(ctx)
		api := httptest.NewServer(handler)
		owner, _ := client.New(api.URL, "key")
		other, _ := client.New(api.URL, "other-key")
		return owner, other, func() { stopWorker(); api.Close(); runner.Close() }
	}
	owner, other, stop := start()
	defer func() { stop() }()
	submit := func(items []client.BatchItem) string {
		t.Helper()
		workspace, err := owner.PrepareBatch(ctx, "standard")
		if err != nil {
			t.Fatal(err)
		}
		batch, err := owner.SubmitChatBatch(ctx, workspace.ID, func(yield func(client.BatchItem) bool) {
			for _, item := range items {
				if !yield(item) {
					return
				}
			}
		})
		if err != nil || batch.ID != workspace.ID {
			t.Fatalf("submit %v %v", batch, err)
		}
		return workspace.ID
	}
	schema := json.RawMessage(`{"type":"object","properties":{"value":{"type":"integer"}},"required":["value"],"additionalProperties":false}`)
	items := []client.BatchItem{
		{CustomID: "first", Request: client.ChatRequest{Model: "standard", User: "ok"}, StrictSchema: schema, SchemaName: "value"},
		{CustomID: "second", Request: client.ChatRequest{Model: "standard", User: "interrupt"}, StrictSchema: schema, SchemaName: "value"},
		{CustomID: "third", Request: client.ChatRequest{Model: "standard", User: "reject"}, StrictSchema: schema, SchemaName: "value"},
	}
	id := submit(items)
	var failure *client.Error
	if _, err := other.GetBatch(ctx, id); !errors.As(err, &failure) || failure.Status != 404 {
		t.Fatalf("cross-client access: %v", err)
	}
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("row was never dispatched")
	}
	stop()
	stop = func() {}
	interrupted.Store(false)
	owner, _, stop = start()
	for {
		batch, err := owner.GetBatch(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if batch.Status == "completed" {
			rows := 0
			for row, err := range owner.StreamBatchResults(ctx, batch.OutputFileID) {
				if err != nil {
					t.Fatal(err)
				}
				rows++
				if row.CustomID == "third" {
					if row.Error == nil || row.Error.Code != "gateway_batch_permanent" {
						t.Fatalf("unexpected error row: %+v", row)
					}
				} else if row.Content != `{"value":42}` {
					t.Fatalf("unexpected output: %+v", row)
				}
			}
			if rows != len(items) || calls.Load() < 4 || calls.Load() > 6 {
				t.Fatalf("rows=%d, calls=%d", rows, calls.Load())
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("batch did not finish")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestGatewayBatchUsesFullProviderCapacityAndYieldsToRealtime(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cfg := strictConfig()
	cfg.Providers[0].MaxConcurrent = 8
	cfg.Rules = nil
	zero := 0
	maxPending := 8
	cfg.Models = map[string]policy.ModelSpec{
		"standard": {
			Timeout: config.Duration{Duration: 5 * time.Second},
			Budget:  &policy.BudgetSpec{MaxCalls: 1, MaxInFlight: 1, MaxCallsPerProvider: 1, MaxHedges: &zero},
			Admission: &policy.AdmissionSpec{
				MaxInFlight:        8,
				ReserveInteractive: 2,
				MaxPending:         &maxPending,
			},
			Tiers: []policy.TierSpec{{Targets: []policy.TargetSpec{{Provider: "a", Native: "m"}}}},
		},
	}
	cfg.ClientAPIKeys = []config.ClientKey{{ID: "owner", Key: "key"}}
	cfg.Batch = &config.BatchConfig{
		Clients: []string{"owner"}, Model: "standard", Prefix: "fixture", StateDir: filepath.Join(t.TempDir(), "state"),
		Routes: map[string]config.BatchRoute{"standard": {Backend: "gateway"}},
	}
	compiled, err := config.PrepareAndCompile(cfg)
	if err != nil {
		t.Fatal(err)
	}

	releaseBatch := make(chan struct{})
	batchStarted := make(chan struct{}, 8)
	var batchInFlight atomic.Int32
	exec := &fakeExecutor{do: func(ctx context.Context, _ model.Target, req model.ExecuteRequest) ([]byte, *model.CallError) {
		if model.RequestPriority(ctx) == model.PriorityBackground {
			batchInFlight.Add(1)
			batchStarted <- struct{}{}
			select {
			case <-releaseBatch:
			case <-ctx.Done():
				return nil, &model.CallError{Status: 499, Class: model.ErrorCancelled}
			}
			batchInFlight.Add(-1)
			return strictCompletion(`{"value":1}`), nil
		}
		return strictCompletion(`{"value":99}`), nil
	}}

	catalog := subsystem.NewCatalog(compiled)
	met := telemetry.NewMetrics()
	runner := scheduler.New(compiled.RoutingPlan(), scheduler.Dependencies{
		Catalog: catalog, Executor: exec, Metrics: met, Admission: subsystem.NewAdmissionController(met, time.Now),
	})
	defer runner.Close()
	handler := NewServer(compiled, catalog, runner)
	if err := handler.EnableBatch(exec); err != nil {
		t.Fatal(err)
	}
	stopWorker := handler.StartBatchWorker(ctx)
	defer stopWorker()
	api := httptest.NewServer(handler)
	defer api.Close()

	c, _ := client.New(api.URL, "key")
	workspace, err := c.PrepareBatch(ctx, "standard")
	if err != nil {
		t.Fatal(err)
	}
	schema := json.RawMessage(`{"type":"object","properties":{"value":{"type":"integer"}},"required":["value"],"additionalProperties":false}`)
	items := make([]client.BatchItem, 6)
	for i := range items {
		items[i] = client.BatchItem{
			CustomID: "item-" + string(rune('a'+i)),
			Request:  client.ChatRequest{Model: "standard", User: "hi"},
			StrictSchema: schema, SchemaName: "value",
		}
	}
	if _, err := c.SubmitChatBatch(ctx, workspace.ID, func(yield func(client.BatchItem) bool) {
		for _, item := range items {
			if !yield(item) {
				return
			}
		}
	}); err != nil {
		t.Fatal(err)
	}

	// All 6 batch slots (8 total - 2 reserved for realtime) should fill immediately without a static cap of 3.
	for i := 0; i < len(items); i++ {
		select {
		case <-batchStarted:
		case <-ctx.Done():
			t.Fatalf("only %d batch items started concurrently", i)
		}
	}
	if got := batchInFlight.Load(); got != 6 {
		t.Fatalf("batchInFlight=%d, want 6", got)
	}

	// Realtime request must still succeed immediately while all 6 batch slots are busy.
	if _, err := c.Chat(ctx, client.ChatRequest{Model: "standard", User: "realtime"}); err != nil {
		t.Fatalf("realtime chat failed while batch occupied 6 slots: %v", err)
	}

	close(releaseBatch)
	for {
		batch, err := c.GetBatch(ctx, workspace.ID)
		if err != nil {
			t.Fatal(err)
		}
		if batch.Status == "completed" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("batch did not finish")
		case <-time.After(20 * time.Millisecond):
		}
	}
}
