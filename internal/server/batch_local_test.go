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
			if rows != len(items) || calls.Load() != 4 {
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
