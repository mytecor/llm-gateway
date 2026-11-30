package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	batchproto "github.com/mytecor/llm-gateway/driverproto/batch"
)

func TestBatchStatusTelemetry(t *testing.T) {
	logger, events := captureLogger("info")
	b := &batchServer{logger: logger}
	b.settings.StateDir = t.TempDir()
	b.settings.Client = "apartments-worker"
	const id = "0123456789abcdef0123456789abcdef"
	file := openAIInputFile{IDs: []string{"one", "two", "three"}, At: 123}
	if err := writeImmutable(b.openAIFilePath(id), marshalBatch(file)); err != nil {
		t.Fatal(err)
	}
	out := httptest.NewRecorder()
	b.writeBatchStatus(out, httptest.NewRequest(http.MethodGet, "/", nil), http.StatusOK, id, batchRecord{
		Model: "smart", Backend: "openrouter", Provider: "router",
		Metadata: map[string]string{"note": "private-batch-metadata"},
	}, batchproto.Result{State: "JOB_STATE_PARTIALLY_SUCCEEDED", Successful: "1", Failed: "2", Error: "private-provider-error"})
	var reply struct{ Status string }
	if err := json.Unmarshal(out.Body.Bytes(), &reply); err != nil || reply.Status != "completed" {
		t.Fatalf("batch API status changed: %+v, %v", reply, err)
	}
	logs := events()
	if len(logs) != 1 || logs[0]["batch_status"] != "completed_with_errors" || logs[0]["batch_id"] != id ||
		logs[0]["rows_total"] != float64(3) || logs[0]["rows_completed"] != float64(1) || logs[0]["rows_failed"] != float64(2) ||
		strings.Contains(string(marshalBatch(logs)), "private-") {
		t.Fatalf("batch event: %+v", logs)
	}
	q := newLocalBatchQueue(t.TempDir(), &Server{logger: logger})
	q.observe(&localBatchJob{ID: id, Owner: "apartments-worker", Record: batchRecord{Backend: "gateway", Model: "standard"},
		rows: []localBatchRow{{running: true}, {attempts: 1, due: time.Now().Add(time.Minute)}, {}, {status: 200}}})
	logs = events()
	local := logs[len(logs)-1]
	if local["rows_running"] != float64(1) || local["rows_retrying"] != float64(1) || local["rows_queued"] != float64(1) ||
		local["rows_completed"] != float64(1) {
		t.Fatalf("local batch progress: %+v", local)
	}
}
