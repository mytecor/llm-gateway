package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mytecor/llm-gateway/driverproto/batch"
)

func TestFindOpenRouterBatchMatchesResultMarkerAcrossPages(t *testing.T) {
	const key = "0123456789abcdef0123456789abcdef"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("recovery sent a mutating request")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/batches":
			query := r.URL.Query()
			if query.Get("created_after") != "940" || query.Get("created_before") != "1900" {
				t.Error("recovery did not restrict the submission window")
			}
			switch query.Get("after") {
			case "":
				fmt.Fprint(w, `{"has_more":true,"last_id":"batch-other","data":[{"id":"batch-other","endpoint":"/v1/chat/completions","status":"completed"}]}`)
			case "batch-other":
				fmt.Fprint(w, `{"has_more":false,"data":[{"id":"batch-match","endpoint":"/v1/chat/completions","status":"completed","request_counts":{"total":2,"completed":1,"failed":1}}]}`)
			default:
				t.Error("wrong pagination cursor")
				w.WriteHeader(http.StatusBadRequest)
			}
		case "/batches/batch-other/results":
			fmt.Fprint(w, `{"data":[{"custom_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-2"}]}`)
		case "/batches/batch-match/results":
			if r.URL.Query().Get("limit") != "1" {
				t.Error("recovery asked for more than one result row")
			}
			fmt.Fprintf(w, `{"data":[{"custom_id":"%s-2","error":{"code":400}}]}`, key)
		case "/batches/batch-match":
			fmt.Fprintf(w, `{"id":"batch-match","status":"completed","results":[{"custom_id":"%s-2","error":{"code":400}},{"custom_id":"%s-1","response":{"status_code":200}}]}`, key, key)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()
	client := &vertexBatchClient{client: upstream.Client()}
	endpoint := upstream.URL + "/batches"
	cmd := batch.Command{Operation: batch.Find, RecoveryKey: key, SubmittedAt: 1000}
	result, callErr := executeOpenRouterBatch(t.Context(), client, endpoint, cmd)
	if callErr != nil || result.Job != "batch-match" || result.State != "JOB_STATE_SUCCEEDED" || result.Successful != "1" || result.Failed != "1" {
		t.Fatalf("recovery returned %+v, %+v", result, callErr)
	}
	cmd.RecoveryKey = "ffffffffffffffffffffffffffffffff"
	if result, callErr := executeOpenRouterBatch(t.Context(), client, endpoint, cmd); callErr != nil || result.Job != "" {
		t.Fatalf("unmatched marker returned %+v, %+v", result, callErr)
	}
	cmd.Operation, cmd.Job, cmd.RecoveryKey = batch.Download, result.Job, key
	cmd.File = filepath.Join(t.TempDir(), "result.jsonl")
	if err := os.WriteFile(cmd.File, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, callErr := executeOpenRouterBatch(t.Context(), client, endpoint, cmd); callErr != nil {
		t.Fatalf("download: %+v", callErr)
	}
	data, err := os.ReadFile(cmd.File)
	if err != nil || strings.Contains(string(data), key) || !strings.Contains(string(data), `"custom_id":"2"`) ||
		!strings.Contains(string(data), `"custom_id":"1"`) {
		t.Fatalf("download did not restore the original row IDs: %s (%v)", data, err)
	}
}
