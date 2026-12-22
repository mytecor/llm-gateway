package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mytecor/llm-gateway/client"
	"github.com/mytecor/llm-gateway/driverproto/batch"
	"github.com/mytecor/llm-gateway/internal/config"
	"github.com/mytecor/llm-gateway/internal/model"
)

type batchTestExecutor struct {
	submissions int
	uploaded    map[string]string
	openRouter  bool
	output      string
	prepared    string
	prepareWith string
	rejectOnce  bool
	lostSubmit  bool
	status404   bool
	searches    int
	recoveryKey string
}

func (e *batchTestExecutor) Do(_ context.Context, target model.Target, req model.ExecuteRequest) ([]byte, *model.CallError) {
	var cmd batch.Command
	if req.Kind != model.RequestBatch || !req.SingleAttempt || json.Unmarshal(req.Body, &cmd) != nil {
		return nil, &model.CallError{Status: 500}
	}
	result := batch.Result{Job: "projects/test/locations/global/batchPredictionJobs/123", State: "JOB_STATE_SUCCEEDED"}
	switch cmd.Operation {
	case batch.Upload:
		body, err := os.ReadFile(cmd.File)
		if err != nil {
			return nil, &model.CallError{Status: 500}
		}
		e.uploaded[cmd.Object] = string(body)
		return []byte("{}"), nil
	case batch.Submit:
		e.submissions++
		if e.lostSubmit {
			return nil, &model.CallError{Status: 502, Code: "batch_upstream_unavailable"}
		}
		if e.rejectOnce {
			e.rejectOnce = false
			return nil, &model.CallError{Status: 429, Code: "batch_upstream_rejected"}
		}
		if e.openRouter {
			break
		}
		// Simulate a Vertex job being accepted before its response was lost.
		return nil, &model.CallError{Status: 502, Code: "batch_upstream_unavailable"}
	case batch.Find:
		if e.lostSubmit {
			e.searches++
			if cmd.RecoveryKey == "" || cmd.RecoveryKey != e.recoveryKey || cmd.SubmittedAt <= 0 {
				return nil, &model.CallError{Status: 500}
			}
			if e.searches == 1 {
				return []byte("{}"), nil
			}
		}
	case batch.Status:
		if e.status404 {
			return nil, &model.CallError{Status: http.StatusNotFound, Code: "batch_upstream_rejected"}
		}
	case batch.Prepare:
		body, err := os.ReadFile(cmd.Input)
		if err != nil || !strings.Contains(string(body), "Batch item 1") {
			return nil, &model.CallError{Status: 500}
		}
		e.prepared = string(body)
		e.prepareWith = target.Provider
		e.recoveryKey = cmd.RecoveryKey
	case batch.Download:
		data := "{\"status\":\"\"}\n"
		if e.openRouter {
			data = `{"custom_id":"2","response":{"status_code":200,"request_id":"req-2","body":{"choices":[]}},"error":null}
{"custom_id":"1","response":null,"error":{"message":"provider rejected"}}
`
		}
		if e.output != "" {
			data = e.output
		}
		if err := os.WriteFile(cmd.File, []byte(data), 0o600); err != nil {
			return nil, &model.CallError{Status: 500}
		}
	default:
		return nil, &model.CallError{Status: 500}
	}
	return marshalBatch(result), nil
}

func TestOpenRouterBatchRecoversLostSubmitResponseAfterRestart(t *testing.T) {
	exec := &batchTestExecutor{openRouter: true, lostSubmit: true}
	cfg := &config.CompiledConfig{Raw: config.Config{Batch: &config.BatchConfig{
		Client: "worker", Model: "smart", Prefix: "batch", StateDir: filepath.Join(t.TempDir(), "state"),
		Routes: map[string]config.BatchRoute{"smart": {Provider: "or", Native: "deepseek/model", Backend: "openrouter"}},
	}}, ClientKeys: map[string]string{"worker": "token"}}
	start := func() *Server {
		s := &Server{config: cfg, mux: http.NewServeMux()}
		if err := s.EnableBatch(exec); err != nil {
			t.Fatal(err)
		}
		return s
	}
	srv := start()
	const id = "0123456789abcdef0123456789abcdef"
	const input = `{"endpoint":"/v1/chat/completions","model":"smart","requests":[{"custom_id":"original","body":{"messages":[{"role":"user","content":"hello"}]}}]}`
	request := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer token")
		r.Header.Set("Idempotency-Key", id)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w
	}
	if w := request(http.MethodPost, "/v1/batches", input); w.Code != http.StatusBadGateway {
		t.Fatalf("expected lost create response, got %d, %s", w.Code, w.Body)
	}
	srv = start()
	path := "/v1/batches/" + id + "?include_results=false"
	if w := request(http.MethodGet, path, ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"validating"`) {
		t.Fatalf("pending recovery returned %d, %s", w.Code, w.Body)
	}
	if w := request(http.MethodPost, "/v1/batches", input); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"completed"`) {
		t.Fatalf("recovered submission returned %d, %s", w.Code, w.Body)
	}
	srv = start()
	if w := request(http.MethodGet, path, ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"completed"`) || exec.searches != 2 || exec.submissions != 1 {
		t.Fatalf("persisted recovery returned %d, %s (%d searches, %d creates)", w.Code, w.Body, exec.searches, exec.submissions)
	}
}

func TestInlinePhotoBatchUsesCallerURLAndKeepsIdentity(t *testing.T) {
	exec := &batchTestExecutor{openRouter: true, rejectOnce: true, output: `{"custom_id":"1","response":{"status_code":200,"body":{"choices":[{"finish_reason":"stop","message":{"content":"123"}}]}}}` + "\n"}
	cfg := &config.CompiledConfig{Raw: config.Config{Batch: &config.BatchConfig{
		Client: "worker", Model: "smart", Bucket: "legacy-bucket", StorageProvider: "legacy-storage", Prefix: "batches",
		StateDir: filepath.Join(t.TempDir(), "state"), Routes: map[string]config.BatchRoute{
			"smart": {Provider: "or", Native: "deepseek/model", Backend: "openrouter", ImageProviders: []string{"sail-research"}},
		},
	}}, ClientKeys: map[string]string{"worker": "token"}}
	srv := &Server{config: cfg, mux: http.NewServeMux()}
	if err := srv.EnableBatch(exec); err != nil {
		t.Fatal(err)
	}
	const id = "0123456789abcdef0123456789abcdef"
	request := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer token")
		if method == http.MethodPost {
			r.Header.Set("Idempotency-Key", id)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w
	}
	submit := func(image string) *httptest.ResponseRecorder {
		return request(http.MethodPost, "/v1/batches", `{"endpoint":"/v1/chat/completions","model":"smart","requests":[{"custom_id":"photo-1","body":{"messages":[{"role":"user","content":[{"type":"text","text":"Describe"},{"type":"image_url","image_url":{"url":"`+image+`"}}]}],"response_format":{"type":"json_schema","json_schema":{"name":"caption","strict":true,"schema":{"type":"integer"}}}}}]}`)
	}
	if w := submit("batch-file://photos/item.png"); w.Code != http.StatusBadRequest || exec.submissions != 0 {
		t.Fatalf("managed URL in inline batch: %d, %s", w.Code, w.Body)
	}
	if !inlineBatchImageDataURI("data:image/jpeg;base64,/9j/4AAQ") || !inlineBatchImageDataURI("data:image/png;base64,iVBORw0K") || inlineBatchImageDataURI("data:image/jpeg;base64,") || inlineBatchImageDataURI("data:text/plain;base64,YQ==") {
		t.Fatal("unexpected inlineBatchImageDataURI validation")
	}
	const original = "https://objects.example.test/room.png?signature=first"
	if w := submit(original); w.Code != http.StatusTooManyRequests {
		t.Fatalf("rejected submit: %d, %s", w.Code, w.Body)
	}
	const refreshed = "https://objects.example.test/room.png?signature=refreshed"
	if w := submit(refreshed); w.Code != http.StatusAccepted || !strings.Contains(w.Body.String(), `"id":"`+id+`"`) {
		t.Fatalf("fresh submit: %d, %s", w.Code, w.Body)
	}
	if exec.prepareWith != "or" || !strings.Contains(exec.prepared, refreshed) || strings.Contains(exec.prepared, original) {
		t.Fatal("expected refreshed URL to reach the OpenRouter provider unchanged")
	}
	if w := submit(original); w.Code != http.StatusOK || exec.submissions != 2 {
		t.Fatalf("idempotent replay: %d, %s (%d attempts)", w.Code, w.Body, exec.submissions)
	}
	if w := request(http.MethodGet, "/v1/batches/"+id+"?include_results=false", ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"results":null`) {
		t.Fatalf("status-only: %d, %s", w.Code, w.Body)
	}
	for _, path := range []string{"/v1/batches/" + id, "/v1/files/file-out-" + id + "/content"} {
		w := request(http.MethodGet, path, "")
		if w.Code != http.StatusOK || !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), `"custom_id":"photo-1"`) ||
			!strings.Contains(w.Body.String(), `"content":"123"`) {
			t.Fatalf("results: %d, %s", w.Code, w.Body)
		}
	}
}

func TestOpenAIFileBatchLifecycleWithoutStorage(t *testing.T) {
	executor := &batchTestExecutor{openRouter: true}
	cfg := &config.CompiledConfig{Raw: config.Config{Batch: &config.BatchConfig{
		Client: "catalog", Model: "deepseek", Prefix: "catalog", StateDir: filepath.Join(t.TempDir(), "state"),
		Routes: map[string]config.BatchRoute{"deepseek": {Backend: "openrouter", Provider: "or", Native: "deepseek/model"}},
	}}, ClientKeys: map[string]string{"catalog": "key"}}
	gateway := &Server{config: cfg, mux: http.NewServeMux()}
	if err := gateway.EnableBatch(executor); err != nil {
		t.Fatal(err)
	}
	do := func(method, uri string, body *bytes.Buffer, mime string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, uri, body)
		r.Header.Set("Authorization", "Bearer key")
		r.Header.Set("Content-Type", mime)
		w := httptest.NewRecorder()
		gateway.ServeHTTP(w, r)
		return w
	}
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("purpose", "batch"); err != nil {
		t.Fatal(err)
	}
	input, err := form.CreateFormFile("file", "batch.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two"} {
		_, _ = input.Write([]byte(`{"custom_id":"` + id + `","method":"POST","url":"/v1/chat/completions","body":{"model":"deepseek","messages":[{"role":"user","content":"hello"}]}}` + "\n"))
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	out := do("POST", "/v1/files", &body, form.FormDataContentType())
	var file struct{ ID string }
	if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &file) != nil || file.ID == "" {
		t.Fatalf("create file: %d %s", out.Code, out.Body.String())
	}
	makePayload := func() *bytes.Buffer {
		return bytes.NewBuffer(marshalBatch(map[string]string{"input_file_id": file.ID, "endpoint": "/v1/chat/completions", "completion_window": "24h"}))
	}
	out = do("POST", "/v1/batches", makePayload(), "application/json")
	var job struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		File   string `json:"output_file_id"`
	}
	if out.Code != 202 || json.Unmarshal(out.Body.Bytes(), &job) != nil || job.File == "" || job.Status != "completed" {
		t.Fatalf("create job: %d %s", out.Code, out.Body.String())
	}
	out = do("POST", "/v1/batches", makePayload(), "application/json")
	if out.Code != 200 || executor.submissions != 1 {
		t.Fatalf("create called %d times, status %d", executor.submissions, out.Code)
	}
	out = do("GET", "/v1/files/"+job.File+"/content", &bytes.Buffer{}, "")
	lines := strings.Split(strings.TrimSpace(out.Body.String()), "\n")
	if out.Code != 200 || len(lines) != 2 || !strings.Contains(lines[0], `"custom_id":"two"`) ||
		!strings.Contains(lines[1], `"custom_id":"one"`) || strings.Contains(out.Body.String(), "provider rejected") {
		t.Fatalf("results: %d %s", out.Code, out.Body.String())
	}
}

func (*batchTestExecutor) Stream(context.Context, model.Target, model.ExecuteRequest) (<-chan model.StreamEvent, *model.CallError) {
	return nil, &model.CallError{Status: 500}
}

func (*batchTestExecutor) Close() error { return nil }

func TestBatchRoutesKeepTransfersScopedAndReconcileSubmission(t *testing.T) {
	executor := &batchTestExecutor{uploaded: make(map[string]string)}
	cfg := &config.CompiledConfig{
		Raw: config.Config{Batch: &config.BatchConfig{
			Client: "catalog", Model: "smart", StorageProvider: "vertex",
			Routes: map[string]config.BatchRoute{"smart": {Backend: "vertex", Provider: "vertex", Native: "gemini-3.8-flash"}},
			Bucket: "private-bucket", Prefix: "catalog", StateDir: filepath.Join(t.TempDir(), "state"),
		}},
		ClientKeys: map[string]string{"catalog": "key", "other": "another"},
	}
	newGateway := func() *Server {
		handler := &Server{config: cfg, mux: http.NewServeMux()}
		if err := handler.EnableBatch(executor); err != nil {
			t.Fatal(err)
		}
		return handler
	}
	gateway := newGateway()
	do := func(method, path, key, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		result := httptest.NewRecorder()
		gateway.ServeHTTP(result, req)
		return result
	}
	id := strings.Repeat("a", 32)
	endpoint := "/v1/batches/" + id
	for key, want := range map[string]int{"": 401, "another": 403, "key": 200} {
		if got := do("GET", endpoint+"/input", key, ""); got.Code != want {
			t.Fatalf("input: got %d, want %d", got.Code, want)
		}
	}
	var input struct {
		StoragePrefix string `json:"storage_prefix"`
	}
	if err := json.Unmarshal(do("GET", endpoint+"/input", "key", "").Body.Bytes(), &input); err != nil {
		t.Fatal(err)
	}
	name := "photos/" + strings.Repeat("b", 64) + ".jpg"
	if out := do("PUT", endpoint+"/files/"+name, "key", "image"); out.Code != 204 {
		t.Fatalf("photo upload: %d %s", out.Code, out.Body.String())
	}
	request := func(uri string) string {
		return `{"request":{"contents":[{"role":"user","parts":[{"text":"image"},{"fileData":{"fileUri":"` + uri +
			`","mimeType":"image/jpeg"}}]}],"systemInstruction":{"parts":[{"text":"extract facts"}]},"generationConfig":{"responseMimeType":"application/json","maxOutputTokens":900,"thinkingConfig":{"thinkingLevel":"LOW"}}}}`
	}
	if out := do("PUT", endpoint+"/files/requests.jsonl", "key", request("gs://unrelated-bucket/"+name)); out.Code != 400 {
		t.Fatalf("outside file accepted: %d", out.Code)
	}
	if out := do("PUT", endpoint+"/files/requests.jsonl", "key", request(input.StoragePrefix+"/"+name)); out.Code != 204 {
		t.Fatalf("JSONL upload: %d %s", out.Code, out.Body.String())
	}
	submission := `{"model":"smart","id":"` + id + `"}`
	if out := do("POST", "/v1/batches", "key", submission); out.Code != 502 {
		t.Fatalf("first submit: %d %s", out.Code, out.Body.String())
	}
	gateway = newGateway()
	if out := do("POST", "/v1/batches", "key", submission); out.Code != 200 || executor.submissions != 1 {
		t.Fatalf("resubmit: %d, upstream creates=%d, %s", out.Code, executor.submissions, out.Body.String())
	}
	if out := do("PUT", endpoint+"/files/"+name, "key", "new"); out.Code != 409 {
		t.Fatalf("submitted inputs reopened: %d", out.Code)
	}
	if out := do("GET", endpoint+"/results", "key", ""); out.Code != 200 || out.Body.String() != "{\"status\":\"\"}\n" {
		t.Fatalf("results: %d %s", out.Code, out.Body.String())
	}
}

func TestPreparedChatBatchMediaSchemaAndRetries(t *testing.T) {
	for _, backend := range []string{"vertex", "openrouter"} {
		t.Run(backend, func(t *testing.T) {
			exec := &batchTestExecutor{openRouter: backend == "openrouter", uploaded: map[string]string{}}
			cfg := &config.CompiledConfig{Raw: config.Config{Batch: &config.BatchConfig{
				Clients: []string{"worker", "other"}, Model: "smart", Bucket: "bucket", Prefix: "catalog", StorageProvider: "storage", StateDir: filepath.Join(t.TempDir(), "state"),
				Routes: map[string]config.BatchRoute{"smart": {Backend: backend, Native: "native", Provider: "upstream", ImageProviders: []string{"photos"}}},
			}}, ClientKeys: map[string]string{"worker": "a", "other": "b"}}
			server := &Server{config: cfg, mux: http.NewServeMux()}
			if err := server.EnableBatch(exec); err != nil {
				t.Fatal(err)
			}
			api := httptest.NewServer(server)
			defer api.Close()
			c, err := client.New(api.URL, "a")
			if err != nil {
				t.Fatal(err)
			}
			workspace, err := c.PrepareBatch(t.Context(), "smart")
			if err != nil {
				t.Fatal(err)
			}
			photo, err := c.UploadBatchPhoto(t.Context(), workspace.ID, "image/jpeg", []byte("photo"))
			if err != nil {
				t.Fatal(err)
			}
			item := client.BatchItem{CustomID: "first", Request: client.ChatRequest{Model: "smart", User: "Describe", Parts: []client.Part{{ImageURL: photo}}}, SchemaName: "caption", StrictSchema: json.RawMessage(`{"type":"integer"}`)}
			items := []client.BatchItem{item, item}
			items[1].CustomID = "second"
			other, _ := client.New(api.URL, "b")
			var httpErr *client.Error
			if _, err := other.SubmitChatBatch(t.Context(), workspace.ID, slices.Values(items)); !errors.As(err, &httpErr) || httpErr.Status != 404 {
				t.Fatalf("workspace accessible to another key: %v", err)
			}
			job, err := c.SubmitChatBatch(t.Context(), workspace.ID, slices.Values(items))
			if backend == "vertex" {
				if !errors.As(err, &httpErr) || httpErr.Status != 502 {
					t.Fatalf("expected ambiguous submission: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			job, err = c.SubmitChatBatch(t.Context(), workspace.ID, slices.Values(items))
			if err != nil || job.Status != "completed" || exec.submissions != 1 {
				t.Fatalf("retry: %+v, %v", job, err)
			}
			native := exec.uploaded[batchInputFile]
			if exec.openRouter {
				native = exec.prepared
			}
			if strings.Contains(native, "batch-file://") || !strings.Contains(native, "gs://bucket/catalog/") || !strings.Contains(native, `"responseJsonSchema":{"type":"integer"}`) {
				t.Fatalf("bad provider input %s", native)
			}
			items[1].CustomID = "changed"
			if _, err := c.SubmitChatBatch(t.Context(), workspace.ID, slices.Values(items)); !errors.As(err, &httpErr) || httpErr.Status != 409 {
				t.Fatalf("conflicting metadata accepted: %v", err)
			}
			for _, row := range []struct{ line, content string }{{"2", "false"}, {"1", "123"}} {
				if exec.openRouter {
					exec.output += `{"custom_id":"` + row.line + `","response":{"status_code":200,"body":{"choices":[{"finish_reason":"stop","message":{"content":"` + row.content + `"}}]}}}` + "\n"
				} else {
					exec.output += `{"request":{"contents":[{"parts":[{"text":"[Batch item ` + row.line + `]"}]}]},"response":{"candidates":[{"finishReason":"STOP","content":{"parts":[{"thought":true,"text":"omit"},{"text":"` + row.content + `"}]}}]}}` + "\n"
				}
			}
			var results []client.BatchResult
			for result, err := range c.StreamBatchResults(t.Context(), job.OutputFileID) {
				if err != nil {
					t.Fatal(err)
				}
				results = append(results, result)
			}
			if len(results) != 2 || results[0].CustomID != "second" || results[0].Error == nil || results[0].Error.Code != "invalid_json_schema_output" || results[1].Content != "123" || results[1].FinishReason != "stop" || results[1].CustomID != "first" {
				t.Fatalf("invalid results: %+v", results)
			}
		})
	}
}

func TestOpenRouterBatchStatusMasksInitial404(t *testing.T) {
	exec := &batchTestExecutor{openRouter: true, status404: true}
	stateDir := filepath.Join(t.TempDir(), "state")
	cfg := &config.CompiledConfig{Raw: config.Config{Batch: &config.BatchConfig{
		Client: "worker", Model: "smart", Prefix: "batch", StateDir: stateDir,
		Routes: map[string]config.BatchRoute{"smart": {Provider: "or", Native: "deepseek/model", Backend: "openrouter"}},
	}}, ClientKeys: map[string]string{"worker": "token"}}
	srv := &Server{config: cfg, mux: http.NewServeMux()}
	if err := srv.EnableBatch(exec); err != nil {
		t.Fatal(err)
	}
	const id = "0123456789abcdef0123456789abcdef"
	const input = `{"endpoint":"/v1/chat/completions","model":"smart","requests":[{"custom_id":"photo-1","body":{"messages":[{"role":"user","content":"hello"}]}}]}`
	request := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer token")
		if method == http.MethodPost {
			r.Header.Set("Idempotency-Key", id)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w
	}
	if w := request(http.MethodPost, "/v1/batches", input); w.Code != http.StatusAccepted {
		t.Fatalf("submit returned %d, %s", w.Code, w.Body)
	}
	path := "/v1/batches/" + id + "?include_results=false"
	if w := request(http.MethodGet, path, ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"validating"`) {
		t.Fatalf("fresh 404 should return validating, got %d, %s", w.Code, w.Body)
	}

	// Once OpenRouter propagates the batch, normal status is returned.
	exec.status404 = false
	if w := request(http.MethodGet, path, ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"completed"`) {
		t.Fatalf("propagated status returned %d, %s", w.Code, w.Body)
	}

	// Past the visibility grace period, upstream 404 is forwarded.
	b := &batchServer{settings: *cfg.Raw.Batch}
	rec, err := b.readRecord(id)
	if err != nil {
		t.Fatal(err)
	}
	rec.SubmittedAt = time.Now().Add(-openRouterVisibilityGrace - time.Minute).Unix()
	if err := b.saveRecord(id, rec, false); err != nil {
		t.Fatal(err)
	}
	exec.status404 = true
	if w := request(http.MethodGet, path, ""); w.Code != http.StatusNotFound {
		t.Fatalf("aged 404 should be forwarded, got %d, %s", w.Code, w.Body)
	}
}
