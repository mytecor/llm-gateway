package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	batchproto "github.com/mytecor/llm-gateway/driverproto/batch"
	"github.com/mytecor/llm-gateway/internal/model"
	"github.com/mytecor/llm-gateway/internal/structured"
	"github.com/mytecor/llm-gateway/internal/telemetry"
)

const (
	localBatchAttempts = 5
	localBatchWindow   = 24 * time.Hour
)

type localBatchContext struct{}

type localBatchJob struct {
	ID       string      `json:"id,omitempty"`
	Record   batchRecord `json:"record"`
	Owner    string      `json:"owner"`
	Accepted time.Time   `json:"accepted"`

	key   string
	input string
	rows  []localBatchRow
}

type localBatchRow struct {
	id       string
	offset   int64
	length   int
	attempts int
	due      time.Time
	running  bool
	status   int
}

type localBatchProgress struct {
	Attempts int             `json:"attempts"`
	Due      time.Time       `json:"due,omitempty"`
	Status   int             `json:"status,omitempty"`
	Result   json.RawMessage `json:"result,omitempty"`
}

type localBatchQueue struct {
	dir      string
	server   *Server
	mu       sync.Mutex
	jobs     map[string]*localBatchJob
	active   []*localBatchJob
	inFlight map[string]int
	wake     chan struct{}
	wg       sync.WaitGroup
}

func newLocalBatchQueue(dir string, s *Server) *localBatchQueue {
	return &localBatchQueue{dir: dir, server: s, jobs: make(map[string]*localBatchJob),
		inFlight: make(map[string]int), wake: make(chan struct{}, 1)}
}

func (s *Server) StartBatchWorker(ctx context.Context) func() {
	if s.localBatch == nil {
		return func() {}
	}
	q := s.localBatch
	ctx, cancel := context.WithCancel(ctx)
	q.wg.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			q.dispatch(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-q.wake:
			}
		}
	})
	return func() {
		cancel()
		q.wg.Wait()
	}
}

func (q *localBatchQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *localBatchQueue) jobPath(key string) string {
	return filepath.Join(q.dir, "local-batch-"+key+".json")
}

func (q *localBatchQueue) rowPath(key string, index int) string {
	return filepath.Join(q.dir, "local-rows-"+key, strconv.Itoa(index)+".json")
}

func (q *localBatchQueue) restore() error {
	paths, err := filepath.Glob(filepath.Join(q.dir, "local-batch-*.json"))
	if err != nil {
		return err
	}
	for _, path := range paths {
		key := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), "local-batch-"), ".json")
		job := &localBatchJob{}
		if err := readLocalJSON(path, job); err != nil {
			return err
		}
		if err := q.load(job, key); err != nil {
			return err
		}
		q.register(job)
		if !localBatchFinished(job) {
			q.observe(job)
		}
	}
	return nil
}

func readLocalJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func (q *localBatchQueue) load(job *localBatchJob, key string) error {
	job.key = key
	hash := sha256.Sum256([]byte(job.Record.Model))
	job.input = filepath.Join(q.dir, fmt.Sprintf("input-%s-%x.jsonl", key, hash[:]))
	f, err := os.Open(job.input)
	if err != nil {
		return err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 64<<10), maxRequestBody)
	var offset int64
	for scan.Scan() {
		var input struct {
			ID string `json:"custom_id"`
		}
		if err := json.Unmarshal(scan.Bytes(), &input); err != nil {
			return err
		}
		progress := localBatchProgress{}
		err := readLocalJSON(q.rowPath(key, len(job.rows)), &progress)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		job.rows = append(job.rows, localBatchRow{id: input.ID, offset: offset, length: len(scan.Bytes()),
			attempts: progress.Attempts, due: progress.Due, status: progress.Status})
		offset += int64(len(scan.Bytes()) + 1)
	}
	return scan.Err()
}

func (q *localBatchQueue) register(job *localBatchJob) {
	q.jobs[job.key] = job
	if !localBatchFinished(job) {
		q.active = append(q.active, job)
	}
}

func (q *localBatchQueue) submit(b *batchServer, id string, record batchRecord) (batchproto.Result, error) {
	key := b.jobKey(id)
	q.mu.Lock()
	defer q.mu.Unlock()
	if existing := q.jobs[key]; existing != nil {
		return localBatchStatus(existing), nil
	}
	job := &localBatchJob{ID: id, Record: record, Owner: b.settings.Client, Accepted: time.Now().UTC()}
	if err := q.load(job, key); err != nil {
		return batchproto.Result{}, err
	}
	if err := os.MkdirAll(filepath.Dir(q.rowPath(key, 0)), 0700); err != nil {
		return batchproto.Result{}, err
	}
	if err := writeImmutable(q.jobPath(key), marshalBatch(job)); err != nil {
		// A failed directory sync may have installed the descriptor. A retry
		// must use that descriptor rather than changing the completion window.
		if readErr := readLocalJSON(q.jobPath(key), job); readErr != nil {
			return batchproto.Result{}, err
		}
		dir, openErr := os.Open(q.dir)
		if openErr != nil {
			return batchproto.Result{}, openErr
		}
		if syncErr := errors.Join(dir.Sync(), dir.Close()); syncErr != nil {
			return batchproto.Result{}, syncErr
		}
	}
	q.register(job)
	q.observe(job)
	q.signal()
	return localBatchStatus(job), nil
}

func (q *localBatchQueue) status(key, id string) (batchproto.Result, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	job := q.jobs[key]
	if job == nil {
		return batchproto.Result{}, os.ErrNotExist
	}
	job.ID = id
	q.observe(job)
	return localBatchStatus(job), nil
}

func (q *localBatchQueue) observe(job *localBatchJob) {
	if job.ID == "" {
		return
	}
	var progress batchRowActivity
	for _, row := range job.rows {
		switch {
		case row.running:
			progress.running++
		case row.status == 0 && row.attempts > 0 && !row.due.IsZero():
			progress.retrying++
		case row.status == 0:
			progress.queued++
		}
	}
	logBatchStatus(q.server.logger, job.Owner, job.ID, job.Record, localBatchStatus(job),
		len(job.rows), job.Accepted.Unix(), &progress)
}

func localBatchStatus(job *localBatchJob) batchproto.Result {
	successes, failures := 0, 0
	for _, row := range job.rows {
		if row.status == 200 {
			successes++
		} else if row.status != 0 {
			failures++
		}
	}
	state := "JOB_STATE_RUNNING"
	if successes+failures == len(job.rows) {
		state = "JOB_STATE_SUCCEEDED"
		if failures > 0 {
			state = "JOB_STATE_PARTIALLY_SUCCEEDED"
		}
	}
	return batchproto.Result{State: state, Successful: strconv.Itoa(successes), Failed: strconv.Itoa(failures)}
}

func localBatchFinished(job *localBatchJob) bool {
	for _, row := range job.rows {
		if row.status == 0 {
			return false
		}
	}
	return true
}

func (q *localBatchQueue) dispatch(ctx context.Context) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	for _, job := range q.active {
		window := job.Accepted.Add(localBatchWindow)
		logical := job.Record.Model
		_, routeExists := q.server.config.Models[logical]
		for i := range job.rows {
			row := &job.rows[i]
			if row.status != 0 || row.running {
				continue
			}
			var exhausted string
			switch {
			case !now.Before(window):
				exhausted = "batch_expired"
			case row.attempts >= localBatchAttempts:
				exhausted = "attempts_exhausted"
			case !routeExists:
				exhausted = "model_unavailable"
			}
			if exhausted == "" {
				continue
			}
			progress := localRowFailure(row, 504, exhausted, true)
			if err := q.persist(job, i, progress); err != nil {
				q.server.logger.Error("batch state write failed", "model", logical)
			} else {
				q.observe(job)
			}
		}
	}

	cursors := make([]int, len(q.active))
	for {
		startedAny := false
		for j, job := range q.active {
			logical := job.Record.Model
			limit := q.server.runner.BatchCapacity(logical)
			if limit <= 0 || q.inFlight[logical] >= limit {
				continue
			}
			for cursors[j] < len(job.rows) {
				i := cursors[j]
				cursors[j]++
				row := &job.rows[i]
				if row.status != 0 || row.running || now.Before(row.due) {
					continue
				}
				progress := localBatchProgress{Attempts: row.attempts + 1}
				if err := q.persist(job, i, progress); err != nil {
					q.server.logger.Error("batch state write failed", "model", logical)
					break
				}
				row.running = true
				q.inFlight[logical]++
				q.wg.Go(func() { q.execute(ctx, job, i) })
				startedAny = true
				break
			}
		}
		if !startedAny {
			break
		}
	}
	var active []*localBatchJob
	for _, job := range q.active {
		if !localBatchFinished(job) {
			active = append(active, job)
		}
	}
	if len(active) > 1 {
		active = append(active[1:], active[0])
	}
	q.active = active
}

func (q *localBatchQueue) persist(job *localBatchJob, i int, progress localBatchProgress) error {
	path := q.rowPath(job.key, i)
	file, err := os.CreateTemp(filepath.Dir(path), ".progress-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(progress)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return err
	}
	row := &job.rows[i]
	row.status, row.attempts, row.due = progress.Status, progress.Attempts, progress.Due
	return nil
}

func (q *localBatchQueue) execute(ctx context.Context, job *localBatchJob, i int) {
	row := &job.rows[i]
	ctx, cancel := context.WithDeadline(ctx, job.Accepted.Add(localBatchWindow))
	defer cancel()
	result := q.inference(ctx, job, row)
	q.mu.Lock()
	defer q.mu.Unlock()
	row.running = false
	q.inFlight[job.Record.Model]--
	if ctx.Err() == context.Canceled {
		return
	}
	if err := q.persist(job, i, result); err != nil {
		q.server.logger.Error("batch state write failed", "model", job.Record.Model)
		// Re-read errors on the next scan after a bounded delay.
		row.due = time.Now().Add(time.Minute)
	} else if result.Status != 0 || result.Attempts > 0 {
		q.observe(job)
	}
	q.signal()
}

type batchResponse struct {
	header http.Header
	bytes.Buffer
	status int
}

func (r *batchResponse) Header() http.Header    { return r.header }
func (r *batchResponse) WriteHeader(status int) { r.status = status }

func (q *localBatchQueue) inference(ctx context.Context, job *localBatchJob, row *localBatchRow) localBatchProgress {
	var input struct {
		Body json.RawMessage `json:"body"`
	}
	file, err := os.Open(job.input)
	if err == nil {
		err = json.NewDecoder(io.NewSectionReader(file, row.offset, int64(row.length))).Decode(&input)
		file.Close()
	}
	if err != nil {
		return localRowFailure(row, 500, "batch_input_unavailable", true)
	}
	ctx = model.WithPriority(ctx, model.PriorityBackground)
	ctx = telemetry.WithClientKey(ctx, job.Owner)
	ctx = context.WithValue(ctx, localBatchContext{}, true)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", bytes.NewReader(input.Body))
	if err != nil {
		return localRowFailure(row, 400, "invalid_batch_request", false)
	}
	response := &batchResponse{header: make(http.Header)}
	q.server.inference(response, request, model.RequestChat)
	if response.status == 200 && json.Valid(response.Bytes()) {
		result := map[string]any{"custom_id": row.id, "response": map[string]any{
			"status_code": 200, "body": json.RawMessage(response.Bytes())}, "error": nil}
		return localBatchProgress{Attempts: row.attempts, Status: 200, Result: marshalBatch(result)}
	}
	status := response.status
	if status < 400 {
		status = 502
	}
	transient := status == 429 || status == 500 || status == 502 || status == 503 || status == 504
	var body struct {
		Error struct {
			Type string `json:"type"`
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(response.Bytes(), &body)
	if body.Error.Code == "batch_wait_for_slot" && ctx.Err() == nil {
		return localBatchProgress{Attempts: row.attempts - 1, Due: time.Now().Add(time.Second)}
	}
	if body.Error.Code == "provider_cooling" && ctx.Err() == nil {
		return localBatchProgress{Attempts: row.attempts - 1, Due: time.Now().Add(5 * time.Second)}
	}
	if transient && row.attempts < localBatchAttempts && ctx.Err() == nil {
		seconds, _ := strconv.Atoi(response.header.Get("Retry-After"))
		backoff := 15 * time.Second << (row.attempts - 1)
		delay := max(time.Duration(seconds)*time.Second, backoff+rand.N(backoff))
		return localBatchProgress{Attempts: row.attempts, Due: time.Now().Add(delay)}
	}
	detail := body.Error.Code
	if detail == "" {
		detail = body.Error.Type
	}
	return localRowFailure(row, status, detail, transient)
}

func localRowFailure(row *localBatchRow, status int, detail string, exhausted bool) localBatchProgress {
	code := "gateway_batch_permanent"
	if exhausted {
		code = "gateway_batch_exhausted"
	}
	return localBatchProgress{Attempts: row.attempts, Status: status, Result: marshalBatch(map[string]any{
		"custom_id": row.id, "response": nil, "error": map[string]string{"code": code, "message": detail},
	})}
}

func (q *localBatchQueue) results(w http.ResponseWriter, key string) {
	q.mu.Lock()
	job := q.jobs[key]
	finished := job != nil && localBatchFinished(job)
	q.mu.Unlock()
	if job == nil {
		batchReadError(w, os.ErrNotExist)
		return
	}
	if !finished {
		writeAPIError(w, 409, "batch_results_pending")
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	out := &batchOutputWriter{ResponseWriter: w}
	encoder := json.NewEncoder(out)
	for i := range job.rows {
		var progress localBatchProgress
		err := readLocalJSON(q.rowPath(key, i), &progress)
		if err == nil && len(progress.Result) > 0 {
			if err := encoder.Encode(progress.Result); err == nil {
				continue
			}
		}
		if out.started {
			panic(http.ErrAbortHandler)
		}
		writeAPIError(w, 500, "batch_state_unavailable")
		return
	}
}

func (r openAIChatBatchRow) validateLocal() error {
	users := 0
	for _, message := range r.Body.Messages {
		var value string
		if json.Unmarshal(message.Content, &value) != nil || len(message.Content) == 0 || message.Content[0] != '"' {
			return errors.New("gateway batch only supports text messages")
		}
		switch message.Role {
		case "user":
			users++
		case "system", "developer":
		default:
			return errors.New("unsupported gateway batch role")
		}
	}
	if users == 0 {
		return errors.New("missing user message")
	}
	if r.Body.Format != nil {
		body := marshalBatch(r.Body)
		if _, failure := structured.Parse(body); failure != nil {
			return failure
		}
	}
	return nil
}
