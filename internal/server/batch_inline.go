package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	batchproto "github.com/mytecor/llm-gateway/driverproto/batch"
)

func (b *batchServer) submitInline(w http.ResponseWriter, r *http.Request, model string, requests json.RawMessage, metadata map[string]string) {
	id := r.Header.Get("Idempotency-Key")
	if id == "" {
		var err error
		id, err = newBatchID()
		if err != nil {
			writeAPIError(w, 500, "batch_state_unavailable")
			return
		}
	} else if !batchIDPattern.MatchString(id) {
		writeAPIError(w, 400, "invalid_batch_idempotency_key")
		return
	}
	if previous, err := b.readRecord(id); err == nil {
		if previous.Inline == nil || previous.Model != model {
			writeAPIError(w, 409, "batch_model_already_selected")
			return
		}
		r.SetPathValue("id", id)
		b.status(w, r)
		return
	} else if !errors.Is(err, os.ErrNotExist) {
		batchReadError(w, err)
		return
	}
	if !acquireBatchTransfer(w, r.Context(), b.large) {
		return
	}
	defer func() { <-b.large }()
	input, err := os.CreateTemp("", "llm-batch-inline-")
	if err != nil {
		writeAPIError(w, 500, "batch_spool_unavailable")
		return
	}
	defer os.Remove(input.Name())
	file := openAIInputFile{Name: "requests.json", At: time.Now().Unix(), Bytes: int64(len(requests))}
	rows := func(yield func([]byte, error) bool) { inlineChatRows(requests, model, yield) }
	record, err := b.convertChatBatchRows(id, rows, input, &file, batchRecord{}, true)
	if closeErr := input.Close(); closeErr != nil {
		writeAPIError(w, 500, "batch_spool_unavailable")
		return
	}
	if err != nil {
		writeAPIError(w, 400, "invalid_batch_requests")
		return
	}
	prepared, err := os.CreateTemp("", "llm-batch-openrouter-")
	if err != nil {
		writeAPIError(w, 500, "batch_spool_unavailable")
		return
	}
	prepared.Close()
	defer os.Remove(prepared.Name())
	if err := b.prepareOpenRouter(r.Context(), &record, input.Name(), prepared.Name()); err != nil {
		batchCallError(w, err)
		return
	}
	record.Inline, record.Metadata = &file, metadata
	b.submitNative(w, r, id, record, batchproto.Command{Operation: batchproto.Submit, Name: "gateway-" + b.jobKey(id), File: prepared.Name()})
}

func inlineChatRows(requests json.RawMessage, model string, yield func([]byte, error) bool) {
	decoder := json.NewDecoder(bytes.NewReader(requests))
	decoder.DisallowUnknownFields()
	if token, err := decoder.Token(); err != nil || token != json.Delim('[') {
		yield(nil, errors.New("expected batch requests array"))
		return
	}
	for decoder.More() {
		var row struct {
			ID   string                     `json:"custom_id"`
			Body map[string]json.RawMessage `json:"body"`
		}
		if err := decoder.Decode(&row); err != nil || row.Body == nil {
			yield(nil, errors.New("invalid batch request body"))
			return
		}
		if raw, ok := row.Body["model"]; ok {
			var rowModel string
			if err := json.Unmarshal(raw, &rowModel); err != nil || rowModel != model {
				yield(nil, errors.New("batch request model does not match batch"))
				return
			}
		}
		row.Body["model"] = marshalBatch(model)
		if !yield(marshalBatch(map[string]any{"custom_id": row.ID, "method": "POST", "url": "/v1/chat/completions", "body": row.Body}), nil) {
			return
		}
	}
	if _, err := decoder.Token(); err != nil {
		yield(nil, err)
	}
}

func (b *batchServer) writeInlineResults(w http.ResponseWriter, r *http.Request, record batchRecord, reply map[string]any) {
	if !acquireBatchTransfer(w, r.Context(), b.large) {
		return
	}
	defer func() { <-b.large }()
	file, callErr := b.downloadBatch(r.Context(), record)
	if callErr != nil {
		batchCallError(w, callErr)
		return
	}
	defer file.Close()
	defer os.Remove(file.Name())
	delete(reply, "results")
	header := marshalBatch(reply)
	out := &inlineResultWriter{w: w, header: append(header[:len(header)-1], `,"results":[`...)}
	if err := b.adaptOpenAIResults(file, out, *record.Inline, record.Backend); err != nil {
		if out.header != nil {
			writeAPIError(w, 502, "invalid_batch_output")
			return
		}
		panic(http.ErrAbortHandler)
	}
	if out.header != nil {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out.header)
	}
	_, _ = io.WriteString(w, "]}\n")
}

type inlineResultWriter struct {
	w      http.ResponseWriter
	header []byte
}

func (out *inlineResultWriter) Write(row []byte) (int, error) {
	prefix := []byte(",")
	if out.header != nil {
		out.w.Header().Set("Content-Type", "application/json")
		prefix, out.header = out.header, nil
	}
	if _, err := out.w.Write(prefix); err != nil {
		return 0, err
	}
	return out.w.Write(row)
}
