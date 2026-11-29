package model

import (
	"context"
	"errors"
	"github.com/mytecor/llm-gateway/driverproto/embeddings"
	"github.com/mytecor/llm-gateway/driverproto/systemone"
	"time"
)

type ErrorClass string

type FailureScope string

const (
	FailureScopeProvider FailureScope = "provider"
	FailureScopeTarget   FailureScope = "target"
	FailureScopeRequest  FailureScope = "request"
)

const (
	ErrorTimeout       ErrorClass = "timeout"
	ErrorConnection    ErrorClass = "connection_error"
	ErrorRateLimit     ErrorClass = "429"
	ErrorNotFound      ErrorClass = "404"
	ErrorModelNotFound ErrorClass = "model_not_found"
	ErrorUpstream      ErrorClass = "5xx"
	ErrorInvalid       ErrorClass = "invalid_response"
	ErrorCancelled     ErrorClass = "cancelled"
)

type CallError struct {
	// Code is a stable public code; Cause may contain private diagnostics.
	Code       string
	Class      ErrorClass
	Status     int
	RetryAfter time.Duration
	Cause      error
	Scope      FailureScope
	// Replay records whether the upstream may already have changed state.
	Replay ReplaySafety
}

func (e *CallError) Error() string {
	if e == nil {
		return ""
	}
	return string(e.Class)
}

func RouteTimeoutError() *CallError {
	return &CallError{Code: "route_timeout", Class: ErrorTimeout, Status: 504, Cause: errors.New("route timeout exceeded")}
}

func (e *CallError) HTTPStatus() int {
	status := 502 // http.StatusBadGateway
	if e != nil {
		switch e.Status {
		case 400, 401, 403, 404, 408, 409, 413, 415, 422, 429, 499, 503, 504:
			status = e.Status
		}
	}
	if status == 499 {
		return 408 // http.StatusRequestTimeout
	}
	return status
}

func CallErrorStatus(callErr *CallError) int {
	return callErr.HTTPStatus()
}

type Target struct {
	Provider string
	Model    string
	Tier     int
}

type RequestKind string

const (
	RequestEmbeddings RequestKind = "embeddings"
	RequestSystemOne  RequestKind = "systemone"
	RequestChat       RequestKind = "chat"
	RequestResponses  RequestKind = "responses"
	RequestBatch      RequestKind = "batch"
)

// Call identifies a client invocation independently of an upstream attempt.
type Call struct {
	ID, Principal, Conversation, LogicalModel, CWD string
}

// Attempt identifies one scheduler branch. Bodies are isolated before middleware.
type Attempt struct {
	ID     int
	Target Target
}
type ReplaySafety string

const (
	ReplayUnknown   ReplaySafety = "unknown"
	ReplayNotSent   ReplaySafety = "not_sent"
	ReplayCompleted ReplaySafety = "completed"
)

type ExecuteRequest struct {
	Headers           map[string]string
	EmbeddingFeatures embeddings.Features
	SystemOneFeatures SystemOneFeatures
	Call              Call
	Attempt           Attempt
	Kind              RequestKind
	Body              []byte
	AttemptTimeout    time.Duration
	// Serial disables parallel provider races and latency hedges for a batch row.
	Serial            bool
	SingleAttempt     bool
	StreamIdleTimeout time.Duration
	// Exchange keeps a stateful conversation locked across private generations.
	// These fields are internal and never enter the external driver protocol.
	MaxBufferBytes int
	Exchange       Exchange
	ResponseSchema string
	Correction     string
}

// Exchange commits the public assistant response or discards an interrupted
// native exchange. Both terminal operations are idempotent.
type Exchange interface {
	Commit(string) *CallError
	Abort() *CallError
}

type StreamEvent struct {
	Data       []byte
	Event      string
	Meaningful bool
	Done       bool
	Err        *CallError
}

type Executor interface {
	Do(context.Context, Target, ExecuteRequest) ([]byte, *CallError)
	Stream(context.Context, Target, ExecuteRequest) (<-chan StreamEvent, *CallError)
	Close() error
}

// RunOutcome carries the winner of a non-streaming request.
type RunOutcome struct {
	Body     []byte
	Provider string
	// Model is the winner's native provider model ID (empty when no branch
	// ever succeeded).
	Model string
	// Attempts is the number of route executions dispatched for this request
	// (races plus retry/fallback rounds), used by request-level events.
	Attempts int
	// TTFT is the time to first meaningful event; for a non-streaming request
	// this is the full response duration.
	TTFT     time.Duration
	Usage    UsageSummary
	HasUsage bool
}

// SystemOneFeatures captures requirements once at the request boundary.
type SystemOneFeatures = systemone.Features
