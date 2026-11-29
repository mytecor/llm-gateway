// Package main implements the standalone HTTP/Bifrost provider driver over the gateway NDJSON wire protocol.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mytecor/llm-gateway/driverproto"
	"io"
	"math/rand/v2"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/tidwall/sjson"
)

type ProviderConfig struct {
	ID                    string                     `json:"id"`
	BaseProvider          string                     `json:"base_provider"`
	InferenceURL          string                     `json:"inference_url"`
	VertexProjectID       string                     `json:"vertex_project_id,omitempty"`
	VertexProjectNumber   string                     `json:"vertex_project_number,omitempty"`
	VertexRegion          string                     `json:"vertex_region,omitempty"`
	VertexAuthCredentials string                     `json:"vertex_auth_credentials,omitempty"`
	APIKey                string                     `json:"api_key,omitempty"`
	RequestTimeoutSeconds int                        `json:"request_timeout_seconds,omitempty"`
	BifrostMaxRetries     int                        `json:"bifrost_max_retries,omitempty"`
	StreamUpstream        bool                       `json:"stream_upstream,omitempty"`
	AllowPrivateNetwork   bool                       `json:"allow_private_network,omitempty"`
	Headers               map[string]string          `json:"headers,omitempty"`
	StripParams           []string                   `json:"strip_params,omitempty"`
	SetParams             map[string]json.RawMessage `json:"set_params,omitempty"`
}

type CallError = driverproto.CallError

type StreamChunk struct {
	Data       json.RawMessage
	Event      string
	Meaningful bool
	Err        *CallError
}

type bifrostAccount struct {
	providers []schemas.ModelProvider
	configs   map[schemas.ModelProvider]*schemas.ProviderConfig
	keys      map[schemas.ModelProvider][]schemas.Key
}

func (a *bifrostAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	return append([]schemas.ModelProvider(nil), a.providers...), nil
}

func (a *bifrostAccount) GetConfigForProvider(provider schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	config, ok := a.configs[provider]
	if !ok {
		return nil, fmt.Errorf("provider is not configured")
	}
	cp := *config
	return &cp, nil
}

func (a *bifrostAccount) GetKeysForProvider(_ context.Context, provider schemas.ModelProvider) ([]schemas.Key, error) {
	keys, ok := a.keys[provider]
	if !ok {
		return nil, fmt.Errorf("provider has no key configuration")
	}
	return append([]schemas.Key(nil), keys...), nil
}

type silentLogger struct{}

func (silentLogger) Debug(string, ...any)                   {}
func (silentLogger) Info(string, ...any)                    {}
func (silentLogger) Warn(string, ...any)                    {}
func (silentLogger) Error(string, ...any)                   {}
func (silentLogger) Fatal(string, ...any)                   { panic("bifrost fatal error") }
func (silentLogger) SetLevel(schemas.LogLevel)              {}
func (silentLogger) SetOutputType(schemas.LoggerOutputType) {}
func (silentLogger) LogHTTPRequest(schemas.LogLevel, string) schemas.LogEventBuilder {
	return schemas.NoopLogEvent
}

type Executor struct {
	batchClients     sync.Map
	client           *bifrost.Bifrost
	defaultProvider  string
	providers        map[string]ProviderConfig
	bifrostProviders map[string]schemas.ModelProvider
}

type rawProviderConfig struct {
	BaseProvider          string                     `json:"base_provider,omitempty"`
	InferenceURL          string                     `json:"inference_url,omitempty"`
	VertexProjectID       string                     `json:"vertex_project_id,omitempty"`
	VertexProjectNumber   string                     `json:"vertex_project_number,omitempty"`
	VertexRegion          string                     `json:"vertex_region,omitempty"`
	VertexAuthCredentials string                     `json:"vertex_auth_credentials,omitempty"`
	APIKey                string                     `json:"api_key,omitempty"`
	RequestTimeoutSeconds int                        `json:"request_timeout_seconds,omitempty"`
	BifrostMaxRetries     int                        `json:"bifrost_max_retries,omitempty"`
	StreamUpstream        bool                       `json:"stream_upstream,omitempty"`
	AllowPrivateNetwork   bool                       `json:"allow_private_network,omitempty"`
	Headers               map[string]string          `json:"headers,omitempty"`
	StripParams           []string                   `json:"strip_params,omitempty"`
	SetParams             map[string]json.RawMessage `json:"set_params,omitempty"`
}

func defaultCapabilities() *Capabilities {
	return &Capabilities{
		Chat:          true,
		Responses:     true,
		Streaming:     true,
		Tools:         true,
		SafeReplay:    true,
		SingleAttempt: true,
	}
}

func ValidateProviderConfig(msg inboundMessage) (ProviderConfig, *CatalogSource, map[string]any, error) {
	id := strings.TrimSpace(msg.ID)
	if msg.HasSession {
		return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: command/session/profile require a session driver", id)
	}
	if strings.TrimSpace(msg.ToolStrategy) != "" {
		return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: tool_strategy is not supported by http driver", id)
	}
	var raw rawProviderConfig
	trimmedCfg := bytes.TrimSpace(msg.Config)
	if len(trimmedCfg) > 0 && !bytes.Equal(trimmedCfg, []byte("null")) {
		var probe map[string]any
		if err := json.Unmarshal(trimmedCfg, &probe); err == nil {
			if _, hasCmd := probe["command"]; hasCmd {
				return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: command/session/profile require a session driver", id)
			}
			if _, hasProfile := probe["profile"]; hasProfile {
				return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: command/session/profile require a session driver", id)
			}
		}
		dec := json.NewDecoder(bytes.NewReader(trimmedCfg))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&raw); err != nil {
			return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: %w", id, err)
		}
		if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: trailing JSON in config", id)
		}
	}

	raw.BaseProvider = strings.TrimSpace(raw.BaseProvider)
	raw.InferenceURL = strings.TrimRight(strings.TrimSpace(raw.InferenceURL), "/")
	modelsURL := strings.TrimSpace(msg.ModelsURL)
	raw.VertexProjectID = strings.TrimSpace(raw.VertexProjectID)
	raw.VertexProjectNumber = strings.TrimSpace(raw.VertexProjectNumber)
	raw.VertexRegion = strings.TrimSpace(raw.VertexRegion)
	raw.VertexAuthCredentials = strings.TrimSpace(raw.VertexAuthCredentials)
	raw.StripParams = trimNonEmpty(raw.StripParams)

	if id == "" || raw.InferenceURL == "" {
		return ProviderConfig{}, nil, nil, errors.New("every provider requires id and inference_url")
	}
	if err := validateEndpoint(raw.InferenceURL); err != nil {
		return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q inference_url: %w", id, err)
	}
	if modelsURL != "" {
		if err := validateEndpoint(modelsURL); err != nil {
			return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q models_url: %w", id, err)
		}
	}
	if raw.BaseProvider == "" {
		raw.BaseProvider = "openai"
	}
	if raw.BaseProvider == "vertex" && (raw.VertexProjectID == "" || raw.VertexRegion == "") {
		return ProviderConfig{}, nil, nil, fmt.Errorf("provider %q: vertex base_provider requires vertex_project_id and vertex_region", id)
	}

	timeoutSeconds := raw.RequestTimeoutSeconds
	if msg.RequestTimeoutMs > 0 {
		msgTimeoutSec := max(1, int((time.Duration(msg.RequestTimeoutMs)*time.Millisecond+time.Second-1)/time.Second))
		if msgTimeoutSec > timeoutSeconds {
			timeoutSeconds = msgTimeoutSec
		}
	}
	if timeoutSeconds <= 0 {
		timeoutSeconds = 60
	}

	providerCfg := ProviderConfig{
		ID:                    id,
		BaseProvider:          raw.BaseProvider,
		InferenceURL:          raw.InferenceURL,
		VertexProjectID:       raw.VertexProjectID,
		VertexProjectNumber:   raw.VertexProjectNumber,
		VertexRegion:          raw.VertexRegion,
		VertexAuthCredentials: raw.VertexAuthCredentials,
		APIKey:                raw.APIKey,
		RequestTimeoutSeconds: timeoutSeconds,
		BifrostMaxRetries:     raw.BifrostMaxRetries,
		StreamUpstream:        raw.StreamUpstream,
		AllowPrivateNetwork:   raw.AllowPrivateNetwork,
		Headers:               raw.Headers,
		StripParams:           raw.StripParams,
		SetParams:             raw.SetParams,
	}

	if _, _, err := BifrostProviderKey(providerCfg); err != nil {
		return ProviderConfig{}, nil, nil, err
	}

	var catalog *CatalogSource
	if modelsURL != "" {
		catalog = &CatalogSource{URL: modelsURL, APIKey: raw.APIKey, Explicit: true}
	} else if raw.BaseProvider == "openai" {
		catalog = &CatalogSource{URL: raw.InferenceURL + "/models", APIKey: raw.APIKey}
	}

	normalizedRaw := rawProviderConfig{
		BaseProvider:          raw.BaseProvider,
		InferenceURL:          raw.InferenceURL,
		VertexProjectID:       raw.VertexProjectID,
		VertexProjectNumber:   raw.VertexProjectNumber,
		VertexRegion:          raw.VertexRegion,
		VertexAuthCredentials: raw.VertexAuthCredentials,
		APIKey:                raw.APIKey,
		RequestTimeoutSeconds: raw.RequestTimeoutSeconds,
		BifrostMaxRetries:     raw.BifrostMaxRetries,
		StreamUpstream:        raw.StreamUpstream,
		AllowPrivateNetwork:   raw.AllowPrivateNetwork,
		Headers:               raw.Headers,
		StripParams:           raw.StripParams,
		SetParams:             raw.SetParams,
	}
	normalizedBytes, err := json.Marshal(normalizedRaw)
	if err != nil {
		return ProviderConfig{}, nil, nil, err
	}
	var normalizedMap map[string]any
	if err := json.Unmarshal(normalizedBytes, &normalizedMap); err != nil {
		return ProviderConfig{}, nil, nil, err
	}
	return providerCfg, catalog, normalizedMap, nil
}

func validateEndpoint(rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("scheme must be http or https")
	}
	if parsed.Host == "" {
		return errors.New("host is required")
	}
	if parsed.User != nil {
		return errors.New("URL credentials are forbidden; use api_key")
	}
	return nil
}

func trimNonEmpty(items []string) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func BifrostProviderKey(provider ProviderConfig) (schemas.ModelProvider, bool, error) {
	baseProvider := schemas.ModelProvider(provider.BaseProvider)
	if bifrost.IsSupportedBaseProvider(baseProvider) {
		return schemas.ModelProvider(provider.ID), true, nil
	}
	if baseProvider == schemas.Vertex {
		return schemas.Vertex, false, nil
	}
	return "", false, fmt.Errorf("provider %q has unsupported Bifrost base_provider %q", provider.ID, provider.BaseProvider)
}

func NewExecutor(ctx context.Context, list []ProviderConfig) (*Executor, error) {
	providers := make(map[string]ProviderConfig, len(list))
	var defaultProvider string
	if len(list) == 1 {
		defaultProvider = list[0].ID
	}
	for _, p := range list {
		providers[p.ID] = p
	}
	account := &bifrostAccount{
		configs: make(map[schemas.ModelProvider]*schemas.ProviderConfig, len(providers)),
		keys:    make(map[schemas.ModelProvider][]schemas.Key, len(providers)),
	}
	bifrostProviders := make(map[string]schemas.ModelProvider, len(providers))
	seenKeys := make(map[schemas.ModelProvider]string, len(providers))
	for _, id := range sortedProviderIDs(providers) {
		provider := providers[id]
		baseProvider := schemas.ModelProvider(provider.BaseProvider)
		providerKey, custom, err := BifrostProviderKey(provider)
		if err != nil {
			return nil, err
		}
		if existingID, exists := seenKeys[providerKey]; exists {
			return nil, fmt.Errorf("providers %q and %q resolve to the same Bifrost provider key %q", existingID, provider.ID, providerKey)
		}
		seenKeys[providerKey] = provider.ID
		bifrostProviders[provider.ID] = providerKey
		account.providers = append(account.providers, providerKey)
		var customConfig *schemas.CustomProviderConfig
		if custom {
			customConfig = &schemas.CustomProviderConfig{
				BaseProviderType: baseProvider,
				IsKeyLess:        provider.APIKey == "" && provider.VertexAuthCredentials == "",
			}
		}
		if custom && baseProvider == schemas.OpenAI {
			customConfig.RequestPathOverrides = map[schemas.RequestType]string{
				schemas.ChatCompletionRequest:       "/chat/completions",
				schemas.ChatCompletionStreamRequest: "/chat/completions",
				schemas.ResponsesRequest:            "/responses",
				schemas.ResponsesStreamRequest:      "/responses",
			}
		}
		timeoutSec := max(1, provider.RequestTimeoutSeconds)
		account.configs[providerKey] = &schemas.ProviderConfig{
			NetworkConfig: schemas.NetworkConfig{
				BaseURL:                        provider.InferenceURL,
				ExtraHeaders:                   provider.Headers,
				DefaultRequestTimeoutInSeconds: timeoutSec,
				MaxRetries:                     provider.BifrostMaxRetries,
				AllowPrivateNetwork:            provider.AllowPrivateNetwork,
			},
			CustomProviderConfig:    customConfig,
			SendBackRawRequest:      false,
			SendBackRawResponse:     false,
			StoreRawRequestResponse: false,
		}
		key := bifrostKeyForProvider(provider, baseProvider)
		account.keys[providerKey] = []schemas.Key{key}
	}
	client, err := bifrost.Init(ctx, schemas.BifrostConfig{
		Account:         account,
		Logger:          silentLogger{},
		InitialPoolSize: 64,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize Bifrost: %w", err)
	}
	for providerID, providerKey := range bifrostProviders {
		if client.GetProviderByKey(providerKey) == nil {
			client.Shutdown()
			return nil, fmt.Errorf("initialize Bifrost provider %q as %q: provider was not prepared", providerID, providerKey)
		}
	}
	return &Executor{
		client:           client,
		defaultProvider:  defaultProvider,
		providers:        providers,
		bifrostProviders: bifrostProviders,
	}, nil
}

func bifrostKeyForProvider(provider ProviderConfig, baseProvider schemas.ModelProvider) schemas.Key {
	key := schemas.Key{
		ID:      "key-" + provider.ID,
		Name:    "key-" + provider.ID,
		Models:  schemas.WhiteList{"*"},
		Weight:  1,
		Enabled: schemas.Ptr(true),
	}
	if provider.APIKey != "" {
		key.Value = *schemas.NewSecretVar(provider.APIKey)
	}
	if baseProvider == schemas.Vertex {
		key.VertexKeyConfig = &schemas.VertexKeyConfig{
			ProjectID:       *schemas.NewSecretVar(provider.VertexProjectID),
			ProjectNumber:   *schemas.NewSecretVar(provider.VertexProjectNumber),
			Region:          *schemas.NewSecretVar(provider.VertexRegion),
			AuthCredentials: *schemas.NewSecretVar(provider.VertexAuthCredentials),
		}
	}
	return key
}

func sortedProviderIDs(providers map[string]ProviderConfig) []string {
	ids := make([]string, 0, len(providers))
	for id := range providers {
		ids = append(ids, id)
	}
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j] < ids[j-1]; j-- {
			ids[j], ids[j-1] = ids[j-1], ids[j]
		}
	}
	return ids
}

func (e *Executor) Do(ctx context.Context, providerID, nativeModel, kind string, body []byte) ([]byte, *CallError) {
	return e.do(ctx, providerID, nativeModel, kind, body, false)
}

func (e *Executor) do(ctx context.Context, providerID, nativeModel, kind string, body []byte, singleAttempt bool) ([]byte, *CallError) {
	if providerID == "" {
		providerID = e.defaultProvider
	}
	if kind == "batch" {
		return e.doBatch(ctx, providerID, nativeModel, body)
	}
	bfContext := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
	provider := e.providers[providerID]
	retries := provider.BifrostMaxRetries
	if singleAttempt {
		retries = 0
	}
	adapter := e.client.GetProviderByKey(e.bifrostProviders[providerID])
	if adapter == nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Log: "provider_request_rejected"}
	}
	key := bifrostKeyForProvider(provider, schemas.ModelProvider(provider.BaseProvider))
	// Invoke the prepared adapter directly. Core's unary queue mutates the
	// request model while its cancellation path reads it (including v1.9.1).
	// The adapter keeps transport cancellation synchronous and request-local.
	switch kind {
	case "chat":
		if provider.StreamUpstream {
			return e.doChatViaStream(ctx, providerID, nativeModel, body, singleAttempt)
		}
		chatRequest, callErr := e.chatRequest(bfContext, providerID, nativeModel, body)
		if callErr != nil {
			callErr.Log = "provider_request_rejected"
			return nil, callErr
		}
		response, callErr := callUnaryProvider(ctx, retries, func() (*schemas.BifrostChatResponse, *schemas.BifrostError) {
			return adapter.ChatCompletion(bfContext, key, chatRequest)
		})
		if callErr != nil {
			return nil, callErr
		}
		response.Model = nativeModel
		populateChatResponseReasoning(response)
		return marshalSanitized(response, "")
	case "responses":
		responsesRequest, callErr := e.responsesRequest(bfContext, providerID, nativeModel, body)
		if callErr != nil {
			callErr.Log = "provider_request_rejected"
			return nil, callErr
		}
		response, callErr := callUnaryProvider(ctx, retries, func() (*schemas.BifrostResponsesResponse, *schemas.BifrostError) {
			return adapter.Responses(bfContext, key, responsesRequest)
		})
		if callErr != nil {
			return nil, callErr
		}
		response.Model = nativeModel
		return marshalSanitized(response, "")
	default:
		return nil, &CallError{Class: "invalid_response", Status: 400, Log: "provider_request_rejected"}
	}
}

func (e *Executor) doChatViaStream(ctx context.Context, providerID, nativeModel string, body []byte, singleAttempt bool) ([]byte, *CallError) {
	streamBody, err := sjson.SetBytes(body, "stream", true)
	if err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: err.Error(), Log: "provider_request_rejected"}
	}
	streamBody, _ = sjson.SetBytes(streamBody, "stream_options.include_usage", true)

	provider := e.providers[providerID]
	firstByteTimeout := 40 * time.Second
	if provider.RequestTimeoutSeconds > 0 {
		if reqTimeout := time.Duration(provider.RequestTimeoutSeconds) * time.Second; reqTimeout < firstByteTimeout {
			firstByteTimeout = reqTimeout
		}
	}
	idleTimeout := 20 * time.Second

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	chunks, callErr := e.stream(streamCtx, providerID, nativeModel, "chat", streamBody, idleTimeout, singleAttempt)
	if callErr != nil {
		return nil, callErr
	}

	timer := time.NewTimer(firstByteTimeout)
	defer timer.Stop()
	resetTimer := func(d time.Duration) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
	}

	type aggToolCall struct {
		index     int
		id        string
		typ       string
		name      string
		arguments strings.Builder
	}
	var (
		sawChunk     bool
		id           string
		created      int64
		role         = "assistant"
		content      strings.Builder
		reasoning    strings.Builder
		finishReason string
		usage        json.RawMessage
		toolCalls    = map[int]*aggToolCall{}
	)

	for {
		select {
		case <-ctx.Done():
			return nil, classifyBifrostError(ctx, nil)
		case <-timer.C:
			cancel()
			return nil, &CallError{Class: "timeout", Status: 504, Scope: "provider", Detail: "upstream stream timed out", Log: "upstream_request_failed"}
		case chunk, ok := <-chunks:
			if !ok {
				if !sawChunk {
					return nil, &CallError{Class: "invalid_response", Status: 502, Scope: "provider", Detail: "empty upstream stream", Log: "upstream_request_failed"}
				}
				message := map[string]any{
					"role":    role,
					"content": content.String(),
				}
				if reasoning.Len() > 0 {
					message["reasoning_content"] = reasoning.String()
				}
				if len(toolCalls) > 0 {
					indices := make([]int, 0, len(toolCalls))
					for idx := range toolCalls {
						indices = append(indices, idx)
					}
					sort.Ints(indices)
					calls := make([]map[string]any, 0, len(indices))
					for _, idx := range indices {
						tc := toolCalls[idx]
						typ := tc.typ
						if typ == "" {
							typ = "function"
						}
						calls = append(calls, map[string]any{
							"id":   tc.id,
							"type": typ,
							"function": map[string]any{
								"name":      tc.name,
								"arguments": tc.arguments.String(),
							},
						})
					}
					message["tool_calls"] = calls
				}
				var fr any
				if finishReason != "" {
					fr = finishReason
				}
				resp := map[string]any{
					"id":      id,
					"object":  "chat.completion",
					"created": created,
					"model":   nativeModel,
					"choices": []map[string]any{{
						"index":         0,
						"message":       message,
						"finish_reason": fr,
					}},
				}
				if len(usage) > 0 && string(usage) != "null" {
					resp["usage"] = usage
				}
				out, marshalErr := json.Marshal(resp)
				if marshalErr != nil {
					return nil, &CallError{Class: "invalid_response", Status: 502, Detail: marshalErr.Error(), Scope: "provider"}
				}
				return out, nil
			}
			if chunk.Err != nil {
				return nil, chunk.Err
			}
			if len(chunk.Data) == 0 {
				continue
			}
			sawChunk = true
			resetTimer(idleTimeout)

			var parsed struct {
				ID      string          `json:"id"`
				Created int64           `json:"created"`
				Usage   json.RawMessage `json:"usage"`
				Choices []struct {
					FinishReason string `json:"finish_reason"`
					Delta        struct {
						Role             string `json:"role"`
						Content          string `json:"content"`
						ReasoningContent string `json:"reasoning_content"`
						Reasoning        string `json:"reasoning"`
						ToolCalls        []struct {
							Index    int    `json:"index"`
							ID       string `json:"id"`
							Type     string `json:"type"`
							Function struct {
								Name      string `json:"name"`
								Arguments string `json:"arguments"`
							} `json:"function"`
						} `json:"tool_calls"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if err := json.Unmarshal(chunk.Data, &parsed); err != nil {
				continue
			}
			if parsed.ID != "" {
				id = parsed.ID
			}
			if parsed.Created != 0 {
				created = parsed.Created
			}
			if len(parsed.Usage) > 0 && string(parsed.Usage) != "null" {
				usage = parsed.Usage
			}
			if len(parsed.Choices) > 0 {
				c0 := parsed.Choices[0]
				if c0.FinishReason != "" {
					finishReason = c0.FinishReason
				}
				if c0.Delta.Role != "" {
					role = c0.Delta.Role
				}
				if c0.Delta.Content != "" {
					content.WriteString(c0.Delta.Content)
				}
				if c0.Delta.ReasoningContent != "" {
					reasoning.WriteString(c0.Delta.ReasoningContent)
				} else if c0.Delta.Reasoning != "" {
					reasoning.WriteString(c0.Delta.Reasoning)
				}
				for _, tc := range c0.Delta.ToolCalls {
					existing := toolCalls[tc.Index]
					if existing == nil {
						existing = &aggToolCall{index: tc.Index}
						toolCalls[tc.Index] = existing
					}
					if tc.ID != "" {
						existing.id = tc.ID
					}
					if tc.Type != "" {
						existing.typ = tc.Type
					}
					if tc.Function.Name != "" {
						existing.name += tc.Function.Name
					}
					if tc.Function.Arguments != "" {
						existing.arguments.WriteString(tc.Function.Arguments)
					}
				}
			}
		}
	}
}

// Preserve explicitly configured legacy driver retries. The normal (zero)
// setting makes exactly one physical call; gateway retries remain scheduler-owned.
func callUnaryProvider[T any](ctx context.Context, retries int, call func() (*T, *schemas.BifrostError)) (*T, *CallError) {
	delay := schemas.DefaultRetryBackoffInitial
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return nil, classifyBifrostError(ctx, nil)
		}
		response, bfErr := call()
		if bfErr == nil && ctx.Err() == nil {
			return response, nil
		}
		callErr := classifyBifrostError(ctx, bfErr)
		callErr.Log = "upstream_request_failed"
		retryable := callErr.Class == "429" || callErr.Class == "timeout" || callErr.Class == "connection_error" ||
			(callErr.Class == "5xx" && callErr.Status >= 500)
		if ctx.Err() != nil || attempt >= retries || !retryable {
			return nil, callErr
		}
		backoff := min(time.Duration(float64(delay)*(0.8+0.4*rand.Float64())), schemas.DefaultRetryBackoffMax)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, classifyBifrostError(ctx, nil)
		case <-timer.C:
		}
		delay = min(delay*2, schemas.DefaultRetryBackoffMax)
	}
}

func (e *Executor) Stream(ctx context.Context, providerID, nativeModel, kind string, body []byte, streamIdleTimeout time.Duration) (<-chan StreamChunk, *CallError) {
	return e.stream(ctx, providerID, nativeModel, kind, body, streamIdleTimeout, false)
}

func (e *Executor) stream(ctx context.Context, providerID, nativeModel, kind string, body []byte, streamIdleTimeout time.Duration, singleAttempt bool) (<-chan StreamChunk, *CallError) {
	if providerID == "" {
		providerID = e.defaultProvider
	}
	bfContext := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
	if streamIdleTimeout > 0 {
		bfContext.SetValue(schemas.BifrostContextKeyStreamIdleTimeout, streamIdleTimeout)
	}
	var source <-chan *schemas.BifrostStreamChunk
	adapter := e.client.GetProviderByKey(e.bifrostProviders[providerID])
	if adapter == nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Log: "provider_request_rejected"}
	}
	provider := e.providers[providerID]
	key := bifrostKeyForProvider(provider, schemas.ModelProvider(provider.BaseProvider))
	identityHook := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		return response, err
	}
	switch kind {
	case "chat":
		chatRequest, callErr := e.chatRequest(bfContext, providerID, nativeModel, body)
		if callErr != nil {
			callErr.Log = "provider_request_rejected"
			return nil, callErr
		}
		var stream chan *schemas.BifrostStreamChunk
		var bfErr *schemas.BifrostError
		if singleAttempt {
			// Bypass core retries, including implicit repair attempts that can
			// otherwise exceed MaxRetries=0. One scheduler permit is one call.
			stream, bfErr = adapter.ChatCompletionStream(bfContext, identityHook, nil, key, chatRequest)
		} else {
			stream, bfErr = e.client.ChatCompletionStreamRequest(bfContext, chatRequest)
		}
		if bfErr != nil {
			callErr := classifyBifrostError(ctx, bfErr)
			callErr.Log = "upstream_request_failed"
			return nil, callErr
		}
		source = stream
	case "responses":
		responsesRequest, callErr := e.responsesRequest(bfContext, providerID, nativeModel, body)
		if callErr != nil {
			callErr.Log = "provider_request_rejected"
			return nil, callErr
		}
		var stream chan *schemas.BifrostStreamChunk
		var bfErr *schemas.BifrostError
		if singleAttempt {
			stream, bfErr = adapter.ResponsesStream(bfContext, identityHook, nil, key, responsesRequest)
		} else {
			stream, bfErr = e.client.ResponsesStreamRequest(bfContext, responsesRequest)
		}
		if bfErr != nil {
			callErr := classifyBifrostError(ctx, bfErr)
			callErr.Log = "upstream_request_failed"
			return nil, callErr
		}
		source = stream
	default:
		return nil, &CallError{Class: "invalid_response", Status: 400, Log: "provider_request_rejected"}
	}

	output := make(chan StreamChunk, 8)
	go func() {
		defer close(output)
		for {
			select {
			case <-ctx.Done():
				return
			case chunk, ok := <-source:
				if !ok {
					return
				}
				if chunk == nil {
					continue
				}
				if chunk.BifrostError != nil {
					callErr := classifyBifrostError(ctx, chunk.BifrostError)
					callErr.Log = "upstream_request_failed"
					select {
					case output <- StreamChunk{Err: callErr}:
					case <-ctx.Done():
					}
					return
				}
				data, event, meaningful, err := sanitizeStreamChunk(chunk, nativeModel)
				if err != nil {
					select {
					case output <- StreamChunk{Err: &CallError{Class: "invalid_response", Status: 502, Detail: err.Error(), Scope: "provider"}}:
					case <-ctx.Done():
					}
					return
				}
				select {
				case output <- StreamChunk{Data: data, Event: event, Meaningful: meaningful}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return output, nil
}

func (e *Executor) prepareRequestBody(ctx *schemas.BifrostContext, providerID, nativeModel string, body []byte) ([]byte, *CallError) {
	provider := e.providers[providerID]
	rewritten, err := rewriteRequestBody(body, nativeModel, provider.StripParams, provider.SetParams)
	if err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: err.Error()}
	}
	if provider.BaseProvider == string(schemas.OpenAI) {
		ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
	}
	return rewritten, nil
}

func (e *Executor) chatRequest(ctx *schemas.BifrostContext, providerID, nativeModel string, body []byte) (*schemas.BifrostChatRequest, *CallError) {
	rewritten, callErr := e.prepareRequestBody(ctx, providerID, nativeModel, body)
	if callErr != nil {
		return nil, callErr
	}
	var wire struct {
		Messages  []schemas.ChatMessage `json:"messages"`
		MaxTokens *int                  `json:"max_tokens"`
	}
	if err := json.Unmarshal(rewritten, &wire); err != nil || len(wire.Messages) == 0 {
		detail := "messages are required"
		if err != nil {
			detail = err.Error()
		}
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: detail}
	}
	params := &schemas.ChatParameters{}
	if err := json.Unmarshal(rewritten, params); err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: err.Error()}
	}
	if params.MaxCompletionTokens == nil && wire.MaxTokens != nil {
		params.MaxCompletionTokens = wire.MaxTokens
	}
	request := &schemas.BifrostChatRequest{
		Provider: e.bifrostProviders[providerID],
		Model:    nativeModel,
		Input:    wire.Messages,
		Params:   params,
	}
	if e.providers[providerID].BaseProvider == string(schemas.OpenAI) {
		request.RawRequestBody = rewritten
	}
	return request, nil
}

func (e *Executor) responsesRequest(ctx *schemas.BifrostContext, providerID, nativeModel string, body []byte) (*schemas.BifrostResponsesRequest, *CallError) {
	rewritten, callErr := e.prepareRequestBody(ctx, providerID, nativeModel, body)
	if callErr != nil {
		return nil, callErr
	}
	var wire struct {
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(rewritten, &wire); err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: err.Error()}
	}
	input, err := parseResponsesInput(wire.Input)
	if err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: err.Error()}
	}
	params := &schemas.ResponsesParameters{}
	if err := json.Unmarshal(rewritten, params); err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 400, Detail: err.Error()}
	}
	request := &schemas.BifrostResponsesRequest{
		Provider: e.bifrostProviders[providerID],
		Model:    nativeModel,
		Input:    input,
		Params:   params,
	}
	if e.providers[providerID].BaseProvider == string(schemas.OpenAI) {
		request.RawRequestBody = rewritten
	}
	return request, nil
}

func rewriteRequestBody(body []byte, nativeModel string, strip []string, set map[string]json.RawMessage) ([]byte, error) {
	rewritten, err := sjson.SetBytes(body, "model", nativeModel)
	if err != nil {
		return nil, err
	}
	for _, key := range strip {
		rewritten, err = sjson.DeleteBytes(rewritten, key)
		if err != nil {
			return nil, err
		}
	}
	for key, value := range set {
		rewritten, err = sjson.SetRawBytes(rewritten, key, value)
		if err != nil {
			return nil, err
		}
	}
	return rewritten, nil
}

func parseResponsesInput(raw json.RawMessage) ([]schemas.ResponsesMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, errors.New("input is required")
	}
	if trimmed[0] == '"' {
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return nil, err
		}
		messageType := schemas.ResponsesMessageTypeMessage
		role := schemas.ResponsesInputMessageRoleUser
		return []schemas.ResponsesMessage{{
			Type:    &messageType,
			Role:    &role,
			Content: &schemas.ResponsesMessageContent{ContentStr: &text},
		}}, nil
	}
	var messages []schemas.ResponsesMessage
	if err := json.Unmarshal(trimmed, &messages); err != nil {
		return nil, fmt.Errorf("input must be a string or array: %w", err)
	}
	if len(messages) == 0 {
		return nil, errors.New("input must not be empty")
	}
	return messages, nil
}

func classifyBifrostError(ctx context.Context, err *schemas.BifrostError) *CallError {
	detail := ""
	if err != nil {
		detail = err.GetErrorString()
	}
	if ctx.Err() != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return &CallError{Class: "timeout", Status: 504, Scope: "provider", Detail: ctx.Err().Error()}
		}
		return &CallError{Class: "cancelled", Status: 499, Detail: ctx.Err().Error()}
	}
	status := 502
	if err != nil && err.StatusCode != nil {
		status = *err.StatusCode
	}
	switch {
	case status == 429:
		return &CallError{Class: "429", Status: status, Scope: "provider", Detail: detail}
	case status == 401 || status == 402 || status == 403:
		return &CallError{Class: "5xx", Status: status, Scope: "provider", Detail: detail}
	case status == 404 || status == 410:
		return &CallError{Class: "404", Status: status, Scope: "target", Detail: detail}
	case status == 408 || status == 504:
		return &CallError{Class: "timeout", Status: status, Scope: "provider", Detail: detail}
	case status >= 500:
		return &CallError{Class: "5xx", Status: status, Scope: "provider", Detail: detail}
	}
	message := ""
	if err != nil && err.Error != nil {
		message = strings.ToLower(err.Error.Message)
	}
	if strings.Contains(message, "timeout") || strings.Contains(message, "deadline") {
		return &CallError{Class: "timeout", Status: 504, Scope: "provider", Detail: detail}
	}
	if strings.Contains(message, "connection") || strings.Contains(message, "network") || strings.Contains(message, "dns") {
		return &CallError{Class: "connection_error", Status: 502, Scope: "provider", Detail: detail}
	}
	return &CallError{Class: "invalid_response", Status: status, Scope: "target", Detail: detail}
}

func marshalSanitized(value any, logicalModel string) ([]byte, *CallError) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 502, Detail: err.Error(), Scope: "provider"}
	}
	data, err = sanitizeJSON(data, logicalModel)
	if err != nil {
		return nil, &CallError{Class: "invalid_response", Status: 502, Detail: err.Error(), Scope: "provider"}
	}
	return data, nil
}

func sanitizeStreamChunk(chunk *schemas.BifrostStreamChunk, nativeModel string) ([]byte, string, bool, error) {
	event := ""
	if chunk.BifrostResponsesStreamResponse != nil {
		event = string(chunk.BifrostResponsesStreamResponse.Type)
	}
	populateChatResponseReasoning(chunk.BifrostChatResponse)
	data, err := json.Marshal(chunk)
	if err != nil {
		return nil, "", false, err
	}
	data, err = sanitizeJSON(data, nativeModel)
	if err != nil {
		return nil, "", false, err
	}
	return data, event, meaningfulPayload(data, event), nil
}

func sanitizeJSON(data []byte, modelName string) ([]byte, error) {
	var object map[string]any
	if err := json.Unmarshal(data, &object); err != nil {
		return nil, err
	}
	delete(object, "extra_fields")
	delete(object, "provider_extra_fields")
	if modelName != "" {
		if _, exists := object["model"]; exists {
			object["model"] = modelName
		}
		if response, ok := object["response"].(map[string]any); ok {
			response["model"] = modelName
			delete(response, "extra_fields")
			delete(response, "provider_extra_fields")
		}
	}
	return json.Marshal(object)
}

func populateChatResponseReasoning(response *schemas.BifrostChatResponse) {
	if response == nil {
		return
	}
	for i := range response.Choices {
		choice := &response.Choices[i]
		if choice.ChatNonStreamResponseChoice != nil &&
			choice.ChatNonStreamResponseChoice.Message != nil &&
			choice.ChatNonStreamResponseChoice.Message.ChatAssistantMessage != nil {
			msg := choice.ChatNonStreamResponseChoice.Message.ChatAssistantMessage
			if msg.Reasoning == nil || *msg.Reasoning == "" {
				if text := reasoningTextFromDetails(msg.ReasoningDetails); text != "" {
					msg.Reasoning = &text
				}
			}
		}
		if choice.ChatStreamResponseChoice != nil && choice.ChatStreamResponseChoice.Delta != nil {
			delta := choice.ChatStreamResponseChoice.Delta
			if delta.Reasoning == nil || *delta.Reasoning == "" {
				if text := reasoningTextFromDetails(delta.ReasoningDetails); text != "" {
					delta.Reasoning = &text
				}
			}
		}
	}
}

func reasoningTextFromDetails(details []schemas.ChatReasoningDetails) string {
	var builder strings.Builder
	for _, detail := range details {
		if detail.Type == schemas.BifrostReasoningDetailsTypeText && detail.Text != nil {
			builder.WriteString(*detail.Text)
		}
	}
	return builder.String()
}

func meaningfulPayload(data []byte, event string) bool {
	if event != "" {
		switch event {
		case "response.output_text.delta", "response.reasoning_summary_text.delta",
			"response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
			var object map[string]any
			if json.Unmarshal(data, &object) == nil {
				if delta, ok := object["delta"].(string); ok {
					return delta != ""
				}
			}
		}
		return false
	}
	var object struct {
		Choices []struct {
			Delta map[string]json.RawMessage `json:"delta"`
		} `json:"choices"`
	}
	if json.Unmarshal(data, &object) != nil {
		return false
	}
	for _, choice := range object.Choices {
		for _, key := range []string{"content", "reasoning", "reasoning_content", "tool_calls"} {
			raw := bytes.TrimSpace(choice.Delta[key])
			if key != "tool_calls" {
				var value string
				if json.Unmarshal(raw, &value) == nil && strings.TrimSpace(strings.ReplaceAll(value, "\u200b", "")) == "" {
					continue
				}
			}
			if len(raw) > 0 && !bytes.Equal(raw, []byte("null")) && !bytes.Equal(raw, []byte(`""`)) && !bytes.Equal(raw, []byte("[]")) {
				return true
			}
		}
	}
	return false
}

func (e *Executor) Close() error {
	if e.client != nil {
		e.client.Shutdown()
	}
	return nil
}
