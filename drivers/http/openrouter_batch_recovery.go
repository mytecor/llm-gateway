package main

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/mytecor/llm-gateway/driverproto/batch"
)

// OpenRouter's list omits results. Confirm ownership from a result custom_id
// before adopting a batch, even when time, model and size all match.
func findOpenRouterBatch(ctx context.Context, c *vertexBatchClient, endpoint string, command batch.Command) (batch.Result, *CallError) {
	if !openRouterRecoveryKey.MatchString(command.RecoveryKey) || command.SubmittedAt <= 0 {
		return batch.Result{}, vertexBatchError(400, "invalid_batch_recovery_key")
	}
	query := url.Values{
		"limit":          {"100"},
		"created_after":  {strconv.FormatInt(command.SubmittedAt-60, 10)},
		"created_before": {strconv.FormatInt(command.SubmittedAt+15*60, 10)},
		"status":         {"completed", "failed", "cancelled", "expired"},
	}
	seen := make(map[string]bool)
	for {
		var page struct {
			LastID  string `json:"last_id"`
			HasMore bool   `json:"has_more"`
			Data    []struct {
				ID, Status, Provider, Endpoint string
				Counts                         struct{ Completed, Failed int } `json:"request_counts"`
			} `json:"data"`
		}
		if err := c.json(ctx, http.MethodGet, endpoint+"?"+query.Encode(), nil, &page); err != nil {
			return batch.Result{}, err
		}
		for _, candidate := range page.Data {
			if !routerBatchID.MatchString(candidate.ID) || candidate.Endpoint != "/v1/chat/completions" {
				continue
			}
			var results struct {
				Data []struct {
					ID string `json:"custom_id"`
				} `json:"data"`
			}
			err := c.json(ctx, http.MethodGet, endpoint+"/"+candidate.ID+"/results?limit=1", nil, &results)
			if err != nil {
				switch err.Status {
				case 400, 402, 403, 404, 409, 410, 413:
					continue
				default:
					return batch.Result{}, err
				}
			}
			if len(results.Data) == 0 {
				continue
			}
			if _, ok := openRouterRowOrdinal(results.Data[0].ID, command.RecoveryKey); ok {
				return batch.Result{Job: candidate.ID, State: openRouterJobState(candidate.Status),
					Successful: strconv.Itoa(candidate.Counts.Completed), Failed: strconv.Itoa(candidate.Counts.Failed),
					Provider: strings.TrimSpace(candidate.Provider)}, nil
			}
		}
		if !page.HasMore {
			return batch.Result{}, nil
		}
		if !routerBatchID.MatchString(page.LastID) || seen[page.LastID] {
			return batch.Result{}, vertexBatchError(502, "invalid_batch_list_cursor")
		}
		seen[page.LastID] = true
		query.Set("after", page.LastID)
	}
}
