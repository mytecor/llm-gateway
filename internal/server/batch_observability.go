package server

import (
	"context"
	"log/slog"
	"strconv"

	batchproto "github.com/mytecor/llm-gateway/driverproto/batch"
	"github.com/mytecor/llm-gateway/internal/telemetry"
)

type batchRowActivity struct {
	queued, running, retrying int
}

// Only include operational identifiers and counts. Metadata and native error
// messages may contain customer data, even when the status response is scoped.
func logBatchStatus(logger *slog.Logger, client, id string, record batchRecord, result batchproto.Result, total any, created int64, activity *batchRowActivity) {
	if logger == nil {
		return
	}
	status := batchStatusName(result.State)
	failed, failedErr := strconv.Atoi(result.Failed)
	if status == "completed" && failedErr == nil && failed > 0 {
		status = "completed_with_errors"
	}
	fields := []any{
		"batch_id", id, "batch_client", client, "batch_model", record.Model,
		"batch_backend", record.Backend, "batch_provider", record.Provider, "batch_status", status,
	}
	if total != nil {
		fields = append(fields, "rows_total", total)
	}
	if n, err := strconv.Atoi(result.Successful); err == nil {
		fields = append(fields, "rows_completed", n)
	}
	if failedErr == nil {
		fields = append(fields, "rows_failed", failed)
	}
	if created > 0 {
		fields = append(fields, "batch_created_ms", created*1000)
	}
	if activity != nil {
		fields = append(fields, "rows_queued", activity.queued, "rows_running", activity.running, "rows_retrying", activity.retrying)
	}
	telemetry.LogEvent(context.Background(), logger, slog.LevelInfo, "batch_status", fields...)
}
