// Package run exposes run lifecycle endpoints: start, status, control.
package run

import (
	"errors"
	"strconv"

	"gofr.dev/pkg/gofr"
	gofrhttp "gofr.dev/pkg/gofr/http"

	"marathon/internal/handler/apierr"
	"marathon/internal/models"
	"marathon/internal/service/orchestrator"
	"marathon/internal/store"
)

type Handler struct {
	orch       *orchestrator.Orchestrator
	runs       store.RunStore
	events     store.EventStore
	quarantine store.QuarantineStore
}

func New(orch *orchestrator.Orchestrator) *Handler {
	return &Handler{orch: orch}
}

// statusResponse decorates a run with a completion percentage for the UI.
type statusResponse struct {
	models.Run
	Percent float64 `json:"percent"`
}

func toStatus(r models.Run) statusResponse {
	s := statusResponse{Run: r}
	if r.RowsTotal > 0 {
		s.Percent = float64(r.RowsProcessed) / float64(r.RowsTotal) * 100
		if s.Percent > 100 {
			s.Percent = 100
		}
	}

	return s
}

// ListForTask handles GET /tasks/{id}/runs — a task's run history, newest first,
// each decorated with a completion percent.
func (h *Handler) ListForTask(ctx *gofr.Context) (any, error) {
	taskID, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	runs, err := h.runs.ListByTask(ctx, ctx.SQL, taskID)
	if err != nil {
		return nil, err
	}

	out := make([]statusResponse, len(runs))
	for i, r := range runs {
		out[i] = toStatus(r)
	}

	return out, nil
}

// Start handles POST /tasks/{id}/runs.
func (h *Handler) Start(ctx *gofr.Context) (any, error) {
	taskID, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	run, err := h.orch.StartRun(ctx, taskID)
	if err != nil {
		if errors.Is(err, orchestrator.ErrTaskBusy) {
			return nil, gofrhttp.ErrorEntityAlreadyExist{}
		}

		return nil, apierr.Map(err, "task", ctx.PathParam("id"))
	}

	return toStatus(run), nil
}

// Get handles GET /runs/{id}.
func (h *Handler) Get(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	run, err := h.runs.Get(ctx, ctx.SQL, id)
	if err != nil {
		return nil, apierr.Map(err, "run", ctx.PathParam("id"))
	}

	return toStatus(run), nil
}

type controlRequest struct {
	Action string `json:"action"`
	Rate   *int64 `json:"rate"` // for action "speed": new rows/sec, 0 = unlimited
}

// Control handles PATCH /runs/{id} with {"action": "pause"|"resume"|"kill"} or
// {"action": "speed", "rate": N} to change the throttle live.
func (h *Handler) Control(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	var req controlRequest
	if err := ctx.Bind(&req); err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"body"}}
	}

	if req.Action == "speed" {
		if req.Rate == nil {
			return nil, gofrhttp.ErrorInvalidParam{Params: []string{"rate"}}
		}

		run, err := h.orch.SetSpeed(ctx, id, *req.Rate)
		if err != nil {
			return nil, apierr.Map(err, "run", ctx.PathParam("id"))
		}

		return toStatus(run), nil
	}

	run, err := h.orch.Control(ctx, id, req.Action)
	if err != nil {
		return nil, apierr.Map(err, "run", ctx.PathParam("id"))
	}

	return toStatus(run), nil
}

// Events handles GET /runs/{id}/events (audit trail).
func (h *Handler) Events(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	return h.events.ListForRun(ctx, ctx.SQL, id)
}

// ListQuarantine handles GET /runs/{id}/quarantine.
func (h *Handler) ListQuarantine(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	return h.quarantine.ListForRun(ctx, ctx.SQL, id)
}

// RetryQuarantine handles POST /runs/{id}/quarantine/retry: re-applies the
// operation to each still-pending quarantined row.
func (h *Handler) RetryQuarantine(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	res, err := h.orch.RetryQuarantine(ctx, id)
	if err != nil {
		return nil, apierr.Map(err, "run", ctx.PathParam("id"))
	}

	return res, nil
}
