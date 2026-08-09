// Package task exposes task CRUD over HTTP. Handlers stay thin: bind,
// validate, delegate to the store.
package task

import (
	"strconv"

	"gofr.dev/pkg/gofr"
	gofrhttp "gofr.dev/pkg/gofr/http"

	"marathon/internal/handler/apierr"
	"marathon/internal/models"
	"marathon/internal/service/dryrun"
	"marathon/internal/store"
)

type Handler struct {
	tasks store.TaskStore
}

func New() *Handler {
	return &Handler{}
}

func (h *Handler) Create(ctx *gofr.Context) (any, error) {
	var t models.Task

	if err := ctx.Bind(&t); err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"body"}}
	}

	if err := t.Validate(); err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{err.Error()}}
	}

	if err := h.tasks.Create(ctx, ctx.SQL, &t); err != nil {
		return nil, apierr.Map(err, "task", t.Name)
	}

	return t, nil
}

func (h *Handler) List(ctx *gofr.Context) (any, error) {
	return h.tasks.List(ctx, ctx.SQL)
}

func (h *Handler) Get(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	task, err := h.tasks.Get(ctx, ctx.SQL, id)
	if err != nil {
		return nil, apierr.Map(err, "task", ctx.PathParam("id"))
	}

	return task, nil
}

// DryRun analyzes a task without writing to the target (POST /tasks/{id}/dry-run).
func (h *Handler) DryRun(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	task, err := h.tasks.Get(ctx, ctx.SQL, id)
	if err != nil {
		return nil, apierr.Map(err, "task", ctx.PathParam("id"))
	}

	if err := (store.ConnectionStore{}).ResolveInto(ctx, ctx.SQL, &task); err != nil {
		return nil, apierr.Map(err, "connection", "")
	}

	return dryrun.Analyze(ctx, task)
}
