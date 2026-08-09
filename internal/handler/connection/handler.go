// Package connection exposes CRUD for saved database connections plus a
// "test" endpoint that verifies a DSN actually connects. DSNs are encrypted at
// rest and never returned.
package connection

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"gofr.dev/pkg/gofr"
	gofrhttp "gofr.dev/pkg/gofr/http"

	"marathon/internal/engine/batch"
	"marathon/internal/handler/apierr"
	"marathon/internal/store"
)

type Handler struct {
	conns store.ConnectionStore
}

func New() *Handler {
	return &Handler{}
}

type createRequest struct {
	Name   string `json:"name"`
	Driver string `json:"driver"`
	DSN    string `json:"dsn"`
}

func (r createRequest) valid() bool {
	return r.Name != "" && (r.Driver == "postgres" || r.Driver == "mysql") && r.DSN != ""
}

// Create handles POST /connections.
func (h *Handler) Create(ctx *gofr.Context) (any, error) {
	var req createRequest
	if err := ctx.Bind(&req); err != nil || !req.valid() {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"name, driver (postgres|mysql), dsn"}}
	}

	conn, err := h.conns.Create(ctx, ctx.SQL, req.Name, req.Driver, req.DSN)
	if err != nil {
		return nil, apierr.Map(err, "connection", req.Name)
	}

	return conn, nil
}

// List handles GET /connections.
func (h *Handler) List(ctx *gofr.Context) (any, error) {
	return h.conns.List(ctx, ctx.SQL)
}

// Delete handles DELETE /connections/{id}.
func (h *Handler) Delete(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	if err := h.conns.Delete(ctx, ctx.SQL, id); err != nil {
		return nil, apierr.Map(err, "connection", ctx.PathParam("id"))
	}

	return map[string]bool{"deleted": true}, nil
}

// Test handles POST /connections/{id}/test — opens the connection and pings it.
func (h *Handler) Test(ctx *gofr.Context) (any, error) {
	id, err := strconv.ParseInt(ctx.PathParam("id"), 10, 64)
	if err != nil {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"id"}}
	}

	driver, dsn, err := h.conns.Resolve(ctx, ctx.SQL, id)
	if err != nil {
		return nil, apierr.Map(err, "connection", ctx.PathParam("id"))
	}

	return probe(batch.DialectFor(driver).DriverName(), dsn), nil
}

// TestDraft handles POST /connections/test — checks a DSN before saving it.
func (h *Handler) TestDraft(ctx *gofr.Context) (any, error) {
	var req createRequest
	if err := ctx.Bind(&req); err != nil || req.DSN == "" {
		return nil, gofrhttp.ErrorInvalidParam{Params: []string{"driver, dsn"}}
	}

	return probe(batch.DialectFor(req.Driver).DriverName(), req.DSN), nil
}

type probeResult struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// probe opens the DSN and pings it with a short timeout. Never leaks the DSN.
func probe(driverName, dsn string) probeResult {
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return probeResult{Error: err.Error()}
	}
	defer db.Close()

	pctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	if err := db.PingContext(pctx); err != nil {
		return probeResult{Error: err.Error()}
	}

	return probeResult{OK: true}
}
