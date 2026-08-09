// Marathon solo mode: control plane + embedded worker in one process.
// Phase 3 splits cmd/server and cmd/worker for fleet deployments.
package main

import (
	"gofr.dev/pkg/gofr"

	"marathon/internal/auth"
	connhandler "marathon/internal/handler/connection"
	runhandler "marathon/internal/handler/run"
	taskhandler "marathon/internal/handler/task"
	"marathon/internal/service/orchestrator"
	"marathon/internal/stream"
	"marathon/internal/web"
	"marathon/migrations"
)

func main() {
	app := gofr.New()

	app.Migrate(migrations.All())

	// RBAC is active only when MARATHON_KEYS is set (key:role,...); otherwise
	// the API is open, keeping local/solo use frictionless.
	app.UseMiddleware(auth.ParseRegistry(app.Config.Get("MARATHON_KEYS")).Middleware)

	// Serve the built dashboard at /app when a build is present (single-deploy).
	if dir, ok := web.Dir(app.Config.Get("MARATHON_WEB_DIR")); ok {
		app.UseMiddleware(web.Middleware(dir))
	}

	hub := stream.NewHub()
	orch := orchestrator.New(hub)

	tasks := taskhandler.New()
	runs := runhandler.New(orch)
	live := runhandler.NewLive(hub, runs)
	conns := connhandler.New()

	// Tasks
	app.POST("/tasks", tasks.Create)
	app.GET("/tasks", tasks.List)
	app.GET("/tasks/{id}", tasks.Get)
	app.POST("/tasks/{id}/dry-run", tasks.DryRun)

	// Runs
	app.POST("/tasks/{id}/runs", runs.Start)
	app.GET("/tasks/{id}/runs", runs.ListForTask)
	app.GET("/runs/{id}", runs.Get)
	app.PATCH("/runs/{id}", runs.Control)
	app.GET("/runs/{id}/events", runs.Events)
	app.WebSocket("/runs/{id}/live", live.Stream)

	// Quarantine
	app.GET("/runs/{id}/quarantine", runs.ListQuarantine)
	app.POST("/runs/{id}/quarantine/retry", runs.RetryQuarantine)

	// Saved connections
	app.POST("/connections", conns.Create)
	app.GET("/connections", conns.List)
	app.DELETE("/connections/{id}", conns.Delete)
	app.POST("/connections/{id}/test", conns.Test)
	app.POST("/connections/test", conns.TestDraft)

	// Orphan sweeper: every 15s, resume 'running' runs that have no live
	// runner in this process (i.e. we crashed and restarted mid-run).
	app.AddCronJob("*/15 * * * * *", "orphan-sweeper", orch.Sweep)

	// Scheduler: start runs for due recurring tasks.
	app.AddCronJob("*/10 * * * * *", "scheduler", orch.ScheduleTick)

	app.Run()
}
