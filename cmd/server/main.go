// Fleet control plane: serves the API and coordinates leases via Redis, but
// runs no data-plane work itself — that is done by cmd/worker processes.
package main

import (
	"gofr.dev/pkg/gofr"

	"marathon/internal/auth"
	"marathon/internal/coord"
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

	app.UseMiddleware(auth.ParseRegistry(app.Config.Get("MARATHON_KEYS")).Middleware)

	if dir, ok := web.Dir(app.Config.Get("MARATHON_WEB_DIR")); ok {
		app.UseMiddleware(web.Middleware(dir))
	}

	rdb := coord.NewClient(app.Config.Get("REDIS_ADDR"))
	hub := stream.NewHub()
	orch := orchestrator.NewFleet(hub, rdb)

	tasks := taskhandler.New()
	runs := runhandler.New(orch)
	live := runhandler.NewLive(hub, runs)
	conns := connhandler.New()

	app.POST("/tasks", tasks.Create)
	app.GET("/tasks", tasks.List)
	app.GET("/tasks/{id}", tasks.Get)
	app.POST("/tasks/{id}/dry-run", tasks.DryRun)

	app.POST("/tasks/{id}/runs", runs.Start)
	app.GET("/tasks/{id}/runs", runs.ListForTask)
	app.GET("/runs/{id}", runs.Get)
	app.PATCH("/runs/{id}", runs.Control)
	app.GET("/runs/{id}/events", runs.Events)
	app.WebSocket("/runs/{id}/live", live.Stream)

	app.GET("/runs/{id}/quarantine", runs.ListQuarantine)
	app.POST("/runs/{id}/quarantine/retry", runs.RetryQuarantine)

	app.POST("/connections", conns.Create)
	app.GET("/connections", conns.List)
	app.DELETE("/connections/{id}", conns.Delete)
	app.POST("/connections/{id}/test", conns.Test)
	app.POST("/connections/test", conns.TestDraft)

	// Fleet monitor: reap dead-worker leases and finalize drained runs.
	app.AddCronJob("*/5 * * * * *", "fleet-monitor", orch.MonitorFleet)

	// Scheduler: start runs for due recurring tasks.
	app.AddCronJob("*/10 * * * * *", "scheduler", orch.ScheduleTick)

	app.Run()
}
