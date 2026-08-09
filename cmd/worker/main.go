// Fleet worker: a stateless data-plane node. It connects to the control store
// and Redis, then processes leases for any running run. Launch as many as you
// need — they coordinate through Redis and recover each other's work.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	_ "github.com/jackc/pgx/v5/stdlib"

	"marathon/internal/coord"
	"marathon/internal/fleet"
)

// stdLogger adapts the standard library logger to store.Logger.
type stdLogger struct{ l *log.Logger }

func (s stdLogger) Errorf(format string, args ...any) { s.l.Printf("ERROR "+format, args...) }
func (s stdLogger) Infof(format string, args ...any)  { s.l.Printf("INFO  "+format, args...) }

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}

	return def
}

func main() {
	logger := stdLogger{l: log.New(os.Stdout, "", log.LstdFlags)}

	controlDSN := env("MARATHON_CONTROL_DSN", "postgres://marathon:marathon@localhost:5433/marathon?sslmode=disable")

	db, err := fleet.OpenControl(controlDSN)
	if err != nil {
		logger.Errorf("open control store: %v", err)
		os.Exit(1)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		logger.Errorf("connect control store: %v", err)
		os.Exit(1)
	}

	rdb := coord.NewClient(env("REDIS_ADDR", ""))

	host, _ := os.Hostname()
	id := env("WORKER_ID", fmt.Sprintf("%s-%d", host, os.Getpid()))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	mgr := fleet.NewManager(id, db, rdb, logger)
	if err := mgr.Run(ctx); err != nil && ctx.Err() == nil {
		logger.Errorf("worker exited: %v", err)
		os.Exit(1)
	}

	logger.Infof("worker %s shut down cleanly", id)
}
