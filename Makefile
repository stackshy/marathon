.PHONY: build test itest itest-loop up down run demo verify clean

build:
	go build ./...

# Hermetic unit tests (no external deps).
test:
	go test ./... -count=1

# Integration tests against the compose DBs (run `make up` first).
CONTROL_DSN ?= postgres://marathon:marathon@localhost:5433/marathon?sslmode=disable
TARGET_DSN  ?= postgres://demo:demo@localhost:5434/demo?sslmode=disable
itest:
	MARATHON_TEST_CONTROL_DSN="$(CONTROL_DSN)" MARATHON_TEST_TARGET_DSN="$(TARGET_DSN)" \
		go test ./internal/engine/ -run Integration -count=1 -v

# Crash-resume determinism check: the resume test must pass every time.
itest-loop:
	MARATHON_TEST_CONTROL_DSN="$(CONTROL_DSN)" MARATHON_TEST_TARGET_DSN="$(TARGET_DSN)" \
		go test ./internal/engine/ -run TestIntegration_CrashResume -count=20

up:
	docker compose -f deploy/docker-compose.yml up -d --wait

down:
	docker compose -f deploy/docker-compose.yml down -v

run:
	go run ./cmd/marathon

# Fleet mode: control plane + 3 workers (needs `make up` for Postgres + Redis).
fleet-server:
	REDIS_ADDR=localhost:6380 go run ./cmd/server

fleet-worker:
	REDIS_ADDR=localhost:6380 go run ./cmd/worker

docker-build:
	docker build -f deploy/Dockerfile -t marathon:0.1.0 .

demo:
	bash scripts/demo.sh

# How many users still need backfilling on the target DB?
verify:
	docker compose -f deploy/docker-compose.yml exec target-db \
		psql -U demo -d demo -c "SELECT count(*) AS remaining FROM users WHERE full_name IS NULL"

clean: down
	rm -f marathon
