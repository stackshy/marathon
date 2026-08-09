# MARATHON — Implementation Plan

Companion to `MARATHON.md` (architecture). This document covers: decisions, repo file structure, and the phase-by-phase implementation + testing plan.

---

## 0. Locked Decisions (from open questions)

| Decision | Choice | Why |
|---|---|---|
| MVP target DB | **PostgreSQL** | Best keyset-pagination + introspection support; MySQL in Phase 4 |
| MVP operation type | **SQL template** | Simplest safe path; HTTP callback in Phase 4 |
| Control store | **PostgreSQL always** (no SQLite) | One code path; solo mode ships Postgres inside docker-compose |
| Repo shape | **Monorepo** (Go backend + React frontend) | One clone, one release, one CI |
| Modes | Solo mode first (control plane + embedded worker in ONE process); split worker binary in Phase 3 | Ship value fast, scale later |

---

## 1. Repository File Structure

```
marathon/
├── go.mod
├── Makefile                        # build, test, lint, run, seed, e2e
├── README.md
├── MARATHON.md                     # architecture doc
├── PLAN.md                         # this file
│
├── cmd/
│   ├── marathon/main.go            # solo mode: control plane + embedded worker (MVP entrypoint)
│   ├── server/main.go              # control-plane-only binary        (Phase 3)
│   └── worker/main.go              # worker-only binary               (Phase 3)
│
├── configs/
│   └── .env                        # GoFr config: HTTP_PORT, DB_*, REDIS_*, APP_ENV
│
├── migrations/                     # control-store schema (GoFr migrations)
│   ├── 001_create_tasks.go
│   ├── 002_create_runs.go
│   ├── 003_create_checkpoints.go
│   ├── 004_create_quarantine.go
│   ├── 005_create_connections.go
│   ├── 006_create_run_events.go
│   └── 007_create_batch_leases.go  # Phase 3
│
├── internal/
│   ├── models/                     # plain structs + enums, no logic
│   │   ├── task.go
│   │   ├── run.go                  # RunState enum + allowed transitions table
│   │   ├── checkpoint.go
│   │   ├── quarantine.go
│   │   ├── connection.go
│   │   └── event.go
│   │
│   ├── handler/                    # GoFr HTTP/WS handlers — thin: parse, call service, respond
│   │   ├── task/handler.go
│   │   ├── run/handler.go          # start/pause/resume/kill/speed + status
│   │   ├── run/live.go             # WS /runs/{id}/live
│   │   ├── quarantine/handler.go
│   │   └── connection/handler.go
│   │
│   ├── service/                    # business logic (GoFr layering: handler → service → store)
│   │   ├── task/service.go         # validate task defs (cursor col exists, SQL template parses)
│   │   ├── orchestrator/
│   │   │   ├── service.go          # run lifecycle: create, control actions
│   │   │   ├── statemachine.go     # THE transition table — single source of truth
│   │   │   └── sweeper.go          # GoFr cron: stuck-run + dead-worker detection
│   │   ├── dryrun/service.go       # read-only walk, count + sample diffs   (Phase 2)
│   │   └── quarantine/service.go   # list, retry selected/all               (Phase 2)
│   │
│   ├── store/                      # control-store persistence (SQL lives ONLY here)
│   │   ├── task.go
│   │   ├── run.go
│   │   ├── checkpoint.go           # append-only writes, "latest for run" reads
│   │   ├── quarantine.go
│   │   ├── connection.go           # DSN encrypt/decrypt at this boundary
│   │   └── event.go
│   │
│   ├── engine/                     # DATA PLANE — the star of the project
│   │   ├── runner.go               # drives one run: loop{lease→fetch→execute→checkpoint}
│   │   ├── batch/
│   │   │   ├── keyset.go           # keyset pagination: WHERE cursor > $last ORDER BY cursor LIMIT n
│   │   │   └── executor.go         # applies SQL template per batch, per-row error capture
│   │   ├── throttle/
│   │   │   ├── bucket.go           # token bucket (in-process MVP; Redis-backed Phase 3)
│   │   │   └── aimd.go             # latency-feedback controller               (Phase 3)
│   │   ├── checkpoint/writer.go    # atomic batch-commit + checkpoint semantics
│   │   └── target/
│   │       ├── target.go           # TargetDB interface: FetchBatch, ExecBatch, ProbeLatency
│   │       ├── postgres.go
│   │       └── mysql.go            # Phase 4
│   │
│   ├── coord/                      # coordination layer                       (Phase 3)
│   │   ├── lease.go                # Redis batch leases (SETNX + TTL)
│   │   ├── heartbeat.go            # worker liveness
│   │   └── pubsub.go               # progress events
│   │
│   └── stream/
│       └── progress.go             # collect batch stats → fan out to WS subscribers
│
├── web/                            # React + Tailwind dashboard (Phase 2)
│   ├── package.json
│   ├── vite.config.ts
│   └── src/
│       ├── api/client.ts           # REST + WS client
│       ├── pages/
│       │   ├── TaskList.tsx
│       │   ├── TaskForm.tsx        # guided: connection → table → cursor → op → batch/throttle
│       │   ├── RunLive.tsx         # progress bar, rows/sec sparkline, ETA, PAUSE/KILL, slider
│       │   ├── DryRunReport.tsx    # count + before/after diff viewer
│       │   ├── Quarantine.tsx
│       │   └── History.tsx
│       └── components/             # ProgressBar, Sparkline, LiveLog, SpeedSlider, StateBadge
│
├── deploy/
│   ├── docker-compose.yml          # solo mode: marathon + postgres(control) + redis
│   ├── docker-compose.demo.yml     # adds a seeded 1M-row "customer DB" for demos
│   ├── Dockerfile
│   └── helm/                       # Phase 4
│
├── test/
│   ├── integration/                # real Postgres+Redis via testcontainers-go
│   │   ├── engine_test.go          # full run against seeded table
│   │   ├── resume_test.go          # kill mid-run → resume → verify no double-apply
│   │   ├── control_test.go         # pause/resume/kill via API
│   │   └── quarantine_test.go
│   ├── e2e/
│   │   └── e2e_test.go             # docker-compose up → API-driven full scenario
│   └── seed/seed.go                # generate N-million-row test tables (deterministic)
│
└── docs/                           # user docs, screenshots, demo GIF (Phase 4)
```

**Layering rule (GoFr convention):** `handler → service → store/engine`. Handlers never touch SQL; stores never contain business rules; the engine never talks HTTP. This keeps every layer testable in isolation.

---

## 2. Phases — Implement & Test

Every phase ends with: `make test` green (unit + integration), plus a **manual proof scenario** you can run and see.

---

### PHASE 1 — Core Engine (solo mode)  ~2 weeks
**Goal: a real backfill runs safely on 1M rows, survives a crash, resumes correctly.**

Build order:
1. GoFr scaffold: `cmd/marathon`, configs, health check, migrations 001–006.
2. `models` + `store` for tasks, runs, checkpoints, events.
3. `engine/target/postgres.go` — connect to a target DB, fetch batches by keyset, exec SQL template.
4. `engine/runner.go` — the loop: fetch batch → execute → **commit + checkpoint atomically** → repeat until cursor exhausted.
5. `engine/throttle/bucket.go` — fixed rows/sec token bucket.
6. Run state machine (`statemachine.go`) + orchestrator service: create run, pause, resume, kill (in-process signaling).
7. REST API: `POST /tasks`, `POST /tasks/{id}/runs`, `GET /runs/{id}`, `PATCH /runs/{id}`.
8. Minimal CLI usage via curl/Makefile targets (`make demo-run`).

Tests:
| Type | What |
|---|---|
| Unit | `keyset.go`: query building, cursor advance, last-page detection, composite cursors rejected (MVP: single-column) |
| Unit | `statemachine.go`: **every** legal/illegal transition (table-driven — this test IS the spec) |
| Unit | `bucket.go`: rate accuracy ±5%, burst behavior |
| Unit | `checkpoint/writer.go`: checkpoint only after batch commit; simulated failure between → verify re-run applies batch exactly once |
| Integration | seeded 100k-row table → full run → every row transformed, checkpoints monotonic |
| Integration | **crash-resume**: kill runner at ~50% (test hook) → restart → verify resume from checkpoint, zero double-applied rows (checksum column trick) |
| Integration | pause → rows stop changing → resume → completes |
| Manual proof | `make demo`: 1M-row table, backfill runs at fixed rate, `kill -9` the process midway, restart, watch it finish correctly |

**Exit criteria:** crash-resume test passes 50/50 times in CI loop.

---

### PHASE 2 — Safety & Visibility  ~2 weeks
**Goal: dry-run, quarantine, live dashboard — the product becomes lovable.**

Build order:
1. `dryrun/service.go`: read-only walk, affected-count, sample before/after diffs (apply SQL template in a rolled-back tx or computed projection). `POST /tasks/{id}/dry-run`.
2. `quarantine`: per-row error capture in executor → quarantine store → list/retry API.
3. `stream/progress.go`: runner emits per-batch stats → WS endpoint `/runs/{id}/live`.
4. `web/`: TaskList, TaskForm, RunLive (progress bar, rows/sec, ETA, PAUSE/KILL, speed slider), DryRunReport, Quarantine pages.
5. Speed slider → `PATCH /runs/{id} {speed}` → live bucket-rate change.

Tests:
| Type | What |
|---|---|
| Unit | dry-run diff sampling: correct counts, zero writes (assert via tx audit) |
| Unit | executor per-row error isolation: 1 bad row in a batch → batch still completes, row quarantined |
| Integration | run with 5% poisoned rows → run succeeds, quarantine has exactly those rows → retry after fix → quarantine drains |
| Integration | WS stream: subscribe, assert progress events monotonic and final event = terminal state |
| Frontend | Vitest component tests: RunLive state rendering (running/paused/failed), slider debounce |
| E2E | Playwright: create task → dry-run → start → watch progress → pause → resume → complete, all through the real UI against docker-compose |
| Manual proof | The screenshot moment: 1M-row live run on the dashboard, drag speed slider, hit pause, watch rows/sec drop to 0 |

**Exit criteria:** full happy path + poisoned-rows path drivable entirely from the browser.

---

### PHASE 3 — Scale-Out (fleet mode)  ~2 weeks
**Goal: N workers share one run; any worker can die with zero data damage. The adaptive throttle lands.**

Build order:
1. Migration 007 `batch_leases`; `coord/lease.go`: orchestrator publishes lease ranges; workers claim via Redis `SETNX` + TTL.
2. `coord/heartbeat.go` + `orchestrator/sweeper.go` (GoFr cron): expired heartbeat → lease reissued.
3. Split binaries: `cmd/server`, `cmd/worker`; solo mode keeps embedding both.
4. Throttle bucket moves to Redis (shared budget across workers of a run).
5. `throttle/aimd.go`: probe target-DB latency; additive-increase/multiplicative-decrease of refill rate; slider sets the *ceiling*.
6. Progress via Redis pub/sub → any control-plane replica can serve any WS client.

Tests:
| Type | What |
|---|---|
| Unit | lease claim races (goroutine storm on one lease → exactly one winner) |
| Unit | AIMD controller: simulated latency series → rate halves on spike, recovers gradually; respects ceiling |
| Integration | 3 workers, 1 run → all rows exactly once (checksum), leases disjoint |
| Integration | **chaos**: SIGKILL 1 of 3 workers mid-run → sweeper reissues its lease → run completes, no gaps/dupes. Repeat killing a different worker each iteration |
| Integration | throttle: inject artificial latency into target DB (pg_sleep in probe path) → observed rows/sec drops within N seconds |
| Load | seed 10M rows, 5 workers → measure rows/sec, checkpoint overhead, control-store QPS (baseline numbers for README) |
| Manual proof | docker-compose with 3 workers; `docker kill` one live on the dashboard; per-worker panel shows recovery |

**Exit criteria:** chaos test green 20/20; 10M-row load run completes with published numbers.

---

### PHASE 4 — Enterprise Polish & Launch
**Goal: the things that make companies (not just devs) adopt it — then ship publicly.**

Build order:
1. MySQL target adapter (implements `TargetDB`; the interface was the point).
2. HTTP-callback operation type (batch POSTed to customer service; per-row results; signed requests; timeout/retry policy).
3. AuthN (API keys → OIDC later), RBAC (viewer/operator/admin), audit UI, encrypted connection vault.
4. Scheduled/recurring tasks (GoFr cron), policy: "dry-run required before first run".
5. Helm chart; GoFr metrics wired to a sample Grafana dashboard.
6. Docs site, README with demo GIF, seeded demo compose file, launch posts (Show HN, r/golang, GoFr community).

Tests: adapter conformance suite runs against BOTH Postgres and MySQL targets; callback contract tests (duplicate delivery, timeout, partial failure); RBAC matrix tests (role × endpoint, table-driven); Helm install smoke test in kind.

**Exit criteria:** a stranger can go from `git clone` to a successful 1M-row demo backfill in under 10 minutes using only the README.

---

## 3. Testing Strategy Summary

- **Unit tests** live beside code (`*_test.go`), no containers, run in <30s — the state machine, keyset, throttle, and checkpoint tests are the project's real spec.
- **Integration tests** (`test/integration`) use testcontainers-go for real Postgres + Redis; every reliability *claim* in MARATHON.md §5 has a test with the same name.
- **Chaos tests** are integration tests that kill things on purpose — they run in CI on every PR, not just before release.
- **E2E** (`test/e2e` + Playwright) covers the two golden journeys: happy backfill, poisoned-rows + quarantine + retry.
- **Correctness oracle:** seeded tables carry a deterministic checksum column; "exactly once" is always asserted by recomputing checksums, never by trusting counters.
- CI (GitHub Actions): lint → unit → integration → e2e; load test nightly.

---

## 4. First Session of Actual Coding (when you say go)

1. `go mod init`, GoFr scaffold, docker-compose with control-store Postgres + a seeded target DB.
2. Migrations 001–006 + models + stores, with store tests.
3. Keyset batch fetcher + its unit tests.

That gets us to "rows are flowing through the engine" on day one.
