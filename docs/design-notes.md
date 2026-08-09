# MARATHON

**The production data-operations engine. Stop writing one-off backfill scripts.**

> Backend: Go + [GoFr](https://gofr.dev) · Frontend: React dashboard · License: Open source (Apache-2.0)

---

## 1. The Problem

Every backend team on Earth eventually faces the same task: **change a lot of data in a live production database, without breaking production.**

Real, everyday examples:

- You added a new column `full_name` and need to backfill it for **80 million existing users**.
- A bug wrote corrupted prices for 3 weeks — you must **repair 12 million order rows**.
- Compliance says all phone numbers must be **re-encrypted with a new key**.
- You're migrating from one table/service to another and must **copy + transform 200M rows** while the system stays live.
- A GDPR request means finding and scrubbing a user's data across 14 tables.

### How every company does it today

Someone writes a **one-off script** (`backfill_v2_final_REALLY_FINAL.py`). Then:

| What happens | Why it hurts |
|---|---|
| Script hammers the DB at full speed | Production latency spikes, on-call gets paged, script gets killed |
| Script dies at 60% (deploy, OOM, network blip) | **No checkpoint.** Nobody knows which rows were done. Re-running risks double-applying |
| No dry-run | First real test is against production data |
| No visibility | Progress monitoring = someone running `SELECT COUNT(*)` in a loop, sweating |
| No pause button | The only control is `kill -9` |
| Some rows fail mid-run | Errors scroll past in a terminal and are lost forever |
| Script is thrown away | Next quarter, a different engineer rewrites the same thing, with the same bugs |

This is not a niche pain. It happens at **every company that has a database and more than a year of data** — startups, banks, e-commerce, SaaS. It is risky enough that engineers dread it, and common enough that it happens monthly.

### Why is there no solution?

There almost isn't one — that's the opportunity:

- **Shopify `maintenance_tasks`** — solves exactly this, but it's a Ruby-on-Rails gem. Useless for Go/Node/Java/Python shops (i.e., most of the industry).
- **gh-ost / pt-online-schema-change** — schema changes (DDL) only, MySQL only. Not data backfills.
- **Airflow / Temporal** — generic orchestrators. They can *schedule* your script but give you none of the safety: no checkpointing of row cursors, no adaptive throttling, no dry-run, no quarantine. You still write all the dangerous parts yourself.
- **Internal tools** — Stripe, Shopify, Uber each built one privately. **No open, language-agnostic, self-hostable product exists.**

**MARATHON is that missing product.**

---

## 2. The Solution

MARATHON is a self-hosted engine + dashboard that runs large data operations **safely by default**:

1. **Define a task** — a source (table + cursor column, or SQL query), a batch size, and an operation (SQL template, or an HTTP callback into *your* service — which makes MARATHON usable from any language/stack).
2. **Dry-run it** — see exactly how many rows would be touched and a sample of before/after diffs. Zero writes.
3. **Run it** — the engine processes checkpointed batches through a worker pool with an adaptive throttle that automatically slows down when database latency rises.
4. **Watch it live** — progress bar, rows/sec, ETA, DB-latency graph, live log tail, streamed over websockets.
5. **Control it** — pause, resume, change speed with a slider, or hit the kill switch. Any time.
6. **Survive anything** — node crashes? The run **resumes from its last checkpoint**, not from row zero.
7. **Handle failures like an adult** — rows that error don't kill the run; they go to a **quarantine** where you inspect, fix, and retry just those rows.
8. **Audit everything** — every run, every state change, every retry is recorded. Compliance-friendly.

### One-line pitch per audience

- **For engineers:** "Never write a scary backfill script again."
- **For engineering managers:** "Data operations become reviewable, auditable, resumable — not tribal heroics."
- **For companies:** "Self-hosted, open source, works with your existing Postgres/MySQL, integrates with any language via HTTP callbacks."

---

## 3. Top-Level Architecture

Designed with a strict **control plane / data plane split** — the single most important decision for scalability. The control plane decides *what* should run; stateless workers do the actual data processing and can be scaled horizontally from 1 to N.

```
                                ┌──────────────────────────┐
                                │        DASHBOARD          │
                                │   React SPA (websockets)  │
                                └────────────┬─────────────┘
                                             │ HTTPS / WSS
                                             ▼
 ┌───────────────────────────────────────────────────────────────────────────┐
 │                          CONTROL PLANE (GoFr)                             │
 │                     stateless — scale horizontally                        │
 │                                                                           │
 │  ┌──────────────┐  ┌───────────────┐  ┌──────────────┐  ┌─────────────┐  │
 │  │  API Gateway  │  │ Task Registry │  │ Run           │  │ Auth /      │  │
 │  │  REST + WS    │  │ (definitions, │  │ Orchestrator  │  │ RBAC /      │  │
 │  │               │  │  validation)  │  │ (state machine│  │ Audit log   │  │
 │  │               │  │               │  │  + scheduler) │  │             │  │
 │  └──────────────┘  └───────────────┘  └──────┬───────┘  └─────────────┘  │
 └────────────────────────────────────────────── │ ──────────────────────────┘
                    │                            │ leases batches
                    │ durable state              ▼
        ┌───────────▼───────────┐   ┌─────────────────────────────────────┐
        │   CONTROL STORE       │   │      COORDINATION LAYER (Redis)      │
        │   (PostgreSQL)        │   │  batch leases · worker heartbeats    │
        │                       │   │  throttle tokens · pub/sub progress  │
        │  tasks · runs         │   └───────────────┬─────────────────────┘
        │  checkpoints          │                   │
        │  quarantine · events  │                   │ pull lease / report
        └───────────────────────┘                   ▼
 ┌───────────────────────────────────────────────────────────────────────────┐
 │                        DATA PLANE — WORKER FLEET (GoFr)                   │
 │                 stateless — scale 1 → N nodes, auto-recover               │
 │                                                                           │
 │   ┌─────────────────┐   ┌─────────────────┐   ┌─────────────────┐        │
 │   │    Worker 1      │   │    Worker 2      │   │    Worker N      │        │
 │   │ ┌─────────────┐ │   │                  │   │                  │        │
 │   │ │Batch Engine  │ │   │  (same)          │   │  (same)          │        │
 │   │ │Adaptive      │ │   │                  │   │                  │        │
 │   │ │Throttler     │ │   │                  │   │                  │        │
 │   │ │Checkpointer  │ │   │                  │   │                  │        │
 │   │ └─────────────┘ │   │                  │   │                  │        │
 │   └────────┬────────┘   └────────┬────────┘   └────────┬────────┘        │
 └────────────┼─────────────────────┼─────────────────────┼─────────────────┘
              │ reads/writes in     │                     │
              │ throttled batches   │                     │
              ▼                     ▼                     ▼
 ┌───────────────────────────┐          ┌───────────────────────────────────┐
 │   CUSTOMER'S DATABASE(S)  │          │  CUSTOMER'S SERVICE (optional)     │
 │   Postgres · MySQL · ...  │          │  HTTP callback per batch —         │
 │   (the data being fixed)  │          │  lets ANY language own the logic   │
 └───────────────────────────┘          └───────────────────────────────────┘
```

**Key property:** MARATHON's own state (control store) is fully separate from the customer's data. Kill any MARATHON component and the customer's database is untouched and consistent; the run resumes from its last checkpoint.

### Deployment shapes (same binary, three sizes)

1. **Solo mode** — one binary runs control plane + one embedded worker + SQLite/Postgres. `docker run marathon`. This is how a developer tries it in 5 minutes. *Adoption wedge.*
2. **Team mode** — control plane + 2–5 workers + Postgres + Redis via docker-compose/Helm.
3. **Fleet mode** — control plane replicas behind a load balancer, autoscaled worker fleet on Kubernetes, HA Postgres + Redis. This is how a large company runs hundreds of concurrent operations.

The architecture is identical in all three — only the replica counts change. That's what makes it "scalable in all cases" without being over-engineered for the first user.

---

## 4. Component Deep-Dive

### 4.1 Run Orchestrator (control plane)
The brain. Owns the run lifecycle state machine:

```
            ┌────────┐  start   ┌─────────┐  complete  ┌──────────┐
 draft ───▶ │ queued │ ───────▶ │ running │ ─────────▶ │ succeeded │
            └────────┘          └─┬─┬─┬───┘            └──────────┘
                                  │ │ │ pause/resume  ┌──────────┐
                                  │ │ └──────────────▶│  paused  │──▶ running
                                  │ │    kill         └──────────┘
                                  │ └────────────────▶ killed
                                  │      fatal error
                                  └──────────────────▶ failed (resumable)
```

- Splits a run into **batch leases** (e.g., "rows with cursor between X and Y").
- Publishes leases to Redis; workers pull them.
- Detects dead workers via missed heartbeats → re-issues their leases (crash recovery with zero manual action).
- GoFr cron drives scheduled/recurring tasks and stuck-run detection.

### 4.2 Batch Engine (workers)
- **Keyset pagination only** (`WHERE id > $cursor ORDER BY id LIMIT $batch`) — never `OFFSET`, which collapses on big tables.
- Executes the operation per batch: parameterized SQL template **or** HTTP callback (`POST /your-service/batch` with the rows; your service replies per-row success/failure). The callback mode is what makes MARATHON language-agnostic and enterprise-friendly — business logic stays in *their* codebase.
- Each batch is wrapped so it is **idempotent to retry**: batch boundary + checkpoint are committed atomically, so a re-delivered lease can never double-apply a completed batch.

### 4.3 Checkpointer
- After every committed batch: append `(run_id, cursor, stats)` to the checkpoint log (append-only, in the control store).
- Resume = read last checkpoint, continue. Works after crash, kill, deploy, or a week-long pause.

### 4.4 Adaptive Throttler — the crown jewel
A feedback control loop, not a dumb rate limit:

- Continuously samples the target DB's health signals (query latency; optionally replication lag).
- Token bucket in Redis (shared across all workers of a run) whose **refill rate is adjusted by the feedback loop**: latency climbing → shrink rate; healthy → gradually grow back (AIMD, like TCP congestion control).
- Manual override: the dashboard speed slider and a global **kill switch** write directly to the same bucket.
- Result: MARATHON is *polite to production by default* — the property that makes DBAs and SREs allow it near real databases.

### 4.5 Dry-Run Engine
- Walks the same batches, executes reads only, computes affected-row counts and a sample of before/after diffs (for SQL-template ops).
- Output is a reviewable report — teams can attach it to a change-management ticket. This single feature turns "scary script" into "approved change".

### 4.6 Quarantine
- A row-level failure never kills the run: the row + error land in `quarantined_rows`.
- Dashboard: inspect payloads, group by error type, edit, retry selected/all.
- End of run reports: `12,400,000 succeeded · 312 quarantined`.

### 4.7 Progress Streamer
- Workers publish per-batch stats to Redis pub/sub → control plane fans out to dashboard websockets.
- Live: progress %, rows/sec, ETA, DB latency, error rate, per-worker view.

### 4.8 Auth, RBAC, Audit
- Roles: **viewer** (watch), **operator** (start/pause/retry), **admin** (define tasks, manage connections).
- DB credentials encrypted at rest (AES-GCM via KMS/env key); secrets never returned by any API.
- Every state transition writes an immutable `run_events` audit row. SOC2-friendly from day one — this is what makes *companies* (not just devs) adopt it.

---

## 5. Reliability & Safety Guarantees

| Guarantee | Mechanism |
|---|---|
| A completed batch is never re-applied | Checkpoint committed atomically with batch boundary; leases are idempotent |
| A crashed run resumes exactly where it stopped | Append-only checkpoint log; orchestrator re-issues the dead worker's lease |
| Production DB is never overwhelmed | AIMD adaptive throttle shared across workers + hard rate ceiling + kill switch |
| No surprise writes | Mandatory dry-run capability; tasks can require a dry-run before first real run (policy setting) |
| Row failures don't destroy hours of progress | Quarantine + partial-success accounting |
| Every action is attributable | RBAC + immutable audit log |
| MARATHON failure ≠ data failure | Control store fully separate from customer DB; workers are stateless |

---

## 6. Data Model (control store)

```
tasks             id · name · connection_id · source (table/query, cursor_col)
                  batch_size · operation (sql_template | http_callback)
                  throttle_config · policy (dry_run_required, max_rate) · created_by

runs              id · task_id · state · started_at · finished_at
                  totals (planned/succeeded/failed) · last_checkpoint_id · triggered_by

checkpoints       id · run_id · cursor_value · batch_stats · committed_at   (append-only)

batch_leases      id · run_id · range (from/to cursor) · worker_id · state
                  heartbeat_at                                                (active runs)

quarantined_rows  id · run_id · row_key · payload · error · retry_state

connections       id · name · driver (postgres|mysql) · encrypted_dsn

run_events        id · run_id · actor · event · detail · at                  (audit, append-only)
```

---

## 7. API Surface

```
POST   /api/tasks                    create task definition
POST   /api/tasks/{id}/dry-run       run read-only analysis, returns report
POST   /api/tasks/{id}/runs          start a run
GET    /api/runs/{id}                run status + stats
PATCH  /api/runs/{id}                { action: pause | resume | kill, speed?: n }
WS     /api/runs/{id}/live           live progress stream
GET    /api/runs/{id}/quarantine     list failed rows
POST   /api/quarantine/retry         retry selected rows
GET    /api/runs/{id}/events         audit trail
POST   /api/connections              register a target database
```

Plus a **CLI** (`marathon run <task>`, `marathon status`) so it works in CI/CD pipelines and for terminal-native engineers.

---

## 8. GoFr Mapping (why this is a flagship GoFr project)

| MARATHON need | GoFr feature |
|---|---|
| REST API + middleware | GoFr HTTP server, routing, middleware |
| Postgres/MySQL access | GoFr datasource support |
| Redis coordination | GoFr Redis integration |
| Scheduled tasks, stuck-run sweeper | GoFr cron |
| Progress fan-out | GoFr pub/sub |
| Observability of MARATHON itself | GoFr built-in metrics, tracing, structured logs, health checks |
| Config across solo/team/fleet modes | GoFr config management |

---

## 9. Frontend (5 screens, mission-control aesthetic)

1. **Tasks** — list, create/edit task (guided form: pick connection → table → cursor → operation → batch/throttle).
2. **Dry-Run Report** — affected count, before/after sample diff viewer, "promote to run" button.
3. **Run Live View** — the screenshot screen: big progress bar, rows/sec sparkline, ETA, DB-latency graph, per-worker panel, live log tail, speed slider, PAUSE / KILL buttons.
4. **Quarantine** — failed rows grouped by error, payload inspector, retry controls.
5. **History & Audit** — past runs, event timelines, exportable reports.

React + Tailwind, dark theme, websocket-driven. The Run Live View is the marketing asset — it must look like a rocket-launch console.

---

## 10. Why Companies Will Adopt It

1. **Bottom-up wedge:** a single engineer can `docker run marathon` for one scary backfill. No procurement, no platform migration. That one successful run converts the team.
2. **Language-agnostic:** HTTP-callback operations mean Java/Node/Python/Go shops all use it without rewriting logic.
3. **Self-hosted & open source:** data never leaves their network — the requirement that kills SaaS competitors in banking/health.
4. **Compliance story:** dry-run reports + audit log + RBAC turn ad-hoc scripts into controlled changes (SOC2/ISO auditors love this).
5. **No lock-in:** it operates on their existing databases; removing MARATHON leaves everything intact.
6. **Future monetization (optional):** open core → paid tier with SSO, multi-tenant orgs, policy controls, managed cloud.

---

## 11. Build Roadmap

**Phase 1 — Core engine (MVP, ~2 weeks)**
Solo mode. Postgres target. Task definition, keyset batch engine, checkpointing, crash-resume, pause/kill, fixed-rate throttle, CLI + minimal REST.

**Phase 2 — Safety & visibility (~2 weeks)**
Dry-run engine + report. Quarantine + retry. Websocket progress streaming. Run Live View dashboard + Tasks screen.

**Phase 3 — Scale-out (~2 weeks)**
Redis batch leases + heartbeats, multi-worker fleet, adaptive (AIMD) throttler, dead-worker recovery, Helm chart.

**Phase 4 — Enterprise polish**
MySQL adapter, HTTP-callback operations, RBAC + audit UI, scheduled tasks, connection vault, docs site, demo GIF, launch (Show HN / r/golang / GoFr community).

---

## 12. Open Questions (to discuss)

1. **MVP target DB:** Postgres first (my recommendation), MySQL in Phase 4 — agree?
2. **Operation types for MVP:** SQL-template only first, HTTP callback in Phase 4?
3. **Solo-mode store:** embed SQLite for zero-dependency trial, or require Postgres from day one (simpler, one code path — my lean)?
4. **Name check:** "Marathon" collides with the old Mesosphere Marathon project — keep it, or pick a fresh name before the repo goes public?
5. **Cloud/SaaS ambition now or later?** (Recommendation: later; self-hosted OSS first.)
