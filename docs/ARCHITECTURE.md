# Architecture

The whole system is built around one idea: **separate deciding what to run from
doing the work.** The control plane decides; stateless workers do the batches.
Everything either side needs to survive a crash lives in Postgres (durable state)
and Redis (coordination), so any process can die and be replaced.

## The pieces

```
                    ┌───────────────────────────┐
                    │        Dashboard          │
                    │   React SPA (HTTP + WS)    │
                    └─────────────┬─────────────┘
                                  │
                    ┌─────────────▼─────────────┐
                    │       CONTROL PLANE        │      stateless —
                    │   (GoFr: API, orchestrator,│      run 1 or many
                    │    scheduler, monitor)     │
                    └───────┬───────────┬────────┘
             durable state  │           │  leases + heartbeats
                    ┌───────▼───┐   ┌───▼──────────┐
                    │ PostgreSQL│   │    Redis     │
                    │  control  │   │ coordination │
                    │   store   │   │  (fleet)     │
                    └───────────┘   └───┬──────────┘
                                        │ claim work
                    ┌───────────────────▼────────────────┐
                    │          WORKER FLEET               │   stateless —
                    │  (batch engine · throttle ·         │   scale 1 → N
                    │   checkpointer · quarantine)        │
                    └───────┬─────────────────────┬───────┘
                            │ throttled batches   │ optional HTTP callback
                    ┌───────▼───────┐     ┌───────▼──────────┐
                    │ YOUR DATABASE │     │  YOUR SERVICE    │
                    │ Postgres/MySQL│     │ (any language)   │
                    └───────────────┘     └──────────────────┘
```

The control store is Marathon's own database — completely separate from the
customer database it operates on. Kill any Marathon process and the customer data
is untouched and consistent.

**Solo mode** runs the control plane and one worker in a single process (the
`marathon` binary) and skips Redis — perfect for a laptop or one machine.
**Fleet mode** splits them into `server` and `worker` binaries that coordinate
through Redis. Same code, same guarantees; you just add worker processes to go
faster.

## A run, start to finish

```
 define task ──▶ dry-run (optional, no writes) ──▶ start run
                                                       │
        ┌──────────────────────────────────────────────┘
        ▼
   ┌─────────────────────────────────────────────┐
   │  for each batch, until the table is walked:  │
   │                                              │
   │   1. take a token from the rate limiter      │
   │   2. fetch the next N keys  (keyset paging)  │
   │   3. run the operation on that range         │◀── commits on the target
   │   4. write a checkpoint  (cursor + counts)   │◀── then commits to control store
   │   5. push progress to the dashboard (WS)     │
   └─────────────────────────────────────────────┘
        │
        ▼
   succeeded   (or paused / killed / failed along the way)
```

Rows are walked with **keyset pagination** (`WHERE id > $last ORDER BY id LIMIT n`),
never `OFFSET` — that keeps every batch fast no matter how big the table is.

## Why a crash is safe

Step 3 commits on your database *before* step 4 writes the checkpoint. If the
process dies in between, the worst case is that one batch gets applied a second
time on resume — never skipped. That's why operations must be idempotent, which a
range `UPDATE ... WHERE id BETWEEN lo AND hi` naturally is.

```
   batch committed on target ──▶ ✗ CRASH ✗ ──▶ checkpoint never written
                                                      │
                                        resume reads last checkpoint
                                                      │
                                        re-runs that one batch (safe, idempotent)
                                                      │
                                                   continues
```

The state machine guards every transition in SQL, so a pause racing with the
worker finishing, or two control actions at once, can't corrupt the run:

```
  queued ──▶ running ──▶ succeeded
                │  ▲ └──▶ failed ──▶ (resume) ──▶ running
                ▼  │
              paused ──▶ running
              (any non-terminal) ──▶ killed
```

## How the fleet stays correct

In fleet mode the control plane slices the key space into **leases** and puts
them in a Redis queue. Each worker claims one lease at a time, processes it, and
marks it done. While it works, it sends a heartbeat.

If a worker dies, its heartbeat goes stale. The control-plane monitor notices,
puts that lease back on the queue, and another worker picks it up. Because leases
are idempotent, re-doing one is harmless.

```
   control plane:  split into leases ──▶ [ Redis queue ]

   worker A  ── claim ──▶ lease 3 ──▶ ✗ dies ✗   (heartbeat stops)
                                          │
   monitor   ── heartbeat stale ──▶ requeue lease 3
                                          │
   worker B  ── claim ──▶ lease 3 ──▶ done ✓

   result: every row covered exactly once; duplicates bounded to the one
           reprocessed lease.
```

The rate limiter in fleet mode is adaptive: it watches the target database's
latency and backs off when it climbs, then eases back up — the same
increase/decrease idea TCP uses for congestion control.

## Handling rows that fail

A single bad row shouldn't kill a run. If a batch fails, the worker retries the
rows one at a time; the ones that genuinely fail land in a **quarantine** with
their error, and the run keeps going. You inspect them later and retry. If *every*
row in a batch fails, that's a real problem (bad SQL, dead target), so the run
fails instead of quarantining millions of rows.

## Where things live in the code

```
cmd/          marathon (solo) · server (control plane) · worker (fleet node)
internal/
  models/     task, run, state machine, cursor types
  store/      control-store queries (tasks, runs, checkpoints, quarantine, audit)
  engine/     the data plane: batch walking, throttle, runner, lease worker
  coord/      Redis leases, heartbeats, dead-worker reaping
  service/    orchestrator (run lifecycle) · dryrun
  handler/    HTTP + websocket endpoints
  auth/       API-key roles
  fleet/      worker manager
migrations/   control-store schema
web/          React dashboard
```
