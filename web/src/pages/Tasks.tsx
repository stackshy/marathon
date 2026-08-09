import { useEffect, useState } from "react";
import { api } from "../api";
import type { Run, Task } from "../types";
import { Badge, fmt, timeAgo } from "../components/widgets";

const ACTIVE = ["queued", "running", "paused"];

export function Tasks({ onOpenRun, onNew }: { onOpenRun: (runId: number) => void; onNew: () => void }) {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [runs, setRuns] = useState<Record<number, Run[]>>({});
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState<number | null>(null);

  const loadRuns = (list: Task[]) => {
    list.forEach((t) => {
      api.listRuns(t.id).then((rs) => setRuns((prev) => ({ ...prev, [t.id]: rs }))).catch(() => {});
    });
  };

  const refresh = () => api.listTasks().then((list) => { setTasks(list); loadRuns(list); }).catch((e) => setErr(e.message));

  useEffect(() => {
    refresh();
    const i = setInterval(() => setTasks((t) => { loadRuns(t); return t; }), 4000);
    return () => clearInterval(i);
  }, []);

  const activeRun = (t: Task) => (runs[t.id] || []).find((r) => ACTIVE.includes(r.state));

  const start = async (t: Task) => {
    setErr("");
    setBusy(t.id);
    try {
      onOpenRun((await api.startRun(t.id)).id);
    } catch (e) {
      // If it's already running, just open the run that's live.
      const rs = await api.listRuns(t.id).catch(() => [] as Run[]);
      const active = rs.find((r) => ACTIVE.includes(r.state));
      if (active) onOpenRun(active.id);
      else setErr((e as Error).message);
    }
    setBusy(null);
  };

  return (
    <>
      <header className="pagehead">
        <div>
          <h1>Tasks</h1>
          <div className="sub">Reusable data operations. Start a run, or open one to see details.</div>
        </div>
        <div className="spacer" />
        <button className="btn primary" onClick={onNew}>+ New operation</button>
      </header>

      <div className="content">
        {err && <div className="notice err">{err}</div>}

        {tasks.length === 0 ? (
          <div className="card empty">
            <div className="big">▤</div>
            <div>No tasks yet.</div>
            <div style={{ marginTop: 14 }}>
              <button className="btn primary" onClick={onNew}>Create your first operation</button>
            </div>
          </div>
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
            {tasks.map((t) => {
              const rs = runs[t.id] || [];
              const active = activeRun(t);
              return (
                <div className="card card-pad" key={t.id}>
                  <div style={{ display: "flex", alignItems: "center", gap: 16 }}>
                    <div>
                      <div className="tname" style={{ fontSize: 16, fontWeight: 640 }}>{t.name}</div>
                      <div className="tmeta">
                        <span className={`pill ${t.target_driver === "mysql" ? "mysql" : "pg"}`}>{t.target_driver || "postgres"}</span>
                        <span className="pill">{t.operation_type === "http" ? "http callback" : "sql"}</span>
                        <span>{t.source_table} · batch {fmt(t.batch_size)}</span>
                        <span>· {t.adaptive ? `auto ≤ ${t.rate_per_sec ? fmt(t.rate_per_sec) : "50k"}/s` : t.rate_per_sec ? `${fmt(t.rate_per_sec)}/s` : "max rate"}</span>
                        {t.schedule_seconds > 0 && <span>· ⟳ every {t.schedule_seconds}s</span>}
                      </div>
                    </div>
                    <div className="spacer" style={{ flex: 1 }} />
                    {active ? (
                      <button className="btn primary" onClick={() => onOpenRun(active.id)}>View live run →</button>
                    ) : (
                      <button className="btn primary" disabled={busy === t.id} onClick={() => start(t)}>
                        {busy === t.id ? "Starting…" : "▶ Start run"}
                      </button>
                    )}
                  </div>

                  {rs.length > 0 && (
                    <div className="runs-strip">
                      <div className="eyebrow" style={{ marginBottom: 8 }}>Runs</div>
                      {rs.slice(0, 5).map((r) => (
                        <div className="runline" key={r.id} onClick={() => onOpenRun(r.id)}>
                          <span className="rid">#{r.id}</span>
                          <Badge state={r.state} />
                          <span className="rprog tnum">{fmt(r.rows_processed)} / {fmt(r.rows_total)}</span>
                          <div className="minitrack"><div style={{ width: `${Math.max(0, Math.min(100, r.percent))}%` }} /></div>
                          <span className="rwhen">{timeAgo(r.started_at)}</span>
                          <span className="rgo">Details →</span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </div>
    </>
  );
}
