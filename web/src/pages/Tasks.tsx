import { useEffect, useState } from "react";
import { api } from "../api";
import type { Task } from "../types";
import { fmt, timeAgo } from "../components/widgets";

export function Tasks({ onOpenRun, onNew }: { onOpenRun: (runId: number) => void; onNew: () => void }) {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState<number | null>(null);

  const refresh = () => api.listTasks().then(setTasks).catch((e) => setErr(e.message));
  useEffect(() => {
    refresh();
  }, []);

  const start = async (id: number) => {
    setErr("");
    setBusy(id);
    try {
      onOpenRun((await api.startRun(id)).id);
    } catch (e) {
      setErr((e as Error).message);
    }
    setBusy(null);
  };

  return (
    <>
      <header className="pagehead">
        <div>
          <h1>Tasks</h1>
          <div className="sub">Reusable data operations. Start a run, or create a new one.</div>
        </div>
        <div className="spacer" />
        <button className="btn primary" onClick={onNew}>+ New operation</button>
      </header>

      <div className="content">
        {err && <div className="notice err">{err}</div>}

        <div className="card">
          {tasks.length === 0 ? (
            <div className="empty">
              <div className="big">▤</div>
              <div>No tasks yet.</div>
              <div style={{ marginTop: 14 }}>
                <button className="btn primary" onClick={onNew}>Create your first operation</button>
              </div>
            </div>
          ) : (
            <div className="tasklist">
              {tasks.map((t) => (
                <div className="taskrow" key={t.id}>
                  <div>
                    <div className="tname">{t.name}</div>
                    <div className="tmeta">
                      <span className={`pill ${t.target_driver === "mysql" ? "mysql" : "pg"}`}>{t.target_driver || "postgres"}</span>
                      <span className="pill">{t.operation_type === "http" ? "http callback" : "sql"}</span>
                      <span>{t.source_table} · batch {fmt(t.batch_size)}</span>
                      <span>· {t.rate_per_sec ? `${fmt(t.rate_per_sec)}/s` : "max rate"}</span>
                      {t.schedule_seconds > 0 && <span>· ⟳ every {t.schedule_seconds}s</span>}
                      <span>· created {timeAgo(t.created_at)}</span>
                    </div>
                  </div>
                  <div className="spacer" />
                  <button className="btn primary" disabled={busy === t.id} onClick={() => start(t.id)}>
                    {busy === t.id ? "Starting…" : "▶ Start run"}
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </>
  );
}
