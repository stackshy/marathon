import { useEffect, useRef, useState } from "react";
import { api, liveSocket } from "../api";
import type { Progress, QuarantinedRow, Run, RunEvent } from "../types";
import { AreaChart, Badge, fmt, timeAgo } from "../components/widgets";

function Readout({ label, value, tone }: { label: string; value: React.ReactNode; tone?: "accent" | "good" }) {
  return (
    <div className={`readout ${tone ?? ""}`}>
      <div className="v">{value}</div>
      <div className="k">{label}</div>
    </div>
  );
}

export function RunLive({ runId, onBack }: { runId: number; onBack: () => void }) {
  const [run, setRun] = useState<Run | null>(null);
  const [rate, setRate] = useState(0);
  const [history, setHistory] = useState<number[]>([]);
  const [quarantine, setQuarantine] = useState<QuarantinedRow[]>([]);
  const [events, setEvents] = useState<RunEvent[]>([]);
  const [notice, setNotice] = useState("");
  const [speed, setSpeed] = useState<number | null>(null);
  const [speedMax, setSpeedMax] = useState(100000);
  const [adaptive, setAdaptive] = useState(false);
  const [conn, setConn] = useState<"connecting" | "live" | "reconnecting">("connecting");
  const last = useRef<{ t: number; processed: number } | null>(null);
  const speedTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);

  // Clear a pending slider-debounce timer on unmount (avoid setState-after-unmount).
  useEffect(() => () => { if (speedTimer.current) clearTimeout(speedTimer.current); }, []);

  // Load the task's current throttle to initialize the slider.
  useEffect(() => {
    if (!run) return;
    api.getTask(run.task_id)
      .then((t) => {
        setSpeed(t.rate_per_sec);
        setSpeedMax(Math.max(100000, (t.rate_per_sec || 0) * 2));
        setAdaptive(t.adaptive);
      })
      .catch(() => {});
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [run?.task_id]);

  const onSpeed = (v: number) => {
    setSpeed(v);
    if (speedTimer.current) clearTimeout(speedTimer.current);
    speedTimer.current = setTimeout(() => {
      api.setSpeed(runId, v).catch((e) => setNotice((e as Error).message));
    }, 250);
  };

  useEffect(() => {
    api.getRun(runId).then(setRun).catch(() => {});
    const close = liveSocket(
      runId,
      (p: Progress) => {
        if (!p) return;
        setRun((prev) => ({ ...(prev as Run), ...p, id: p.run_id }));
        const now = Date.now();
        if (last.current) {
          const dt = (now - last.current.t) / 1000;
          if (dt > 0.05) {
            const rps = Math.max(0, (p.rows_processed - last.current.processed) / dt);
            setRate(rps);
            setHistory((h) => [...h.slice(-79), rps]);
            last.current = { t: now, processed: p.rows_processed };
          }
        } else {
          last.current = { t: now, processed: p.rows_processed };
        }
        if (["succeeded", "failed", "killed"].includes(p.state)) loadSecondary();
      },
      setConn
    );
    return () => close();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [runId]);

  const loadSecondary = () => {
    api.quarantine(runId).then(setQuarantine).catch(() => {});
    api.events(runId).then(setEvents).catch(() => {});
  };
  useEffect(() => {
    loadSecondary();
    const i = setInterval(loadSecondary, 4000);
    return () => clearInterval(i);
  }, [runId]);

  const act = async (action: "pause" | "resume" | "kill") => {
    setNotice("");
    try {
      setRun(await api.control(runId, action));
    } catch (e) {
      setNotice((e as Error).message);
    }
  };

  const retry = async () => {
    try {
      const r = await api.retryQuarantine(runId);
      setNotice(`Retried ${r.attempted}: ${r.resolved} resolved, ${r.still_bad} still failing.`);
      loadSecondary();
    } catch (e) {
      setNotice((e as Error).message);
    }
  };

  if (!Number.isFinite(runId)) {
    return (
      <div className="content">
        <div className="notice err">Invalid run id.</div>
        <button className="btn" style={{ marginTop: 12 }} onClick={onBack}>← Back to tasks</button>
      </div>
    );
  }
  if (!run) return <div className="content">Loading run {runId}…</div>;
  const q = Array.isArray(quarantine) ? quarantine : [];
  const ev = Array.isArray(events) ? events : [];
  const active = run.state === "running" || run.state === "paused";
  const pct = Math.max(0, Math.min(100, Number(run.percent) || 0));
  const eta =
    run.state === "running" && rate > 0 && run.rows_total > 0
      ? `${Math.max(0, Math.round((run.rows_total - run.rows_processed) / rate))}s`
      : "—";

  return (
    <>
      <header className="pagehead">
        <button className="btn ghost" onClick={onBack}>← Tasks</button>
        <div>
          <h1>Run {run.id}</h1>
          <div className="sub">Live execution console</div>
        </div>
        <div className="spacer" />
        {active && conn !== "live" && (
          <span className="reconnect-chip">{conn === "connecting" ? "Connecting…" : "Reconnecting…"}</span>
        )}
        <Badge state={run.state} />
      </header>

      <div className="content">
        <div className="grid-hero">
          <div className="card card-pad run-hero">
            <div className="pct">
              <b className="tnum">{pct.toFixed(1)}</b>
              <span>%</span>
              <span className="of tnum">{fmt(run.rows_processed)} / {fmt(run.rows_total)}</span>
            </div>
            <div className="track"><div className="fill" style={{ width: `${pct}%` }} /></div>

            <div className="readouts">
              <Readout label="processed" value={<span className="tnum">{fmt(run.rows_processed)}</span>} tone="accent" />
              <Readout label="affected" value={<span className="tnum">{fmt(run.rows_affected)}</span>} tone="good" />
              <Readout label="rows / sec" value={<span className="tnum">{fmt(Math.round(rate))}</span>} tone="accent" />
              <Readout label="eta" value={<span className="tnum">{eta}</span>} />
            </div>

            <div className="chart-wrap">
              <div className="cap"><span className="l">Throughput</span><span className="r tnum">{fmt(Math.round(rate))} rows/s</span></div>
              <AreaChart data={history} />
            </div>

            {active && speed !== null && (
              <div className="speed">
                <div className="cap">
                  <span className="l">Throttle {adaptive && <span className="auto-chip">AUTO</span>}</span>
                  <span className="r tnum">{speed === 0 ? (adaptive ? "Auto (no ceiling)" : "Max (unthrottled)") : `${adaptive ? "ceiling " : ""}${fmt(speed)} rows/s`}</span>
                </div>
                <input
                  type="range"
                  min={0}
                  max={speedMax}
                  step={500}
                  value={speed}
                  onChange={(e) => onSpeed(Number(e.target.value))}
                  aria-label="Throttle rate"
                />
                {adaptive && <div className="hint" style={{ marginTop: 6 }}>Auto-throttle adjusts the live rate by the target's latency; the slider sets the ceiling.</div>}
              </div>
            )}

            <div className="controls">
              {active && (
                <>
                  <button className="btn warn" onClick={() => act(run.state === "paused" ? "resume" : "pause")}>
                    {run.state === "paused" ? "Resume" : "Pause"}
                  </button>
                  <button className="btn danger" onClick={() => act("kill")}>Abort</button>
                </>
              )}
              {run.state === "failed" && <button className="btn primary" onClick={() => act("resume")}>Resume from checkpoint</button>}
              {run.state === "succeeded" && <span className="done-note">✓ Completed — {fmt(run.rows_affected)} rows affected</span>}
            </div>

            {run.error && <div className="notice err">{run.error}</div>}
            {notice && <div className="notice info">{notice}</div>}
          </div>

          <div className="card card-pad">
            <div className="panel-head">
              <h3>Quarantine</h3>
              <div className="spacer" />
              <span className="count-chip">{q.length}</span>
            </div>
            {q.length === 0 ? (
              <p style={{ color: "var(--faint)", margin: 0, fontSize: 13 }}>No failed rows.</p>
            ) : (
              <>
                <button className="btn block" style={{ marginBottom: 12 }} onClick={retry}>Retry pending rows</button>
                <div style={{ maxHeight: 240, overflowY: "auto" }}>
                  {q.map((q) => (
                    <div className="qrow" key={q.id}>
                      <span className="mono">{q.row_key}</span>
                      <span className={`pill ${q.retry_state}`}>{q.retry_state}</span>
                      <span className="err">{q.error}</span>
                    </div>
                  ))}
                </div>
              </>
            )}
          </div>
        </div>

        <div className="card card-pad" style={{ marginTop: 20 }}>
          <div className="panel-head">
            <h3>Audit trail</h3>
            <div className="spacer" />
            <span className="count-chip">{ev.length}</span>
          </div>
          <div className="timeline">
            {ev.length === 0 && <p style={{ color: "var(--faint)", margin: 0, fontSize: 13 }}>No events yet.</p>}
            {ev.map((e) => (
              <div className="evrow" key={e.id}>
                <span className="ev-actor">{e.actor}</span>
                <span className="ev-name">{e.event}</span>
                {e.detail && <span style={{ color: "var(--ink-2)" }}>{e.detail}</span>}
                <span className="when">{timeAgo(e.created_at)}</span>
              </div>
            ))}
          </div>
        </div>
      </div>
    </>
  );
}
