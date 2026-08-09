import { useEffect, useState } from "react";
import { api } from "../api";
import type { Connection, DryRunReport } from "../types";
import { fmt } from "../components/widgets";

const PG_OP = "UPDATE users SET full_name = first_name || ' ' || last_name WHERE id >= $1 AND id <= $2 AND full_name IS NULL";
const MY_OP = "UPDATE users SET full_name = CONCAT(first_name, ' ', last_name) WHERE id >= ? AND id <= ? AND full_name IS NULL";

const PG_DSN = "postgres://user:pass@host:5432/dbname?sslmode=disable";
const MY_DSN = "user:pass@tcp(host:3306)/dbname";

type Form = {
  name: string;
  connection_id: number | null;
  target_driver: "postgres" | "mysql";
  target_dsn: string;
  source_table: string;
  cursor_column: string;
  row_filter: string;
  operation_type: "sql" | "http";
  operation_sql: string;
  operation_url: string;
  batch_size: number;
  rate_per_sec: number;
  adaptive: boolean;
  schedule_seconds: number;
};

const initial: Form = {
  name: "",
  connection_id: null,
  target_driver: "postgres",
  target_dsn: "postgres://demo:demo@localhost:5434/demo?sslmode=disable",
  source_table: "users",
  cursor_column: "id",
  row_filter: "full_name IS NULL",
  operation_type: "sql",
  operation_sql: PG_OP,
  operation_url: "",
  batch_size: 2000,
  rate_per_sec: 10000,
  adaptive: false,
  schedule_seconds: 0,
};

export function TaskWizard({
  onCreated,
  onOpenRun,
  onSetup,
}: {
  onCreated: () => void;
  onOpenRun: (runId: number) => void;
  onSetup: () => void;
}) {
  const [f, setF] = useState<Form>(initial);
  const [mode, setMode] = useState<"dsn" | "saved">("dsn");
  const [conns, setConns] = useState<Connection[]>([]);
  const [createdId, setCreatedId] = useState<number | null>(null);
  const [dry, setDry] = useState<DryRunReport | null>(null);
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState("");

  useEffect(() => {
    api.listConnections().then((list) => {
      setConns(list);
      // Prefer a saved connection when the user has one.
      if (list.length > 0) {
        setMode("saved");
        const c = list[0];
        const drv = (c.driver === "mysql" ? "mysql" : "postgres") as "postgres" | "mysql";
        setF((prev) => ({ ...prev, connection_id: c.id, target_driver: drv, target_dsn: "" }));
      }
    }).catch(() => {});
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Pick a saved connection: set connection_id, adopt its driver (for the SQL
  // placeholder style), and clear the inline DSN.
  const pickConnection = (id: number) => {
    const c = conns.find((x) => x.id === id);
    const drv = (c?.driver === "mysql" ? "mysql" : "postgres") as "postgres" | "mysql";
    setCreatedId(null); setDry(null);
    setF((prev) => ({
      ...prev,
      connection_id: id,
      target_driver: drv,
      target_dsn: "",
      operation_sql: prev.operation_sql === PG_OP || prev.operation_sql === MY_OP ? (drv === "mysql" ? MY_OP : PG_OP) : prev.operation_sql,
    }));
  };

  const switchMode = (m: "dsn" | "saved") => {
    setMode(m);
    setCreatedId(null); setDry(null);
    if (m === "dsn") setF((prev) => ({ ...prev, connection_id: null, target_dsn: initial.target_dsn }));
    else if (conns.length) pickConnection(conns[0].id);
  };

  const set = <K extends keyof Form>(k: K, v: Form[K]) => {
    setCreatedId(null); // any edit invalidates the saved draft
    setDry(null);
    setF((prev) => ({ ...prev, [k]: v }));
  };

  const switchDriver = (d: "postgres" | "mysql") => {
    setF((prev) => ({
      ...prev,
      target_driver: d,
      target_dsn: prev.target_dsn === PG_DSN_DEFAULT || prev.target_dsn === MY_DSN_DEFAULT || prev.target_dsn === initial.target_dsn ? (d === "mysql" ? MY_DSN : PG_DSN) : prev.target_dsn,
      operation_sql: prev.operation_sql === PG_OP || prev.operation_sql === MY_OP ? (d === "mysql" ? MY_OP : PG_OP) : prev.operation_sql,
    }));
    setCreatedId(null);
    setDry(null);
  };

  // Ensure the task exists (create once); returns its id.
  const ensure = async (): Promise<number> => {
    if (createdId) return createdId;
    const t = await api.createTask(f);
    setCreatedId(t.id);
    return t.id;
  };

  const doDry = async () => {
    setErr("");
    setBusy("dry");
    try {
      const id = await ensure();
      setDry(await api.dryRun(id));
    } catch (e) {
      setErr((e as Error).message);
    }
    setBusy("");
  };

  const submit = async (start: boolean) => {
    setErr("");
    setBusy(start ? "start" : "create");
    try {
      const id = await ensure();
      if (start) {
        onOpenRun((await api.startRun(id)).id);
      } else {
        onCreated();
      }
    } catch (e) {
      setErr((e as Error).message);
    }
    setBusy("");
  };

  const dsnHint = f.target_driver === "mysql" ? MY_DSN : PG_DSN;
  const phHint = f.target_driver === "mysql" ? "two ? placeholders" : "$1 (low) and $2 (high)";

  return (
    <>
      <header className="pagehead">
        <div>
          <h1>New operation</h1>
          <div className="sub">Point MARATHON at your database or service and describe the change.</div>
        </div>
        <div className="spacer" />
        <button className="btn ghost" onClick={onSetup}>Need help connecting? →</button>
      </header>

      <div className="content" style={{ maxWidth: 820 }}>
        {err && <div className="notice err">{err}</div>}

        <div className="card card-pad">
          {/* Step 1 — name */}
          <div className="step">
            <div className="step-num">1</div>
            <div className="step-body">
              <h3>Name this operation</h3>
              <p>A label you'll recognize in the run history.</p>
              <div className="field">
                <input placeholder="e.g. backfill-user-full-name" value={f.name} onChange={(e) => set("name", e.target.value)} />
              </div>
            </div>
          </div>

          {/* Step 2 — connect */}
          <div className="step">
            <div className="step-num">2</div>
            <div className="step-body">
              <h3>Connect your database</h3>
              <p>Use a saved connection, or enter a connection string directly. Marathon is self-hosted, so nothing leaves your network.</p>

              <div className="field">
                <div className="seg">
                  <button className={mode === "saved" ? "on" : ""} onClick={() => switchMode("saved")}>Saved connection</button>
                  <button className={mode === "dsn" ? "on" : ""} onClick={() => switchMode("dsn")}>Enter a DSN</button>
                </div>
              </div>

              {mode === "saved" ? (
                conns.length === 0 ? (
                  <div className="callout">
                    No saved connections yet. Add one on the <button className="btn ghost" style={{ padding: "0 4px" }} onClick={onSetup}>Connect your system</button> page, then come back.
                  </div>
                ) : (
                  <div className="field">
                    <label>Connection</label>
                    <select value={f.connection_id ?? ""} onChange={(e) => pickConnection(Number(e.target.value))}>
                      {conns.map((c) => (
                        <option key={c.id} value={c.id}>{c.name} ({c.driver})</option>
                      ))}
                    </select>
                    <div className="hint">The connection string stays encrypted — it's resolved only when a run starts.</div>
                  </div>
                )
              ) : (
                <>
                  <div className="field">
                    <label>Database engine</label>
                    <div className="seg">
                      <button className={f.target_driver === "postgres" ? "on" : ""} onClick={() => switchDriver("postgres")}>PostgreSQL</button>
                      <button className={f.target_driver === "mysql" ? "on" : ""} onClick={() => switchDriver("mysql")}>MySQL</button>
                    </div>
                  </div>
                  <div className="field">
                    <label>Connection string (DSN)</label>
                    <input value={f.target_dsn} onChange={(e) => set("target_dsn", e.target.value)} spellCheck={false} />
                    <div className="hint">Format: <span className="mono">{dsnHint}</span></div>
                  </div>
                  <div className="callout">
                    🔒 <strong>Least privilege:</strong> a dedicated DB user that can only <span className="mono">SELECT</span> the cursor column and <span className="mono">UPDATE/DELETE</span> the target table.
                  </div>
                </>
              )}
            </div>
          </div>

          {/* Step 3 — which rows */}
          <div className="step">
            <div className="step-num">3</div>
            <div className="step-body">
              <h3>Which rows to walk</h3>
              <p>MARATHON pages through the table by a sortable cursor column (usually the primary key) so it stays fast at any size.</p>
              <div className="row2">
                <div className="field">
                  <label>Table</label>
                  <input value={f.source_table} onChange={(e) => set("source_table", e.target.value)} />
                </div>
                <div className="field">
                  <label>Cursor column</label>
                  <input value={f.cursor_column} onChange={(e) => set("cursor_column", e.target.value)} />
                  <div className="hint">An indexed, ordered column (e.g. <span className="mono">id</span>).</div>
                </div>
              </div>
              <div className="field">
                <label>Row filter <span style={{ color: "var(--text-faint)", fontWeight: 400 }}>(optional)</span></label>
                <input value={f.row_filter} onChange={(e) => set("row_filter", e.target.value)} placeholder="full_name IS NULL" />
                <div className="hint">A <span className="mono">WHERE</span> fragment limiting which rows are considered. Leave blank for the whole table.</div>
              </div>
            </div>
          </div>

          {/* Step 4 — operation */}
          <div className="step">
            <div className="step-num">4</div>
            <div className="step-body">
              <h3>What to do to each batch</h3>
              <div className="field">
                <div className="seg">
                  <button className={f.operation_type === "sql" ? "on" : ""} onClick={() => set("operation_type", "sql")}>SQL on the database</button>
                  <button className={f.operation_type === "http" ? "on" : ""} onClick={() => set("operation_type", "http")}>HTTP callback to my service</button>
                </div>
              </div>

              {f.operation_type === "sql" ? (
                <div className="field">
                  <label>Operation SQL</label>
                  <textarea rows={3} value={f.operation_sql} onChange={(e) => set("operation_sql", e.target.value)} spellCheck={false} />
                  <div className="hint">A range <span className="mono">UPDATE</span>/<span className="mono">DELETE</span>. The batch bounds are {phHint}.</div>
                </div>
              ) : (
                <>
                  <div className="field">
                    <label>Your callback endpoint</label>
                    <input value={f.operation_url} onChange={(e) => set("operation_url", e.target.value)} placeholder="https://my-service.internal/marathon/apply" spellCheck={false} />
                  </div>
                  <div className="callout">
                    MARATHON reads each batch from your DB and <strong>POSTs</strong> it to your service — your code (any language) does the work.
                    <div className="codeblock" style={{ marginTop: 8 }}>{`→ POST  { "run_id": 7, "rows": [ { "_row_key": "i:1001", ...cols } ] }
← 200   { "results": [ { "row_key": "i:1001", "ok": true } ] }`}</div>
                    Rows you return <span className="mono">ok:false</span> are quarantined; the run keeps going.
                  </div>
                </>
              )}
            </div>
          </div>

          {/* Step 5 — tuning */}
          <div className="step">
            <div className="step-num">5</div>
            <div className="step-body">
              <h3>Pace &amp; schedule</h3>
              <div className="row3">
                <div className="field">
                  <label>Batch size</label>
                  <input type="number" value={f.batch_size} onChange={(e) => set("batch_size", +e.target.value)} />
                </div>
                <div className="field">
                  <label>{f.adaptive ? "Max rate (ceiling)" : "Rate (rows/sec)"}</label>
                  <input type="number" value={f.rate_per_sec} onChange={(e) => set("rate_per_sec", +e.target.value)} />
                  <div className="hint">{f.adaptive ? "Upper bound; auto-throttle stays below it." : "0 = unthrottled."}</div>
                </div>
                <div className="field">
                  <label>Repeat every (sec)</label>
                  <input type="number" value={f.schedule_seconds} onChange={(e) => set("schedule_seconds", +e.target.value)} />
                  <div className="hint">0 = manual only.</div>
                </div>
              </div>

              <label className="toggle-row">
                <input type="checkbox" checked={f.adaptive} onChange={(e) => set("adaptive", e.target.checked)} />
                <span>
                  <strong>Adaptive auto-throttle</strong>
                  <span className="hint"> — watch the target database's latency and slow down automatically when it's under load (like TCP congestion control). Your rate above becomes the ceiling.</span>
                </span>
              </label>
            </div>
          </div>

          {/* Actions */}
          <div className="controls" style={{ paddingTop: 6 }}>
            <button className="btn" disabled={!!busy || !f.name} onClick={doDry}>
              {busy === "dry" ? "Analyzing…" : "🔍 Dry-run preview"}
            </button>
            <div style={{ flex: 1 }} />
            <button className="btn" disabled={!!busy || !f.name} onClick={() => submit(false)}>
              {busy === "create" ? "Saving…" : "Save task"}
            </button>
            <button className="btn primary" disabled={!!busy || !f.name} onClick={() => submit(true)}>
              {busy === "start" ? "Starting…" : "Save & start ▶"}
            </button>
          </div>
        </div>

        {dry && (
          <div className="card card-pad" style={{ marginTop: 18 }}>
            <div className="panel-head">
              <h3>Dry-run preview</h3>
              <span className="count-chip">no writes</span>
            </div>
            <p style={{ color: "var(--text-dim)", marginTop: 0 }}>
              <strong style={{ color: "var(--text)" }}>{fmt(dry.planned_rows)}</strong> rows would be affected. Sample of the change:
            </p>
            {dry.samples.length > 0 && (
              <div className="difftable">
                <table>
                  <thead><tr><th>row</th><th>before</th><th>after</th></tr></thead>
                  <tbody>
                    {dry.samples.map((s) => (
                      <tr key={s.row_key}>
                        <td>{s.row_key}</td>
                        <td className="before">{JSON.stringify(s.before)}</td>
                        <td className="after">{s.after ? JSON.stringify(s.after) : "— (runs in your service)"}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )}
      </div>
    </>
  );
}

const PG_DSN_DEFAULT = initial.target_dsn;
const MY_DSN_DEFAULT = MY_DSN;
