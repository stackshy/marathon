import { useEffect, useState } from "react";
import { api } from "../api";
import type { Connection } from "../types";
import { timeAgo } from "../components/widgets";

function Connections() {
  const [conns, setConns] = useState<Connection[]>([]);
  const [name, setName] = useState("");
  const [driver, setDriver] = useState<"postgres" | "mysql">("postgres");
  const [dsn, setDsn] = useState("");
  const [msg, setMsg] = useState<{ kind: "ok" | "err"; text: string } | null>(null);
  const [busy, setBusy] = useState("");

  const refresh = () => api.listConnections().then(setConns).catch(() => {});
  useEffect(() => { refresh(); }, []);

  const test = async () => {
    setBusy("test"); setMsg(null);
    try {
      const r = await api.testDraftConnection({ driver, dsn });
      setMsg(r.ok ? { kind: "ok", text: "Connected successfully." } : { kind: "err", text: r.error || "Connection failed." });
    } catch (e) { setMsg({ kind: "err", text: (e as Error).message }); }
    setBusy("");
  };

  const save = async () => {
    setBusy("save"); setMsg(null);
    try {
      await api.createConnection({ name, driver, dsn });
      setName(""); setDsn(""); setMsg({ kind: "ok", text: "Connection saved." });
      refresh();
    } catch (e) { setMsg({ kind: "err", text: (e as Error).message }); }
    setBusy("");
  };

  const testSaved = async (id: number) => {
    setMsg(null);
    try {
      const r = await api.testConnection(id);
      setMsg(r.ok ? { kind: "ok", text: "Connected successfully." } : { kind: "err", text: r.error || "Connection failed." });
    } catch (e) { setMsg({ kind: "err", text: (e as Error).message }); }
  };

  const remove = async (id: number) => {
    try { await api.deleteConnection(id); refresh(); }
    catch (e) { setMsg({ kind: "err", text: (e as Error).message }); }
  };

  const dsnHint = driver === "mysql" ? "user:pass@tcp(host:3306)/dbname" : "postgres://user:pass@host:5432/dbname?sslmode=require";

  return (
    <div className="card card-pad" style={{ marginBottom: 24 }}>
      <h2 style={{ marginTop: 0 }}>Saved connections</h2>
      <p style={{ color: "var(--ink-2)", marginTop: 0 }}>
        Store a database connection once and reference it by name when you create an operation.
        The connection string is <strong>encrypted at rest</strong> and never shown again.
      </p>

      {conns.length > 0 && (
        <div style={{ marginBottom: 18 }}>
          {conns.map((c) => (
            <div className="qrow" key={c.id}>
              <strong style={{ minWidth: 180 }}>{c.name}</strong>
              <span className={`pill ${c.driver === "mysql" ? "mysql" : "pg"}`}>{c.driver}</span>
              <span style={{ color: "var(--faint)", fontSize: 12 }}>added {timeAgo(c.created_at)}</span>
              <div style={{ flex: 1 }} />
              <button className="btn" onClick={() => testSaved(c.id)}>Test</button>
              <button className="btn danger" onClick={() => remove(c.id)}>Delete</button>
            </div>
          ))}
        </div>
      )}

      <div className="row2">
        <div className="field">
          <label>Name</label>
          <input value={name} onChange={(e) => setName(e.target.value)} placeholder="prod-users-db" />
        </div>
        <div className="field">
          <label>Engine</label>
          <div className="seg">
            <button className={driver === "postgres" ? "on" : ""} onClick={() => setDriver("postgres")}>PostgreSQL</button>
            <button className={driver === "mysql" ? "on" : ""} onClick={() => setDriver("mysql")}>MySQL</button>
          </div>
        </div>
      </div>
      <div className="field">
        <label>Connection string (DSN)</label>
        <input value={dsn} onChange={(e) => setDsn(e.target.value)} spellCheck={false} placeholder={dsnHint} />
        <div className="hint">Format: <span className="mono">{dsnHint}</span></div>
      </div>

      <div className="controls" style={{ marginTop: 4 }}>
        <button className="btn" disabled={!!busy || !dsn} onClick={test}>{busy === "test" ? "Testing…" : "Test connection"}</button>
        <div style={{ flex: 1 }} />
        <button className="btn primary" disabled={!!busy || !name || !dsn} onClick={save}>{busy === "save" ? "Saving…" : "Save connection"}</button>
      </div>
      {msg && <div className={`notice ${msg.kind === "ok" ? "info" : "err"}`}>{msg.text}</div>}
    </div>
  );
}

export function Setup({ onNew }: { onNew: () => void }) {
  return (
    <>
      <header className="pagehead">
        <div>
          <h1>Connect your system</h1>
          <div className="sub">Save a connection, and learn how Marathon reaches your database or service.</div>
        </div>
        <div className="spacer" />
        <button className="btn primary" onClick={onNew}>+ New operation</button>
      </header>

      <div className="content">
        <Connections />

        <div className="card card-pad guide">
          <h2>The model</h2>
          <p>
            Marathon is <strong>self-hosted</strong> — you run it inside your own network (Docker, Kubernetes, a VM).
            It needs network access to your database host and nothing else. Your data never leaves your infrastructure.
          </p>
          <p>There are two ways to apply a change to each batch. You choose per operation:</p>

          <h2>Option A — SQL directly on the database</h2>
          <p>Marathon connects to your database and runs a range <span className="kbd">UPDATE</span>/<span className="kbd">DELETE</span> per batch, throttled and checkpointed.</p>
          <div className="codeblock">{`Postgres :  postgres://user:pass@host:5432/dbname?sslmode=require
MySQL    :  user:pass@tcp(host:3306)/dbname`}</div>
          <p>Use a least-privilege user — it only needs to read the cursor column and write the target table:</p>
          <div className="codeblock">{`CREATE USER marathon WITH PASSWORD '••••';
GRANT SELECT ON users TO marathon;      -- to walk rows
GRANT UPDATE ON users TO marathon;      -- to apply the change`}</div>

          <h2>Option B — HTTP callback to your service</h2>
          <p>
            When the logic belongs in your codebase (any language), Marathon still <em>reads</em> each batch from the DB,
            then <strong>POSTs</strong> the rows to an endpoint you provide. Your service does the work and reports per-row results.
          </p>
          <div className="codeblock">{`→  POST https://your-service/marathon/apply
   { "run_id": 7, "rows": [ { "_row_key": "i:1001", "id": 1001, ... } ] }

←  200 OK
   { "results": [ { "row_key": "i:1001", "ok": true },
                  { "row_key": "i:1002", "ok": false, "error": "…" } ] }`}</div>
          <p>Rows returned <span className="kbd">ok:false</span> are quarantined; the run keeps going.</p>

          <div style={{ marginTop: 22 }}>
            <button className="btn primary lg" onClick={onNew}>Create an operation →</button>
          </div>
        </div>
      </div>
    </>
  );
}
