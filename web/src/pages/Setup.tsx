export function Setup({ onNew }: { onNew: () => void }) {
  return (
    <>
      <header className="pagehead">
        <div>
          <h1>Connect your system</h1>
          <div className="sub">How MARATHON reaches your database or service to do the work.</div>
        </div>
        <div className="spacer" />
        <button className="btn primary" onClick={onNew}>+ New operation</button>
      </header>

      <div className="content">
        <div className="card card-pad guide">
          <h2>The model</h2>
          <p>
            MARATHON is <strong>self-hosted</strong> — you run it inside your own network (Docker, Kubernetes, a VM).
            It needs network access to your database host and nothing else. Your data never leaves your infrastructure;
            there is no MARATHON cloud in the path.
          </p>
          <p>There are two ways to apply a change to each batch. You choose per operation:</p>

          <h2>Option A — SQL directly on the database</h2>
          <p>MARATHON connects to your database and runs a range <span className="kbd">UPDATE</span>/<span className="kbd">DELETE</span> per batch, throttled and checkpointed.</p>
          <ul>
            <li><strong>Give it a connection string (DSN).</strong> Postgres and MySQL are supported:</li>
          </ul>
          <div className="codeblock">{`Postgres :  postgres://user:pass@host:5432/dbname?sslmode=require
MySQL    :  user:pass@tcp(host:3306)/dbname`}</div>
          <ul>
            <li><strong>Use a least-privilege user.</strong> It only needs to read the cursor column and write the target table:</li>
          </ul>
          <div className="codeblock">{`CREATE USER marathon WITH PASSWORD '••••';
GRANT SELECT ON users TO marathon;      -- to walk rows
GRANT UPDATE ON users TO marathon;      -- to apply the change`}</div>
          <ul>
            <li><strong>Network:</strong> allow MARATHON's host/pod to reach the DB (VPC peering, security group, or same cluster).</li>
            <li><strong>Placeholders:</strong> the batch bounds are <span className="kbd">$1</span>/<span className="kbd">$2</span> on Postgres, two <span className="kbd">?</span> on MySQL.</li>
          </ul>

          <h2>Option B — HTTP callback to your service</h2>
          <p>
            When the logic belongs in your codebase (any language), MARATHON still <em>reads</em> each batch from the DB,
            then <strong>POSTs</strong> the rows to an endpoint you provide. Your service does the work and reports per-row results.
          </p>
          <div className="codeblock">{`→  POST https://your-service/marathon/apply
   { "run_id": 7, "rows": [ { "_row_key": "i:1001", "id": 1001, ... } ] }

←  200 OK
   { "results": [ { "row_key": "i:1001", "ok": true },
                  { "row_key": "i:1002", "ok": false, "error": "…" } ] }`}</div>
          <ul>
            <li>Rows returned <span className="kbd">ok:false</span> are <strong>quarantined</strong> (not retried inline) — the run keeps going.</li>
            <li>A non-2xx response or timeout fails the batch, so the run can back off and resume safely.</li>
            <li>You still provide a read DSN so MARATHON can page through the rows.</li>
          </ul>

          <h2>What MARATHON guarantees while connected</h2>
          <ul>
            <li><strong>Polite to production:</strong> a token-bucket rate limit (and adaptive throttle in fleet mode) keeps load bounded.</li>
            <li><strong>Crash-safe:</strong> every batch checkpoints — a killed run resumes from where it stopped, never from zero.</li>
            <li><strong>Auditable:</strong> every run and control action is recorded in an immutable log.</li>
            <li><strong>Access-controlled:</strong> set an API key (<span className="kbd">MARATHON_KEYS</span>) to require viewer/operator/admin roles.</li>
          </ul>

          <div style={{ marginTop: 22 }}>
            <button className="btn primary lg" onClick={onNew}>Create an operation →</button>
          </div>
        </div>
      </div>
    </>
  );
}
