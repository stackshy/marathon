import type {
  Connection,
  DryRunReport,
  QuarantinedRow,
  Run,
  RunEvent,
  Task,
} from "./types";

// GoFr wraps successful responses as { data: ... } and errors as { error: ... }.
async function call<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...init,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    const msg =
      body?.error?.message || body?.error || res.statusText || "request failed";
    throw new Error(typeof msg === "string" ? msg : JSON.stringify(msg));
  }
  return body.data as T;
}

export const api = {
  listTasks: () => call<Task[]>("/tasks"),
  getTask: (id: number) => call<Task>(`/tasks/${id}`),
  createTask: (t: Partial<Task>) =>
    call<Task>("/tasks", { method: "POST", body: JSON.stringify(t) }),
  dryRun: (id: number) =>
    call<DryRunReport>(`/tasks/${id}/dry-run`, { method: "POST" }),

  startRun: (taskId: number) =>
    call<Run>(`/tasks/${taskId}/runs`, { method: "POST" }),
  listRuns: (taskId: number) => call<Run[]>(`/tasks/${taskId}/runs`),
  getRun: (id: number) => call<Run>(`/runs/${id}`),
  control: (id: number, action: "pause" | "resume" | "kill") =>
    call<Run>(`/runs/${id}`, {
      method: "PATCH",
      body: JSON.stringify({ action }),
    }),
  setSpeed: (id: number, rate: number) =>
    call<Run>(`/runs/${id}`, {
      method: "PATCH",
      body: JSON.stringify({ action: "speed", rate }),
    }),
  events: (id: number) => call<RunEvent[]>(`/runs/${id}/events`),
  quarantine: (id: number) =>
    call<QuarantinedRow[]>(`/runs/${id}/quarantine`),
  retryQuarantine: (id: number) =>
    call<{ attempted: number; resolved: number; still_bad: number }>(
      `/runs/${id}/quarantine/retry`,
      { method: "POST" }
    ),

  listConnections: () => call<Connection[]>("/connections"),
  createConnection: (c: { name: string; driver: string; dsn: string }) =>
    call<Connection>("/connections", { method: "POST", body: JSON.stringify(c) }),
  deleteConnection: (id: number) =>
    call<{ deleted: boolean }>(`/connections/${id}`, { method: "DELETE" }),
  testConnection: (id: number) =>
    call<{ ok: boolean; error?: string }>(`/connections/${id}/test`, { method: "POST" }),
  testDraftConnection: (c: { driver: string; dsn: string }) =>
    call<{ ok: boolean; error?: string }>("/connections/test", {
      method: "POST",
      body: JSON.stringify(c),
    }),
};

// liveSocket opens the progress websocket and performs the {run_id} handshake.
export function liveSocket(
  runId: number,
  onMessage: (p: import("./types").Progress) => void
): WebSocket {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/runs/${runId}/live`);
  ws.onopen = () => ws.send(JSON.stringify({ run_id: runId }));
  ws.onmessage = (ev) => {
    try {
      const p = JSON.parse(ev.data);
      // The server can emit a `null` frame (e.g. an empty handshake result);
      // only forward well-formed progress objects.
      if (p && typeof p === "object" && "run_id" in p) {
        onMessage(p as import("./types").Progress);
      }
    } catch {
      /* ignore malformed frame */
    }
  };
  return ws;
}
