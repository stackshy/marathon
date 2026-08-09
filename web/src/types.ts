export interface Connection {
  id: number;
  name: string;
  driver: string; // "postgres" | "mysql"
  created_at: string;
}

export interface Task {
  id: number;
  name: string;
  connection_id: number | null;
  target_driver: string; // "postgres" | "mysql"
  target_dsn: string;
  source_table: string;
  cursor_column: string;
  row_filter: string;
  batch_size: number;
  operation_type: string; // "sql" | "http"
  operation_sql: string;
  operation_url: string;
  rate_per_sec: number;
  adaptive: boolean;
  schedule_seconds: number;
  created_at: string;
}

export type RunState =
  | "queued"
  | "running"
  | "paused"
  | "succeeded"
  | "failed"
  | "killed";

export interface Run {
  id: number;
  task_id: number;
  state: RunState;
  rows_total: number;
  rows_processed: number;
  rows_affected: number;
  last_cursor: string;
  error?: string;
  percent: number;
  started_at: string;
  finished_at?: string;
}

export interface Progress {
  run_id: number;
  state: RunState;
  rows_processed: number;
  rows_affected: number;
  rows_total: number;
  percent: number;
  batch_rows: number;
  cursor: string;
}

export interface DryRunReport {
  planned_rows: number;
  sample_count: number;
  samples: {
    row_key: string;
    before: Record<string, unknown>;
    after: Record<string, unknown>;
  }[];
}

export interface QuarantinedRow {
  id: number;
  run_id: number;
  row_key: string;
  error: string;
  retry_state: string;
  created_at: string;
}

export interface RunEvent {
  id: number;
  run_id: number;
  actor: string;
  event: string;
  detail?: string;
  created_at: string;
}
