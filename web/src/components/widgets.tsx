import type { RunState } from "../types";

export function fmt(n: number): string {
  if (n < 0) return "—";
  return n.toLocaleString();
}

export function Badge({ state }: { state: RunState }) {
  return (
    <span className={`badge ${state}`}>
      <span className="dot" />
      {state}
    </span>
  );
}

// AreaChart: a throughput trace with a faint grid, an accent area fill, and an
// emphasized endpoint marking the current value — data viz given real care.
export function AreaChart({ data, height = 110 }: { data: number[]; height?: number }) {
  const W = 600;
  const H = height;
  const pad = 6;

  if (data.length < 2) {
    return (
      <svg className="chart" viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" style={{ height }}>
        <line className="grid" x1="0" y1={H - pad} x2={W} y2={H - pad} />
      </svg>
    );
  }

  const max = Math.max(...data, 1);
  const step = W / (data.length - 1);
  const y = (v: number) => H - pad - (v / max) * (H - pad * 2);
  const pts = data.map((v, i) => [i * step, y(v)] as const);
  const line = pts.map(([x, yy], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${yy.toFixed(1)}`).join(" ");
  const area = `${line} L${W},${H} L0,${H} Z`;
  const [ex, ey] = pts[pts.length - 1];

  return (
    <svg className="chart" viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" style={{ height }}>
      <defs>
        <linearGradient id="areaFill" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor="currentColor" stopOpacity="0.14" />
          <stop offset="100%" stopColor="currentColor" stopOpacity="0" />
        </linearGradient>
      </defs>
      {[0.33, 0.66].map((g) => (
        <line key={g} className="grid" x1="0" y1={(H * g).toFixed(1)} x2={W} y2={(H * g).toFixed(1)} />
      ))}
      <path d={area} fill="url(#areaFill)" />
      <path d={line} fill="none" stroke="currentColor" strokeWidth="2" strokeLinejoin="round" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
      <circle cx={ex} cy={ey} r="3.5" fill="currentColor" vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

export function timeAgo(iso: string): string {
  const t = new Date(iso).getTime();
  if (isNaN(t)) return "";
  const s = Math.max(0, Math.floor((Date.now() - t) / 1000));
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`;
  return `${Math.floor(s / 86400)}d ago`;
}
