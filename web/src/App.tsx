import { useEffect, useState } from "react";
import { Tasks } from "./pages/Tasks";
import { TaskWizard } from "./pages/TaskWizard";
import { RunLive } from "./pages/RunLive";
import { Setup } from "./pages/Setup";

type View =
  | { name: "tasks" }
  | { name: "new" }
  | { name: "run"; runId: number }
  | { name: "setup" };

type Theme = "light" | "dark";

function initialView(): View {
  const p = new URLSearchParams(location.search);
  const v = p.get("view");
  if (v === "setup") return { name: "setup" };
  if (v === "new") return { name: "new" };
  const r = p.get("run");
  return r ? { name: "run", runId: Number(r) } : { name: "tasks" };
}

export function App() {
  const [view, setView] = useState<View>(initialView);
  const [theme, setTheme] = useState<Theme>(() => {
    const p = new URLSearchParams(location.search).get("theme");
    return (p as Theme) || (localStorage.getItem("marathon-theme") as Theme) || "light";
  });

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("marathon-theme", theme);
  }, [theme]);

  const nav = (v: View) => setView(v);
  const isTasks = view.name === "tasks";

  return (
    <div className="app">
      <aside className="sidebar">
        <div className="brand" onClick={() => nav({ name: "tasks" })}>
          <div className="brand-logo">M</div>
          <div>
            <div className="brand-name">MARATHON</div>
            <div className="brand-sub">data ops</div>
          </div>
        </div>

        <div className="nav-cta" onClick={() => nav({ name: "new" })}>+ New operation</div>

        <div className={`nav-item ${isTasks ? "active" : ""}`} onClick={() => nav({ name: "tasks" })}>
          <span className="ico">▤</span> Tasks
        </div>
        <div className={`nav-item ${view.name === "setup" ? "active" : ""}`} onClick={() => nav({ name: "setup" })}>
          <span className="ico">⚙</span> Connect your system
        </div>

        <div className="nav-spacer" />

        <button
          className="theme-toggle"
          onClick={() => setTheme(theme === "light" ? "dark" : "light")}
          aria-label={`Switch to ${theme === "light" ? "dark" : "light"} mode`}
        >
          <span className={`tt-opt ${theme === "light" ? "on" : ""}`}>☀ Light</span>
          <span className={`tt-opt ${theme === "dark" ? "on" : ""}`}>☾ Dark</span>
        </button>

        <div className="nav-foot">Self-hosted · your data never leaves your network.</div>
      </aside>

      <main className="main">
        {view.name === "tasks" && <Tasks onOpenRun={(runId) => nav({ name: "run", runId })} onNew={() => nav({ name: "new" })} />}
        {view.name === "new" && <TaskWizard onCreated={() => nav({ name: "tasks" })} onOpenRun={(runId) => nav({ name: "run", runId })} onSetup={() => nav({ name: "setup" })} />}
        {view.name === "run" && <RunLive runId={view.runId} onBack={() => nav({ name: "tasks" })} />}
        {view.name === "setup" && <Setup onNew={() => nav({ name: "new" })} />}
      </main>
    </div>
  );
}
