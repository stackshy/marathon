import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In dev the dashboard runs on :5173 and proxies API + websocket traffic to the
// control plane on :8000. In production it is built under the "/app/" base so it
// can be served directly by the Go binary at http://<host>/app/ — a true
// single-deploy. API calls stay root-relative (/tasks, /runs) so they hit the
// backend same-origin either way.
export default defineConfig(({ mode }) => ({
  base: mode === "production" ? "/app/" : "/",
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/tasks": { target: "http://localhost:8000", changeOrigin: true },
      "/runs": { target: "http://localhost:8000", changeOrigin: true, ws: true },
    },
  },
}));
