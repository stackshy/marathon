import { Component, type ReactNode } from "react";

// Keeps a render error from white-screening the whole app; shows what broke.
export class ErrorBoundary extends Component<{ children: ReactNode }, { error: Error | null }> {
  state: { error: Error | null } = { error: null };

  static getDerivedStateFromError(error: Error) {
    return { error };
  }

  componentDidCatch(error: Error) {
    // eslint-disable-next-line no-console
    console.error("Dashboard crashed:", error);
  }

  render() {
    if (this.state.error) {
      return (
        <div style={{ padding: 40, fontFamily: "ui-monospace, monospace", color: "#c23548" }}>
          <h2 style={{ margin: "0 0 8px" }}>Something broke rendering this view.</h2>
          <div style={{ color: "#4c576a", marginBottom: 16 }}>
            <button onClick={() => this.setState({ error: null })} style={{ padding: "6px 12px", cursor: "pointer" }}>
              Dismiss
            </button>
          </div>
          <pre style={{ whiteSpace: "pre-wrap", fontSize: 12, color: "#161a22" }}>
            {this.state.error.message}
            {"\n\n"}
            {this.state.error.stack}
          </pre>
        </div>
      );
    }
    return this.props.children;
  }
}
