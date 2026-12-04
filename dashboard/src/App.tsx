import { useEffect, useMemo, useState } from "react";

type NodeState = {
  id: string;
  region: string;
  health: "healthy" | "degraded";
  cpu: number;
  memory: number;
  disk: number;
  rtt: number;
  workloads: number;
};

type TelemetryEvent = { type?: string; cluster_state?: string; timestamp_unix_ms?: number };

const initialNodes: NodeState[] = [
  { id: "orbit-a", region: "zone-east", health: "healthy", cpu: 38, memory: 54, disk: 31, rtt: 4.2, workloads: 3 },
  { id: "orbit-b", region: "zone-east", health: "healthy", cpu: 62, memory: 48, disk: 43, rtt: 6.8, workloads: 4 },
  { id: "orbit-c", region: "zone-west", health: "degraded", cpu: 81, memory: 77, disk: 58, rtt: 18.4, workloads: 2 },
];

function Meter({ value, label }: { value: number; label: string }) {
  return (
    <div className="meter-block">
      <div className="meter-label"><span>{label}</span><strong>{value}%</strong></div>
      <div className="meter-track"><span style={{ width: `${Math.min(100, Math.max(0, value))}%` }} /></div>
    </div>
  );
}

export default function App() {
  const [nodes] = useState<NodeState[]>(initialNodes);
  const [connection, setConnection] = useState("connecting");
  const [lastSeen, setLastSeen] = useState<number | null>(null);
  const [events, setEvents] = useState<string[]>(["Dashboard loaded with sample topology."]);

  useEffect(() => {
    const endpoint = import.meta.env.VITE_ORBIT_WS_URL ?? "ws://localhost:8080/ws";
    let socket: WebSocket | undefined;
    let retry: number | undefined;
    let disposed = false;

    const connect = () => {
      if (disposed) return;
      socket = new WebSocket(endpoint);
      socket.onopen = () => {
        setConnection("connected");
        setEvents((current) => ["WebSocket connected to API heartbeat endpoint.", ...current].slice(0, 8));
      };
      socket.onmessage = (message: MessageEvent<string>) => {
        try {
          const payload = JSON.parse(message.data) as TelemetryEvent;
          setLastSeen(payload.timestamp_unix_ms ?? Date.now());
          setConnection(payload.cluster_state === "not-connected" ? "api-only" : "connected");
        } catch {
          setEvents((current) => ["Ignored malformed telemetry frame.", ...current].slice(0, 8));
        }
      };
      socket.onerror = () => setConnection("unavailable");
      socket.onclose = () => {
        setConnection("offline");
        if (!disposed) retry = window.setTimeout(connect, 2500);
      };
    };

    connect();
    return () => {
      disposed = true;
      if (retry !== undefined) window.clearTimeout(retry);
      socket?.close();
    };
  }, []);

  const healthyCount = useMemo(() => nodes.filter((node) => node.health === "healthy").length, [nodes]);

  return (
    <main className="shell">
      <header className="topbar">
        <div className="brand"><div className="brand-mark">O</div><div><span className="eyebrow">DISTRIBUTED SYSTEMS</span><h1>ORBIT <span>CONTROL PLANE</span></h1></div></div>
        <div className="topbar-right"><span className={`connection-dot ${connection}`} /><span>{connection.toUpperCase()}</span><span className="env-tag">LAB CLUSTER</span></div>
      </header>

      <section className="hero">
        <div><p className="eyebrow">CLUSTER OVERVIEW / REGION GLOBAL</p><h2>Infrastructure, <em>in orbit.</em></h2><p className="muted">A live operations surface for node health, workload placement and control-plane telemetry.</p></div>
        <div className="hero-stat"><strong>{healthyCount}<span> / {nodes.length}</span></strong><small>HEALTHY NODES</small></div>
      </section>

      <section className="summary-grid">
        <article className="summary-card"><span className="card-label">SCHEDULER</span><strong>SPREAD</strong><small>Placement policy</small></article>
        <article className="summary-card"><span className="card-label">ACTIVE WORKLOADS</span><strong>09</strong><small>Across 3 nodes · sample data</small></article>
        <article className="summary-card"><span className="card-label">RAFT LEADER</span><strong className="accent">orbit-a</strong><small>Illustrative state · not connected</small></article>
        <article className="summary-card"><span className="card-label">LAST API FRAME</span><strong>{lastSeen ? new Date(lastSeen).toLocaleTimeString() : "—"}</strong><small>Heartbeat channel</small></article>
      </section>

      <section className="section-heading"><div><p className="eyebrow">TOPOLOGY</p><h3>Cluster nodes</h3></div><span className="section-note">DEMO SNAPSHOT · NOT LIVE NODE TELEMETRY</span></section>
      <section className="node-grid">
        {nodes.map((node) => (
          <article className="node-card" key={node.id}>
            <div className="node-head"><div className="node-icon">⌘</div><div className="node-name"><strong>{node.id}</strong><small>{node.region}</small></div><span className={`health-pill ${node.health}`}>{node.health}</span></div>
            <div className="node-stats"><div><strong>{node.workloads}</strong><small>WORKLOADS</small></div><div><strong>{node.rtt.toFixed(1)}<small> ms</small></strong><small>NETWORK RTT</small></div></div>
            <Meter label="CPU" value={node.cpu} /><Meter label="MEMORY" value={node.memory} /><Meter label="DISK" value={node.disk} />
          </article>
        ))}
      </section>

      <section className="bottom-grid">
        <article className="panel">
          <div className="section-heading compact"><div><p className="eyebrow">OPERATIONS</p><h3>Recent events</h3></div><span className="tiny-live">STREAM STATUS</span></div>
          <div className="event-list">{events.map((event, index) => <div className="event-row" key={`${event}-${index}`}><span className="event-dot" /><span>{event}</span></div>)}</div>
        </article>
        <article className="panel recovery-panel">
          <p className="eyebrow">RESILIENCE</p><h3>Recovery workflow</h3>
          <div className="timeline"><div className="timeline-step done"><i>01</i><span><strong>Failure detected</strong><small>Heartbeat deadline exceeded</small></span></div><div className="timeline-step"><i>02</i><span><strong>Fence stale agent</strong><small>Require a newer committed token</small></span></div><div className="timeline-step"><i>03</i><span><strong>Reconcile replicas</strong><small>Schedule onto eligible nodes</small></span></div><div className="timeline-step"><i>04</i><span><strong>Restore service routing</strong><small>Verify health before traffic shift</small></span></div></div>
        </article>
      </section>
      <footer><span>ORBIT / EXPERIMENTAL BUILD</span><span>SECURITY AND DISTRIBUTED-SAFETY GATES NOT YET CERTIFIED</span></footer>
    </main>
  );
}
