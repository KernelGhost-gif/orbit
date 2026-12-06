#![deny(warnings)]
pub mod proto {
    tonic::include_proto!("orbit.v1");
}
pub mod grpc;
pub use grpc::{serve_agent_grpc, serve_grpc, AgentRpc, ApiState, ConsensusRpc, ControlPlaneRpc, DeploymentRpc, TelemetryRpc};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::header::CONTENT_TYPE;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;

async fn health() -> &'static str { "ok\n" }

async fn metrics() -> impl IntoResponse {
    (StatusCode::OK, [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], "orbit_api_up 1\n")
}

async fn websocket(upgrade: WebSocketUpgrade) -> impl IntoResponse {
    upgrade.on_upgrade(stream_telemetry)
}

async fn stream_telemetry(mut socket: WebSocket) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let event = serde_json::json!({
            "type": "api-heartbeat",
            "timestamp_unix_ms": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| duration.as_millis().min(u64::MAX as u128) as u64),
            "cluster_state": "not-connected"
        });
        if socket.send(Message::Text(event.to_string().into())).await.is_err() { break; }
    }
}

pub async fn serve(address: SocketAddr) -> std::io::Result<()> {
    let app = Router::new()
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .route("/ws", get(websocket));
    let listener = TcpListener::bind(address).await?;
    axum::serve(listener, app).await
}
