#![deny(warnings)]
use std::net::SocketAddr;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let http_address: SocketAddr = std::env::var("ORBIT_API_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_owned())
        .parse()?;
    let grpc_address: SocketAddr = std::env::var("ORBIT_GRPC_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:9090".to_owned())
        .parse()?;
    let state_dir = std::env::var_os("ORBIT_RAFT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(".orbit-control-plane"));
    let state = orbit_api::ApiState::open(&state_dir)?;
    tokio::try_join!(
        async {
            orbit_api::serve(http_address).await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
        },
        orbit_api::serve_grpc(grpc_address, state),
    )?;
    Ok(())
}
