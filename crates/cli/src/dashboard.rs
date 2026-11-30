//! `raft-kv dashboard`: a page that shows a cluster's state live.
//!
//! The page polls `/api/status`, which asks every node for its status over
//! gRPC, twice a second. It shows each node's role, term and log progress,
//! and keeps a timeline of leader changes, new terms and nodes that stop or
//! start answering.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use raft_core::Role;
use server::http::{self, HttpResponse};
use tokio::net::TcpListener;
use transport::KvClient;

const PAGE: &str = include_str!("dashboard.html");

/// Serves the dashboard for the nodes at `addresses` until interrupted.
pub(crate) async fn serve(
    listen: SocketAddr,
    addresses: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(listen).await?;
    println!("dashboard: http://{}", listener.local_addr()?);
    let addresses = Arc::new(addresses);
    tokio::select! {
        () = http::serve(listener, move |path: String| {
            let addresses = Arc::clone(&addresses);
            async move {
                match path.as_str() {
                    "/" => HttpResponse::ok("text/html; charset=utf-8", PAGE.to_owned()),
                    "/api/status" => {
                        HttpResponse::ok("application/json", status_json(&addresses).await)
                    }
                    _ => HttpResponse::not_found(),
                }
            }
        }) => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}

/// Every node's status as a JSON array, asked in parallel.
pub(crate) async fn status_json(addresses: &[String]) -> String {
    let queries = addresses.iter().cloned().map(|address| async move {
        let status = tokio::time::timeout(Duration::from_millis(400), async {
            let mut client = KvClient::connect(&format!("http://{address}")).await.ok()?;
            client.status().await.ok()
        })
        .await
        .ok()
        .flatten();
        match status {
            Some(s) => serde_json::json!({
                "address": address,
                "reachable": true,
                "id": s.id.0,
                "role": match s.role {
                    Role::Follower => "follower",
                    Role::Candidate => "candidate",
                    Role::Leader => "leader",
                },
                "term": s.term.0,
                "leader": s.leader.map(|l| l.0),
                "commit": s.commit_index.0,
                "applied": s.last_applied.0,
                "last": s.last_log_index.0,
            }),
            None => serde_json::json!({ "address": address, "reachable": false }),
        }
    });
    let nodes: Vec<serde_json::Value> = join_all(queries).await;
    serde_json::Value::Array(nodes).to_string()
}

/// Runs futures concurrently and collects their results in order.
async fn join_all<F>(futures: impl Iterator<Item = F>) -> Vec<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handles: Vec<_> = futures.map(tokio::spawn).collect();
    let mut results = Vec::new();
    for handle in handles {
        results.push(handle.await.expect("a status query panicked"));
    }
    results
}
