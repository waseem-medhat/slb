//! Health checking utilities

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::Context;
use http::StatusCode;

use crate::{client, state::State};

/// Spawns a task to continuously monitor backends and update their health state accordingly.
pub fn start_monitoring_health(state: Arc<State>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            for be in &state.backends {
                let health_url = be.health_url();
                match check_health(&health_url).await {
                    Ok(current_healthy) => {
                        let state_healthy = be.healthy.load(Ordering::Relaxed);
                        if state_healthy != current_healthy {
                            be.healthy.store(current_healthy, Ordering::Relaxed);
                        }
                    }
                    Err(e) => {
                        eprintln!("Error checking health for {health_url}: {e}");
                    }
                }
            }
        }
    });
}

async fn check_health(url: &str) -> anyhow::Result<bool> {
    let health_req = client::get_req_from_url(url).context("malformed health url")?;
    let res = client::send_request(health_req).await?;
    Ok(res.status() == StatusCode::OK)
}
