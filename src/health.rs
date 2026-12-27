//! Health checking utilities

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use crate::state::State;

/// Spawns a task to continuously monitor backends and update their health state accordingly.
pub fn start_monitoring_health(state: Arc<State>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        let mut seq = 0;
        loop {
            interval.tick().await;
            let be = &state.backends[seq];
            let health_url = format!("{}{}", be.url, be.health_endpoint);
            let current_healthy = ureq::get(&health_url).call().is_ok();
            let state_healthy = be.healthy.load(Ordering::Relaxed);
            if state_healthy != current_healthy {
                be.healthy.store(current_healthy, Ordering::Relaxed);
            }
            seq = (seq + 1) % state.backends.len();
        }
    });
}
