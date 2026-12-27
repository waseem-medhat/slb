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
        loop {
            interval.tick().await;
            state.backends.iter().for_each(|be| {
                let current_healthy = ureq::get(&be.health_url()).call().is_ok();
                let state_healthy = be.healthy.load(Ordering::Relaxed);
                if state_healthy != current_healthy {
                    be.healthy.store(current_healthy, Ordering::Relaxed);
                }
            });
        }
    });
}
