//! `slb` shared state

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::config::Config;

/// A backend that `slb` forwards requests to
pub struct Backend {
    /// Backend URL
    pub url: String,

    /// Backend's health check endpoint
    pub health_endpoint: String,

    /// Current health status of the backend
    pub healthy: Arc<Mutex<bool>>,
}

/// `slb` shared state
pub struct State {
    /// Request agent that is used as a client for backends
    pub req_agent: ureq::Agent,

    /// Backends to forward requests to
    pub backends: Vec<Backend>,

    /// Sequence number used in round-robin
    pub seq: Arc<Mutex<usize>>,
}

impl State {
    /// Initialize a state struct based on the given config
    #[must_use]
    pub fn new(config: &Config) -> Arc<State> {
        let req_agent_config = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(5)))
            .build();

        let backends: Vec<Backend> = config
            .backends
            .iter()
            .map(|be| {
                let health_url = format!("{}{}", be.url, be.health_endpoint);
                let healthy = ureq::get(&health_url).call().is_ok();
                Backend {
                    url: String::from(&be.url),
                    health_endpoint: String::from("/"),
                    healthy: Arc::new(Mutex::new(healthy)),
                }
            })
            .collect();

        Arc::new(State {
            req_agent: req_agent_config.into(),
            seq: Arc::new(Mutex::new(0)),
            backends,
        })
    }

    /// Picks the next backend to forward to
    ///
    /// Advances the round-robin sequence every time it's called, and returns `None` if all backends
    /// are unhealthy.
    ///
    /// # Panics
    ///
    /// The method `unwraps` the `MutexGuard`s on state (TODO: handle this better)
    #[must_use]
    pub fn get_next_backend(&self) -> Option<&str> {
        let mut seq_guard = self.seq.lock().unwrap();
        let mut seq = *seq_guard;

        for _ in 0..self.backends.len() {
            let be = &self.backends[seq];
            let healthy_guard = be.healthy.lock().unwrap();
            seq = (seq + 1) % self.backends.len();
            if *healthy_guard {
                *seq_guard = seq;
                return Some(&be.url);
            }
        }

        None
    }
}
