//! `slb` shared state

use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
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
    pub healthy: AtomicBool,
}

/// `slb` shared state
pub struct State {
    /// Request agent that is used as a client for backends
    pub req_agent: ureq::Agent,

    /// Backends to forward requests to
    pub backends: Vec<Backend>,

    /// Sequence number used in round-robin
    pub seq: AtomicUsize,
}

impl State {
    /// Initializes a state struct based on the given config
    #[must_use]
    pub fn new(config: &Config) -> Self {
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
                    healthy: AtomicBool::new(healthy),
                }
            })
            .collect();

        Self {
            req_agent: req_agent_config.into(),
            seq: AtomicUsize::new(0),
            backends,
        }
    }

    /// Picks the next backend to forward to
    ///
    /// Advances the round-robin sequence every time it's called, and returns `None` if all backends
    /// are unhealthy.
    #[must_use]
    pub fn get_next_backend(&self) -> Option<&str> {
        let seq = self.seq.load(Ordering::Relaxed);

        (0..self.backends.len()).find_map(|i| {
            let be_seq = (seq + i + 1) % self.backends.len();
            let be = &self.backends[be_seq];
            if be.healthy.load(Ordering::Relaxed) {
                self.seq.store(be_seq, Ordering::Relaxed);
                Some(be.url.as_str())
            } else {
                None
            }
        })
    }
}
