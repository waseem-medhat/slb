//! `slb` shared state

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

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

impl Backend {
    /// Returns the full URL for the backend's health endpoint
    pub fn health_url(&self) -> String {
        format!("{}{}", self.url, self.health_endpoint)
    }
}

/// `slb` shared state
pub struct State {
    /// Backends to forward requests to
    pub backends: Vec<Backend>,

    /// Sequence number used in round-robin
    pub seq: AtomicUsize,
}

impl State {
    /// Initializes a state struct based on the given config
    #[must_use]
    pub fn new(config: &Config) -> Self {
        let backends: Vec<Backend> = config
            .backends
            .iter()
            .map(|be| Backend {
                url: String::from(&be.url),
                health_endpoint: String::from("/"),
                healthy: AtomicBool::new(false),
            })
            .collect();

        Self {
            seq: AtomicUsize::new(0),
            backends,
        }
    }

    /// Picks the next backend to forward to
    ///
    /// Advances the round-robin sequence every time it's called, and returns `None` if all backends
    /// are unhealthy.
    #[must_use]
    pub fn get_next_backend_url(&self) -> Option<&str> {
        let mut next_be_url = None;

        let _ = self
            .seq
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |seq| {
                match self.first_healthy_idx(seq) {
                    None => None,
                    Some(be_seq) => {
                        next_be_url = Some(self.backends[be_seq].url.as_str());
                        Some((be_seq + 1) % self.backends.len())
                    }
                }
            });

        next_be_url
    }

    /// Finds the index of the first healthy backend starting from `seq`
    fn first_healthy_idx(&self, seq: usize) -> Option<usize> {
        (0..self.backends.len()).find_map(|i| {
            let be_seq = (seq + i) % self.backends.len();
            let be = &self.backends[be_seq];
            if be.healthy.load(Ordering::Relaxed) {
                Some(be_seq)
            } else {
                None
            }
        })
    }
}

#[cfg(test)]
mod test {
    use std::{collections::HashMap, sync::Arc};

    use super::*;

    fn sample_state() -> State {
        State {
            backends: vec![
                Backend {
                    url: String::from("http://localhost:8001"),
                    healthy: AtomicBool::new(true),
                    health_endpoint: String::from("/healthz"),
                },
                Backend {
                    url: String::from("http://localhost:8002"),
                    healthy: AtomicBool::new(true),
                    health_endpoint: String::from("/healthz"),
                },
                Backend {
                    url: String::from("http://localhost:8003"),
                    healthy: AtomicBool::new(false),
                    health_endpoint: String::from("/healthz"),
                },
                Backend {
                    url: String::from("http://localhost:8004"),
                    healthy: AtomicBool::new(true),
                    health_endpoint: String::from("/healthz"),
                },
            ],
            seq: AtomicUsize::new(0),
        }
    }

    fn sample_state_unhealthy() -> State {
        State {
            backends: vec![
                Backend {
                    url: String::from("http://localhost:8001"),
                    healthy: AtomicBool::new(false),
                    health_endpoint: String::from("/healthz"),
                },
                Backend {
                    url: String::from("http://localhost:8002"),
                    healthy: AtomicBool::new(false),
                    health_endpoint: String::from("/healthz"),
                },
            ],
            seq: AtomicUsize::new(0),
        }
    }

    #[test]
    fn next_is_none_if_all_unhealthy() {
        let state = sample_state_unhealthy();
        assert!(state.get_next_backend_url().is_none());
    }

    #[test]
    fn round_robin_sequence() {
        let state = sample_state();

        let next_url = state.get_next_backend_url();
        assert_eq!(next_url.unwrap(), "http://localhost:8001");

        let next_url = state.get_next_backend_url();
        assert_eq!(next_url.unwrap(), "http://localhost:8002");

        let next_url = state.get_next_backend_url();
        assert_eq!(next_url.unwrap(), "http://localhost:8004");

        let next_url = state.get_next_backend_url();
        assert_eq!(next_url.unwrap(), "http://localhost:8001");
    }

    #[tokio::test]
    async fn concurrent_round_robin() {
        let state = Arc::new(sample_state());

        // 30 tasks, each containing 1000 URLs
        let tasks: Vec<_> = (0..30)
            .map(|_| {
                let state = state.clone();
                tokio::spawn(async move {
                    (0..1000)
                        .map(|_| state.get_next_backend_url().map(String::from))
                        .collect::<Vec<_>>()
                })
            })
            .collect();

        let mut counts = HashMap::from([
            (String::from("http://localhost:8001"), 0),
            (String::from("http://localhost:8002"), 0),
            (String::from("http://localhost:8004"), 0),
        ]);

        for task in tasks {
            for url in task.await.unwrap() {
                let url = url.unwrap();
                let count = counts.entry(url).or_default();
                *count += 1;
            }
        }

        assert_eq!(
            counts,
            HashMap::from([
                (String::from("http://localhost:8001"), 10000),
                (String::from("http://localhost:8002"), 10000),
                (String::from("http://localhost:8004"), 10000),
            ])
        );
    }

    #[test]
    fn first_healthy() {
        let state = sample_state();
        assert_eq!(state.first_healthy_idx(0), Some(0));
    }

    #[test]
    fn first_healthy_after_unhealthy() {
        let state = sample_state();
        assert_eq!(state.first_healthy_idx(2), Some(3));
    }

    #[test]
    fn first_healthy_wraps_around() {
        let mut state = sample_state();
        // remove the last one so that it's: healthy, healthy, unhealthy
        state.backends.remove(3);
        assert_eq!(state.first_healthy_idx(2), Some(0));
    }
}
