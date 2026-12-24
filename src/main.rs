//! Coding Challenges - Load Balancer
//!
//! - Challenge: <https://codingchallenges.fyi/challenges/challenge-load-balancer/>
//! - Status: **meets requirements**

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    response::Response,
    routing::any,
};
use http::StatusCode;
use tokio::net::TcpListener;

const TEST_BE_URLS: [&str; 3] = [
    "http://localhost:8080",
    "http://localhost:8081",
    "http://localhost:8082",
];

struct AppState {
    req_agent: ureq::Agent,
    backends: Vec<Backend>,
    seq: Arc<Mutex<usize>>,
}

struct Backend {
    url: String,
    health_endpoint: String,
    healthy: Arc<Mutex<bool>>,
}

impl AppState {
    fn get_next_backend(&self) -> Option<&str> {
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

#[tokio::main]
async fn main() {
    let state = init_app_state();
    let state_clone = state.clone();

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        let mut seq = 0;
        loop {
            interval.tick().await;
            let be = &state_clone.backends[seq];
            let health_url = format!("{}{}", be.url, be.health_endpoint);
            let current_healthy = check_health(&health_url);
            let mut healthy_guard = be.healthy.lock().unwrap();
            if current_healthy != *healthy_guard {
                *healthy_guard = current_healthy;
            }
            seq = (seq + 1) % state_clone.backends.len();
        }
    });

    let app = Router::new()
        .route("/", any(handle_forward))
        .with_state(state);

    println!("LB listening on port 80");
    let listener = TcpListener::bind("0.0.0.0:80").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn handle_forward(
    State(state): State<Arc<AppState>>,
    req: Request,
) -> Result<Response, StatusCode> {
    let be_uri = state
        .get_next_backend()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    println!("Forwarding request to {be_uri}");

    let fw_req = http::Request::builder()
        .method(req.method())
        .uri(be_uri)
        .body(())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (parts, mut body) = state
        .req_agent
        .run(fw_req)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .into_parts();

    let body_bytes = body.read_to_vec().unwrap();
    let mut resp = Response::new(Body::from(body_bytes));
    *resp.status_mut() = parts.status;
    *resp.headers_mut() = parts.headers;

    Ok(resp)
}

fn check_health(url: &str) -> bool {
    ureq::get(url).call().is_ok()
}

fn init_app_state() -> Arc<AppState> {
    let req_agent_config = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(5)))
        .build();

    // TODO: replace with configurable BEs
    let backends: Vec<Backend> = TEST_BE_URLS
        .iter()
        .map(|u| Backend {
            url: String::from(*u),
            health_endpoint: String::from("/"),
            healthy: Arc::new(Mutex::new(check_health(u))),
        })
        .collect();

    Arc::new(AppState {
        req_agent: req_agent_config.into(),
        seq: Arc::new(Mutex::new(0)),
        backends,
    })
}
