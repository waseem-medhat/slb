//! Main entry point for `slb`

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use http::{Method, StatusCode};
use http_body_util::{BodyExt, Empty, Full, combinators::BoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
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
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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

    println!("LB listening on port 3000");
    let listener = TcpListener::bind("0.0.0.0:3000").await.unwrap();

    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let state = state.clone();

        tokio::task::spawn(async move {
            let service = service_fn(move |req| {
                let state = state.clone();
                async move { Ok::<_, hyper::Error>(handle(&req, &state)) }
            });
            let conn = http1::Builder::new().serve_connection(io, service).await;
            if let Err(e) = conn {
                eprintln!("Error serving connection: {e:?}");
            }
        });
    }
}

fn handle(
    req: &Request<Incoming>,
    state: &Arc<AppState>,
) -> Response<BoxBody<Bytes, hyper::Error>> {
    if let (&Method::GET, "/livez") = (req.method(), req.uri().path()) {
        return Response::new(full("ok"));
    }

    match forward(req, state) {
        Ok(resp) => resp,
        Err(status) => resp_error(status),
    }
}

fn forward(
    req: &Request<Incoming>,
    state: &Arc<AppState>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>, StatusCode> {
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
    let mut resp = Response::new(full(body_bytes));
    *resp.status_mut() = parts.status;
    *resp.headers_mut() = parts.headers;

    Ok(resp)
}

fn full<T: Into<Bytes>>(chunk: T) -> BoxBody<Bytes, hyper::Error> {
    Full::new(chunk.into())
        .map_err(|never| match never {})
        .boxed()
}

fn empty() -> BoxBody<Bytes, hyper::Error> {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

fn resp_error(status: StatusCode) -> Response<BoxBody<Bytes, hyper::Error>> {
    let mut resp = Response::new(empty());
    *resp.status_mut() = status;
    resp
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
