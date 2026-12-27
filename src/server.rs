//! Server logic

use std::sync::Arc;

use anyhow::Context;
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

use crate::state::State;

/// Server side of the load balancer
pub struct Server {
    /// Server state
    pub state: Arc<State>,

    listener: TcpListener,
}

impl Server {
    /// Creates a new server
    ///
    /// # Errors
    ///
    /// - TCP listener binding errors
    pub async fn new(port: u16, state: State) -> anyhow::Result<Self> {
        let listener = TcpListener::bind(("0.0.0.0", port))
            .await
            .context("couldn't create tcp listener")?;
        Ok(Self {
            listener,
            state: Arc::new(state),
        })
    }

    /// Starts handling requests
    pub async fn serve(&self) {
        loop {
            let stream = match self.listener.accept().await {
                Ok((stream, _)) => stream,
                Err(e) => {
                    eprintln!("Error accepting connection: {e:?}");
                    continue;
                }
            };

            let io = TokioIo::new(stream);
            let state = self.state.clone();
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
}

fn handle(req: &Request<Incoming>, state: &Arc<State>) -> Response<BoxBody<Bytes, hyper::Error>> {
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
    state: &Arc<State>,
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
