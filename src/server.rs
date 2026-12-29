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

use crate::{client, state::State};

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
                    async move { Ok::<_, hyper::Error>(handle(&req, &state).await) }
                });
                let conn = http1::Builder::new().serve_connection(io, service).await;
                if let Err(e) = conn {
                    eprintln!("Error serving connection: {e:?}");
                }
            });
        }
    }
}

async fn handle(
    req: &Request<Incoming>,
    state: &Arc<State>,
) -> Response<BoxBody<Bytes, hyper::Error>> {
    if let (&Method::GET, "/livez") = (req.method(), req.uri().path()) {
        return Response::new(full("ok"));
    }

    match forward(req, state).await {
        Ok(resp) => resp,
        Err(status) => resp_error(status),
    }
}

async fn forward(
    req: &Request<Incoming>,
    state: &Arc<State>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>, StatusCode> {
    let be_uri: hyper::Uri = state
        .get_next_backend()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?
        .parse()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let authority = be_uri
        .authority()
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    let fw_req = hyper::Request::builder()
        .method(req.method())
        .uri(req.uri())
        .header(hyper::header::HOST, authority.to_string())
        .body(req.body())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    println!("Forwarding request to {be_uri}");
    let res = client::send_request(&fw_req).await.map_err(|e| {
        eprintln!("Error sending request: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    Ok(Response::new(full(res)))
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
