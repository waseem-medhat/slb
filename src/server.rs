//! Server logic

use std::sync::Arc;

use anyhow::{Context, anyhow};
use http::{Method, StatusCode};
use http_body_util::{BodyExt, Empty, Full, combinators::BoxBody};
use hyper::{
    Request, Response,
    body::{Body, Bytes, Incoming},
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
                    async move { handle(req, &state).await }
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
    req: Request<Incoming>,
    state: &Arc<State>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>, hyper::Error> {
    if let (&Method::GET, "/livez") = (req.method(), req.uri().path()) {
        return Ok(Response::new(full("ok")));
    }

    let Some(be_url) = state.get_next_backend_url() else {
        return Ok(resp_error(StatusCode::SERVICE_UNAVAILABLE));
    };

    let Ok(fw_req) = build_fw_req(req, be_url) else {
        return Ok(resp_error(StatusCode::INTERNAL_SERVER_ERROR));
    };

    println!("Forwarding request to {be_url}");
    match client::send_request(fw_req).await {
        Err(e) => {
            eprintln!("Error sending request: {e}");
            Ok(resp_error(StatusCode::INTERNAL_SERVER_ERROR))
        }
        Ok(res) => Ok(res.map(BodyExt::boxed)),
    }
}

fn full<T: Into<Bytes>>(chunk: T) -> BoxBody<Bytes, hyper::Error> {
    Full::new(chunk.into())
        .map_err(|never| match never {})
        .boxed()
}

fn resp_error(status: StatusCode) -> Response<BoxBody<Bytes, hyper::Error>> {
    let empty = Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed();
    let mut resp = Response::new(empty);
    *resp.status_mut() = status;
    resp
}

/// Builds the request to be forwarded to the backend from the given client
/// request
fn build_fw_req<B>(req: Request<B>, be_url: &str) -> anyhow::Result<Request<B>>
where
    B: Body,
{
    let uri: hyper::Uri = be_url.parse().context("couldn't parse uri")?;
    let authority = uri
        .authority()
        .ok_or(anyhow!("uri must contain authority"))?;

    hyper::Request::builder()
        .method(req.method())
        .uri(req.uri())
        .header(hyper::header::HOST, authority.to_string())
        .body(req.into_body())
        .context("couldn't build fowrad request")
}

#[cfg(test)]
mod test {
    use super::*;

    fn sample_request() -> Request<BoxBody<Bytes, hyper::Error>> {
        hyper::Request::builder()
            .method(http::Method::POST)
            .uri("/search?q=rust")
            .header(hyper::header::HOST, "example.com")
            .body(full("{}"))
            .unwrap()
    }

    #[test]
    fn fw_req_keeps_url() {
        let fw_req = build_fw_req(sample_request(), "localhost:8080").unwrap();
        assert_eq!(sample_request().uri(), fw_req.uri());
    }

    #[test]
    fn fw_req_keeps_method() {
        let fw_req = build_fw_req(sample_request(), "localhost:8080").unwrap();
        assert_eq!(sample_request().method(), fw_req.method());
    }

    #[tokio::test]
    async fn fw_req_keeps_body() {
        let fw_req = build_fw_req(sample_request(), "localhost:8080").unwrap();
        assert_eq!(
            sample_request()
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes(),
            fw_req.into_body().collect().await.unwrap().to_bytes(),
        );
    }

    #[test]
    fn fw_req_different_host() {
        let fw_req = build_fw_req(sample_request(), "localhost:8080").unwrap();
        assert_ne!(
            sample_request().headers().get("host").unwrap(),
            fw_req.headers().get("host").unwrap()
        );
    }
}
