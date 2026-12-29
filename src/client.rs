//! Client logic

use anyhow::{Context, anyhow};
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper::body::{Bytes, Incoming};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

/// Sends a request to the given URL
///
/// # Errors
///
/// - Malformed URL
/// - TCP connection issues
/// - Streaming issues
pub async fn send_request(req: &hyper::Request<&Incoming>) -> anyhow::Result<Vec<u8>> {
    let url: hyper::Uri = req
        .headers()
        .get("host")
        .ok_or(anyhow!("url must have host"))?
        .to_str()
        .map_err(|_| anyhow!("couldn't convert host header value to str"))?
        .parse()
        .context("couldn't parse url")?;

    let host = url.host().ok_or(anyhow!("url must have host"))?;
    let port = url.port_u16().unwrap_or(80);

    let stream = TcpStream::connect(format!("{host}:{port}"))
        .await
        .context("stream connect error")?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::task::spawn(async move {
        if let Err(e) = conn.await {
            println!("Connection failed: {e:?}");
        }
    });

    let req = Request::builder()
        .uri(req.uri())
        .header(hyper::header::HOST, host)
        // TODO: look into how to handle body
        .body(Empty::<Bytes>::new())?;

    let mut res = sender.send_request(req).await?;
    let mut res_bytes = vec![];
    while let Some(next) = res.frame().await {
        let frame = next?;
        if let Some(chunk) = frame.data_ref() {
            res_bytes.extend_from_slice(chunk);
        }
    }

    Ok(res_bytes)
}
