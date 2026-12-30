//! Client logic

use anyhow::{Context, anyhow};
use http_body_util::Empty;
use hyper::body::{Body, Bytes, Incoming};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

/// Sends a request to the given URL
///
/// # Errors
///
/// - Malformed URL
/// - TCP connection issues
/// - Streaming issues
pub async fn send_request<B>(req: Request<B>) -> anyhow::Result<Response<Incoming>>
where
    B: Body<Data = Bytes> + Send + Sync + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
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

    let res = sender.send_request(req).await?;
    Ok(res)
}

/// Builds a `GET` request from the given URL
///
/// # Errors
///
/// - Malformed URL
pub fn get_req_from_url(url: &str) -> anyhow::Result<Request<Empty<Bytes>>> {
    let uri: hyper::Uri = url.parse().context("couldn't parse url")?;
    let authority = uri.authority().ok_or(anyhow!("url must have authority"))?;

    Request::builder()
        .uri(uri.path())
        .header(hyper::header::HOST, authority.to_string())
        .body(Empty::<Bytes>::new())
        .context("couldn't build request")
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn url_with_port() {
        let req = get_req_from_url("http://localhost:8000").unwrap();
        assert_eq!(req.uri(), "/");
        assert_eq!(req.headers().get("host").unwrap(), "localhost:8000");
    }
}
