use std::{io, net::SocketAddr};

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, Uri, header, uri::Authority},
    response::Response,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use tokio::net::TcpListener;

#[derive(Clone)]
struct Proxy {
    target: Authority,
    client: Client<HttpConnector, Body>,
}

pub fn parse_http_origin(value: &str) -> Result<Authority, &'static str> {
    const INVALID_ORIGIN: &str = "expected an HTTP origin such as http://127.0.0.1:8080";

    let uri = value.parse::<Uri>().map_err(|_| INVALID_ORIGIN)?;
    if uri.scheme_str() != Some("http")
        || uri.path() != "/"
        || uri.query().is_some()
        || value.contains('#')
    {
        return Err(INVALID_ORIGIN);
    }

    let authority = uri.authority().ok_or(INVALID_ORIGIN)?;
    let host = authority.host();
    let has_port = authority.as_str() != host;
    if host.is_empty()
        || authority.as_str().contains('@')
        || (has_port && authority.port_u16().is_none())
    {
        return Err(INVALID_ORIGIN);
    }

    Ok(authority.clone())
}

pub async fn serve(target: Authority, listen: SocketAddr) -> io::Result<()> {
    let listener = TcpListener::bind(listen).await?;
    let listen_address = listener.local_addr()?;
    let client = Client::builder(TokioExecutor::new()).build_http();
    eprintln!("Proxy listening on http://{listen_address} for http://{target}");
    let app = Router::new()
        .fallback(forward_request)
        .with_state(Proxy { target, client });
    axum::serve(listener, app).await
}

async fn forward_request(
    State(proxy): State<Proxy>,
    mut request: Request,
) -> Result<Response, (StatusCode, &'static str)> {
    if request.method() == Method::CONNECT || request.headers().contains_key(header::UPGRADE) {
        return Err((
            StatusCode::NOT_IMPLEMENTED,
            "HTTP tunnels and upgrades are unsupported",
        ));
    }

    let uri = upstream_uri(request.uri(), proxy.target).ok_or((
        StatusCode::BAD_REQUEST,
        "Expected a request path starting with /",
    ))?;
    *request.uri_mut() = uri;
    remove_connection_specific_headers(request.headers_mut());
    request.headers_mut().remove(header::HOST);

    let mut response = proxy.client.request(request).await.map_err(|error| {
        eprintln!("Upstream request failed: {error}");
        (StatusCode::BAD_GATEWAY, "Upstream request failed")
    })?;
    remove_connection_specific_headers(response.headers_mut());
    Ok(response.map(Body::new))
}

fn upstream_uri(request_uri: &Uri, target: Authority) -> Option<Uri> {
    let path = request_uri.path_and_query()?;
    if !path.as_str().starts_with('/') {
        return None;
    }

    Uri::builder()
        .scheme("http")
        .authority(target)
        .path_and_query(path.clone())
        .build()
        .ok()
}

fn remove_connection_specific_headers(headers: &mut HeaderMap) {
    let connection_headers = headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .filter_map(|name| header::HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect::<Vec<_>>();
    for name in connection_headers {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}
