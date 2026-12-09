mod response_body;

use std::{io, net::SocketAddr, path::PathBuf, sync::Arc};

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
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::Semaphore,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::{
    control::ControlSocket,
    experiment::Experiments,
    limits::{MAX_IN_FLIGHT_REQUESTS, UPSTREAM_TIMEOUT},
};

use self::response_body::ResponseBody;

#[derive(Clone)]
struct Proxy {
    target: Authority,
    client: Client<HttpConnector, Body>,
    experiments: Experiments,
    request_slots: Arc<Semaphore>,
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

pub async fn serve(
    target: Authority,
    listen: SocketAddr,
    socket_path: Option<PathBuf>,
) -> io::Result<()> {
    let listener = TcpListener::bind(listen).await?;
    let listen_address = listener.local_addr()?;
    let control = ControlSocket::bind(socket_path, format!("http://{target}"))?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;

    let shutdown = CancellationToken::new();
    let experiments = Experiments::default();
    let client = Client::builder(TokioExecutor::new()).build_http();
    eprintln!("Proxy listening on http://{listen_address} for http://{target}");
    eprintln!("Control socket: {}", control.path().display());

    let app = Router::new().fallback(forward_request).with_state(Proxy {
        target,
        client,
        experiments: experiments.clone(),
        request_slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT_REQUESTS)),
    });
    let http =
        axum::serve(listener, app).with_graceful_shutdown(shutdown.clone().cancelled_owned());
    let servers = async {
        tokio::try_join!(
            async { http.await },
            control.serve(experiments.clone(), shutdown.clone())
        )?;
        Ok(())
    };
    tokio::pin!(servers);

    let shutdown_signal = async {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    };
    tokio::select! {
        result = &mut servers => {
            experiments.shutdown();
            result
        }
        _ = shutdown_signal => {
            experiments.shutdown();
            shutdown.cancel();
            servers.await
        }
    }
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

    let permit = proxy.request_slots.try_acquire_owned().map_err(|_| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Proxy request limit reached",
        )
    })?;
    proxy.experiments.delay_request().await;

    let deadline = Instant::now() + UPSTREAM_TIMEOUT;
    let upstream = timeout_at(deadline, proxy.client.request(request))
        .await
        .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, "Upstream request timed out"))?;
    let mut response = upstream.map_err(|error| {
        eprintln!("Upstream request failed: {error}");
        (StatusCode::BAD_GATEWAY, "Upstream request failed")
    })?;
    remove_connection_specific_headers(response.headers_mut());
    Ok(response.map(|body| Body::new(ResponseBody::new(Body::new(body), deadline, permit))))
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
