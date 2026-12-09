pub mod config;
pub mod metrics;
pub mod store;

use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use kakitome::extract::{Extracted, keys_in_line, keys_in_text};
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tsunagu::Shutdown;

use crate::config::ReceiveConfig;
use crate::metrics::{Metrics, Transport};
use crate::store::Store;

#[derive(Debug, thiserror::Error)]
pub enum ReceiveError {
    #[error(transparent)]
    Core(#[from] kakitome::Error),
    #[error("cannot bind {addr}: {source}")]
    Bind {
        addr: String,
        source: std::io::Error,
    },
    #[error("server failed: {0}")]
    Serve(std::io::Error),
    #[error("the store writer stopped")]
    StoreClosed,
}

#[derive(Clone)]
pub struct App {
    store: Store,
    metrics: Arc<Metrics>,
}

#[derive(Serialize)]
struct Accepted {
    accepted: usize,
    rejected: u64,
}

fn decode(headers: &HeaderMap, body: &[u8]) -> Result<String, String> {
    let gz = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));
    if gz {
        let mut s = String::new();
        flate2::read::MultiGzDecoder::new(body)
            .read_to_string(&mut s)
            .map_err(|e| e.to_string())?;
        Ok(s)
    } else {
        String::from_utf8(body.to_vec()).map_err(|e| e.to_string())
    }
}

impl App {
    async fn accept(&self, t: Transport, e: Extracted) -> Result<usize, ReceiveError> {
        self.metrics.rejected(t, e.rejected);
        let n = e.keys.len();
        self.store.append(e.keys).await?;
        self.metrics.received(t, n);
        Ok(n)
    }
}

async fn ingest(State(app): State<App>, headers: HeaderMap, body: Bytes) -> impl IntoResponse {
    app.metrics.request();
    let text = match decode(&headers, &body) {
        Ok(t) => t,
        Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
    };
    let e = keys_in_text(&text);
    let rejected = e.rejected;
    match app.accept(Transport::Http, e).await {
        Ok(accepted) => axum::Json(Accepted { accepted, rejected }).into_response(),
        Err(err) => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
    }
}

async fn keys(State(app): State<App>) -> impl IntoResponse {
    match app.store.snapshot().await {
        Ok(b) => ([(header::CONTENT_TYPE, "application/x-ndjson")], b).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
    }
}

async fn render_metrics(State(app): State<App>) -> impl IntoResponse {
    match app.metrics.render() {
        Ok(s) => (
            [(
                header::CONTENT_TYPE,
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
            )],
            s,
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub fn router(app: App) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/keys", get(keys))
        .route("/metrics", get(render_metrics))
        .route("/", post(ingest))
        .route("/{*path}", post(ingest))
        .with_state(app)
}

async fn line_conn(app: App, stream: TcpStream, mut stop: Shutdown) {
    let mut lines = BufReader::new(stream).lines();
    loop {
        tokio::select! {
            () = stop.wait_ref() => return,
            next = lines.next_line() => match next {
                Ok(Some(line)) => {
                    if app.accept(Transport::Tcp, keys_in_line(&line)).await.is_err() {
                        return;
                    }
                }
                Ok(None) | Err(_) => return,
            }
        }
    }
}

pub async fn serve_lines(app: App, listener: TcpListener, mut stop: Shutdown) {
    loop {
        tokio::select! {
            () = stop.wait_ref() => return,
            conn = listener.accept() => {
                if let Ok((s, _)) = conn {
                    tokio::spawn(line_conn(app.clone(), s, stop.clone()));
                }
            }
        }
    }
}

pub struct Running {
    pub http: SocketAddr,
    pub tcp: Option<SocketAddr>,
    pub done: tokio::task::JoinHandle<Result<(), ReceiveError>>,
}

async fn bind(addr: &str) -> Result<TcpListener, ReceiveError> {
    TcpListener::bind(addr).await.map_err(|source| ReceiveError::Bind {
        addr: addr.to_owned(),
        source,
    })
}

pub async fn start(cfg: &ReceiveConfig, stop: Shutdown) -> Result<Running, ReceiveError> {
    let (store, writer) = Store::open(&cfg.output)?;
    let app = App {
        store,
        metrics: Arc::new(Metrics::new()),
    };
    let http = bind(&cfg.http.listen).await?;
    let http_addr = http.local_addr().map_err(ReceiveError::Serve)?;
    let tcp = match &cfg.tcp {
        Some(t) => Some(bind(&t.listen).await?),
        None => None,
    };
    let tcp_addr = match &tcp {
        Some(l) => Some(l.local_addr().map_err(ReceiveError::Serve)?),
        None => None,
    };
    let lines = tcp.map(|l| tokio::spawn(serve_lines(app.clone(), l, stop.clone())));
    let server = axum::serve(http, router(app)).with_graceful_shutdown(stop.wait());
    let done = tokio::spawn(async move {
        let served = server.await.map_err(ReceiveError::Serve);
        if let Some(h) = lines {
            let _ = h.await;
        }
        writer.await.map_err(|_| ReceiveError::StoreClosed)??;
        served
    });
    Ok(Running {
        http: http_addr,
        tcp: tcp_addr,
        done,
    })
}
