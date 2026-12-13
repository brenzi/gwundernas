use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::{Query, Request, State};
use axum::http::{StatusCode, header::AUTHORIZATION};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::deep::DeepSearch;
use crate::index::{SearchIndex, SearchResult};
use crate::page::Language;
use crate::store::{Counts, Store};

#[derive(Clone)]
pub struct Api {
    pub index: Arc<SearchIndex>,
    pub store: Arc<Store>,
    pub token: Option<String>,
    pub stats: Arc<SearchStats>,
    pub deep: Option<Arc<DeepSearch>>,
}

#[derive(Debug, Default)]
pub struct SearchStats {
    pub searches: AtomicU64,
    pub search_ms: AtomicU64,
}

impl SearchStats {
    pub fn record(&self, started: std::time::Instant) {
        self.searches.fetch_add(1, Ordering::Relaxed);
        self.search_ms
            .fetch_add(crate::elapsed_ms(started), Ordering::Relaxed);
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    #[default]
    Keyword,
    Deep,
}

#[derive(Debug, Deserialize)]
struct SearchParams {
    #[serde(default)]
    q: String,
    page: Option<usize>,
    lang: Option<String>,
    #[serde(default)]
    mode: Mode,
}

#[derive(Debug, Serialize)]
struct SearchResponse {
    query: String,
    results: Vec<SearchResult>,
}

#[derive(Debug, Serialize)]
struct StatusResponse {
    documents: u64,
    #[serde(flatten)]
    counts: Counts,
}

#[derive(Debug, Deserialize)]
struct SitesRequest {
    hosts: Vec<String>,
}

type Failure = (StatusCode, String);

pub fn router(api: Api) -> Router {
    Router::new()
        .route("/search", get(search))
        .route("/status", get(status))
        .route("/sites", post(sites))
        .route_layer(middleware::from_fn_with_state(api.clone(), authorize))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(api)
}

async fn authorize(
    State(api): State<Api>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let Some(token) = &api.token else {
        return Ok(next.run(request).await);
    };
    let presented = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    if equal_in_constant_time(presented.as_bytes(), token.as_bytes()) {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

fn equal_in_constant_time(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .fold(0, |difference, (x, y)| difference | (x ^ y))
            == 0
}

fn internal(error: impl std::fmt::Display) -> Failure {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

async fn search(
    State(api): State<Api>,
    Query(params): Query<SearchParams>,
) -> Result<Json<SearchResponse>, Failure> {
    let language = params.lang.as_deref().and_then(Language::from_code);
    let page = params.page.unwrap_or(1);
    let results = match (params.mode, &api.deep) {
        (Mode::Deep, Some(_)) if page > 1 => Vec::new(),
        (Mode::Deep, Some(deep)) => deep.search(&params.q, language).await.map_err(internal)?,
        _ => {
            let query = params.q.clone();
            let started = std::time::Instant::now();
            let index = Arc::clone(&api.index);
            let results = tokio::task::spawn_blocking(move || index.search(&query, language, page))
                .await
                .map_err(internal)?
                .map_err(internal)?;
            api.stats.record(started);
            results
        }
    };
    Ok(Json(SearchResponse {
        query: params.q,
        results,
    }))
}

async fn status(State(api): State<Api>) -> Result<Json<StatusResponse>, Failure> {
    let (documents, counts) = tokio::task::spawn_blocking(move || {
        api.store
            .counts()
            .map(|counts| (api.index.documents(), counts))
    })
    .await
    .map_err(internal)?
    .map_err(internal)?;
    Ok(Json(StatusResponse { documents, counts }))
}

async fn sites(
    State(api): State<Api>,
    Json(request): Json<SitesRequest>,
) -> Result<StatusCode, Failure> {
    let hosts = crate::normalize_hosts(&request.hosts)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    api.store.add_hosts(&hosts).map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    #[test]
    fn compares_tokens() {
        assert!(super::equal_in_constant_time(b"secret", b"secret"));
        assert!(!super::equal_in_constant_time(b"secret", b"secreT"));
        assert!(!super::equal_in_constant_time(b"", b"secret"));
    }
}
