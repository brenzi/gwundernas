use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::index::{SearchIndex, SearchResult};
use crate::page::Language;
use crate::store::{Counts, Store};

#[derive(Clone)]
pub struct Api {
    pub index: Arc<SearchIndex>,
    pub store: Arc<Store>,
    pub token: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SearchParams {
    #[serde(default)]
    q: String,
    page: Option<usize>,
    lang: Option<String>,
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
        .route("/healthz", get(|| async { "ok" }))
        .with_state(api)
}

fn authorize(api: &Api, headers: &HeaderMap) -> Result<(), Failure> {
    let Some(token) = &api.token else {
        return Ok(());
    };
    let presented = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if presented == Some(token.as_str()) {
        Ok(())
    } else {
        Err((StatusCode::UNAUTHORIZED, "unauthorized".into()))
    }
}

fn internal(error: impl std::fmt::Display) -> Failure {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

async fn search(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(params): Query<SearchParams>,
) -> Result<Json<SearchResponse>, Failure> {
    authorize(&api, &headers)?;
    let language = params.lang.as_deref().and_then(Language::from_code);
    let page = params.page.unwrap_or(1);
    let query = params.q.clone();
    let index = Arc::clone(&api.index);
    let results = tokio::task::spawn_blocking(move || index.search(&query, language, page))
        .await
        .map_err(internal)?
        .map_err(internal)?;
    Ok(Json(SearchResponse {
        query: params.q,
        results,
    }))
}

async fn status(
    State(api): State<Api>,
    headers: HeaderMap,
) -> Result<Json<StatusResponse>, Failure> {
    authorize(&api, &headers)?;
    Ok(Json(StatusResponse {
        documents: api.index.documents(),
        counts: api.store.counts().map_err(internal)?,
    }))
}

async fn sites(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(request): Json<SitesRequest>,
) -> Result<StatusCode, Failure> {
    authorize(&api, &headers)?;
    let hosts = crate::normalize_hosts(&request.hosts)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    api.store.add_hosts(&hosts).map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
