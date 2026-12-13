use std::collections::HashMap;
use std::fmt::Write;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;

use crate::api::SearchStats;
use crate::crawl::{Stats, Totals};
use crate::deep::DeepStats;
use crate::index::SearchIndex;
use crate::store::{Counts, Store};

#[derive(Clone)]
pub struct Metrics {
    pub crawl: Arc<Stats>,
    pub search: Arc<SearchStats>,
    pub deep: Arc<DeepStats>,
    pub index: Arc<SearchIndex>,
    pub counts: Arc<RwLock<Option<Counts>>>,
}

pub fn router(metrics: Metrics) -> Router {
    Router::new()
        .route("/metrics", get(serve))
        .with_state(metrics)
}

async fn serve(State(metrics): State<Metrics>) -> impl IntoResponse {
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4")],
        metrics.render(),
    )
}

pub async fn refresh_counts(
    store: Arc<Store>,
    counts: Arc<RwLock<Option<Counts>>>,
    every: Duration,
) {
    let mut ticker = tokio::time::interval(every);
    loop {
        ticker.tick().await;
        let store = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || store.counts()).await {
            Ok(Ok(fresh)) => {
                if let Ok(mut counts) = counts.write() {
                    *counts = Some(fresh);
                }
            }
            Ok(Err(error)) => tracing::warn!("counting hosts and URLs failed: {error:#}"),
            Err(error) => tracing::warn!("counting hosts and URLs failed: {error}"),
        }
    }
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn value(out: &mut String, name: &str, labels: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "{name}{labels} {value}");
}

fn by_state(out: &mut String, name: &str, help: &str, states: &HashMap<String, i64>) {
    family(out, name, "gauge", help);
    let mut states: Vec<_> = states.iter().collect();
    states.sort();
    for (state, count) in states {
        value(out, name, &format!("{{state=\"{state}\"}}"), count);
    }
}

impl Metrics {
    pub fn render(&self) -> String {
        let Totals {
            sessions,
            robots,
            fetched,
            indexed,
            failed,
            request_ms,
            response_bytes,
            statuses,
        } = self.crawl.totals();
        let mut out = String::new();
        let counters = [
            (
                "gwundernas_sessions_total",
                "Crawl sessions started, one host each.",
                sessions as f64,
            ),
            (
                "gwundernas_robots_requests_total",
                "Requests for robots.txt.",
                robots as f64,
            ),
            (
                "gwundernas_page_requests_total",
                "Requests for pages.",
                fetched as f64,
            ),
            (
                "gwundernas_pages_indexed_total",
                "Pages sent to the index.",
                indexed as f64,
            ),
            (
                "gwundernas_request_failures_total",
                "Page requests without an answer, or answered with a server error.",
                failed as f64,
            ),
            (
                "gwundernas_request_seconds_total",
                "Time spent in requests for robots.txt and pages.",
                request_ms as f64 / 1000.0,
            ),
            (
                "gwundernas_response_bytes_total",
                "Bytes of response bodies read, after decompression.",
                response_bytes as f64,
            ),
            (
                "gwundernas_searches_total",
                "Searches answered.",
                self.search.searches.load(Ordering::Relaxed) as f64,
            ),
            (
                "gwundernas_search_seconds_total",
                "Time spent answering searches.",
                self.search.search_ms.load(Ordering::Relaxed) as f64 / 1000.0,
            ),
        ];
        let load = |counter: &std::sync::atomic::AtomicU64| counter.load(Ordering::Relaxed) as f64;
        let deep_counters = [
            (
                "gwundernas_deep_searches_total",
                "Deep searches answered.",
                load(&self.deep.search.searches),
            ),
            (
                "gwundernas_deep_search_seconds_total",
                "Time spent answering deep searches.",
                load(&self.deep.search.search_ms) / 1000.0,
            ),
            (
                "gwundernas_live_fetches_total",
                "Page requests of deep searches.",
                load(&self.deep.fetches),
            ),
            (
                "gwundernas_live_fetch_skips_total",
                "Results of deep searches not fetched again, because of robots.txt or the site's request interval or back-off.",
                load(&self.deep.skips),
            ),
            (
                "gwundernas_live_fetch_failures_total",
                "Results of deep searches whose page gave no text in time.",
                load(&self.deep.fetch_failures),
            ),
            (
                "gwundernas_rerank_failures_total",
                "Deep searches answered in keyword order, because the reranker failed or was late.",
                load(&self.deep.rerank_failures),
            ),
        ];
        for (name, help, total) in counters.into_iter().chain(deep_counters) {
            family(&mut out, name, "counter", help);
            value(&mut out, name, "", total);
        }
        family(
            &mut out,
            "gwundernas_responses_total",
            "counter",
            "Page responses by HTTP status.",
        );
        for (status, count) in statuses {
            value(
                &mut out,
                "gwundernas_responses_total",
                &format!("{{status=\"{status}\"}}"),
                count,
            );
        }
        family(
            &mut out,
            "gwundernas_documents",
            "gauge",
            "Documents in the index.",
        );
        value(&mut out, "gwundernas_documents", "", self.index.documents());
        if let Some(counts) = self.counts.read().ok().and_then(|counts| counts.clone()) {
            by_state(
                &mut out,
                "gwundernas_hosts",
                "Hosts by state, counted every few minutes.",
                &counts.hosts,
            );
            by_state(
                &mut out,
                "gwundernas_urls",
                "URLs by state, counted every few minutes.",
                &counts.urls,
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_the_text_format() {
        let counts = Counts {
            hosts: HashMap::from([("active".to_string(), 3), ("pending".to_string(), 7)]),
            urls: HashMap::from([("queued".to_string(), 11)]),
        };
        let metrics = Metrics {
            crawl: Arc::new(Stats::default()),
            search: Arc::new(SearchStats::default()),
            deep: Arc::new(DeepStats::default()),
            index: Arc::new(SearchIndex::in_memory().unwrap()),
            counts: Arc::new(RwLock::new(Some(counts))),
        };
        metrics.search.searches.store(2, Ordering::Relaxed);
        metrics.search.search_ms.store(1500, Ordering::Relaxed);
        metrics.deep.search.searches.store(3, Ordering::Relaxed);
        metrics.deep.search.search_ms.store(2500, Ordering::Relaxed);
        metrics.deep.fetches.store(40, Ordering::Relaxed);
        metrics.deep.skips.store(20, Ordering::Relaxed);
        metrics.deep.fetch_failures.store(5, Ordering::Relaxed);
        metrics.deep.rerank_failures.store(1, Ordering::Relaxed);
        let text = metrics.render();
        for line in [
            "# TYPE gwundernas_page_requests_total counter",
            "gwundernas_page_requests_total 0",
            "gwundernas_searches_total 2",
            "gwundernas_search_seconds_total 1.5",
            "# TYPE gwundernas_deep_searches_total counter",
            "gwundernas_deep_searches_total 3",
            "gwundernas_deep_search_seconds_total 2.5",
            "gwundernas_live_fetches_total 40",
            "gwundernas_live_fetch_skips_total 20",
            "gwundernas_live_fetch_failures_total 5",
            "gwundernas_rerank_failures_total 1",
            "gwundernas_documents 0",
            "gwundernas_hosts{state=\"active\"} 3",
            "gwundernas_hosts{state=\"pending\"} 7",
            "gwundernas_urls{state=\"queued\"} 11",
        ] {
            assert!(
                text.lines().any(|candidate| candidate == line),
                "{line} missing in\n{text}"
            );
        }
    }
}
