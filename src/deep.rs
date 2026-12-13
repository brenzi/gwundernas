use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use texting_robots::Robot;
use url::Url;

use crate::config::{Config, RerankConfig};
use crate::index::{SearchIndex, SearchResult};
use crate::page::{self, Language, host_key};
use crate::store::Store;

const CONTENT_CHARS: usize = 300;
const MIN_WORD_CHARS: usize = 3;

#[derive(Debug, Default)]
pub struct DeepStats {
    pub searches: AtomicU64,
    pub search_ms: AtomicU64,
    pub fetches: AtomicU64,
    pub fetch_failures: AtomicU64,
    pub rerank_failures: AtomicU64,
}

pub struct DeepSearch {
    index: Arc<SearchIndex>,
    store: Arc<Store>,
    fetcher: reqwest::Client,
    reranker: reqwest::Client,
    url: String,
    key: Option<String>,
    settings: RerankConfig,
    pub stats: Arc<DeepStats>,
}

enum Live {
    Text(String),
    Gone,
    Unavailable,
}

struct Candidate {
    result: SearchResult,
    passage: String,
}

#[derive(Serialize)]
struct RerankRequest<'a> {
    model: &'a str,
    query: &'a str,
    documents: Vec<String>,
    top_n: usize,
}

#[derive(Deserialize)]
struct RerankResponse {
    results: Vec<Ranked>,
}

#[derive(Deserialize)]
struct Ranked {
    index: usize,
    relevance_score: f32,
}

fn words(query: &str) -> Vec<String> {
    query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| word.chars().count() >= MIN_WORD_CHARS)
        .map(str::to_lowercase)
        .collect()
}

pub fn passage(text: &str, query: &str, size: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= size {
        return text.trim().to_string();
    }
    let words = words(query);
    let step = (size / 4).max(1);
    let lower: Vec<char> = text.to_lowercase().chars().collect();
    let lower = if lower.len() == chars.len() {
        lower
    } else {
        chars.clone()
    };
    let score = |start: usize| {
        let window: String = lower[start..(start + size).min(lower.len())]
            .iter()
            .collect();
        words
            .iter()
            .map(|word| window.matches(word.as_str()).count())
            .sum::<usize>()
    };
    let best = (0..=chars.len() - size)
        .step_by(step)
        .max_by_key(|&start| (score(start), std::cmp::Reverse(start)))
        .unwrap_or(0);
    let window: String = chars[best..best + size].iter().collect();
    let start = if best == 0 {
        0
    } else {
        window.find(' ').map_or(0, |space| space + 1)
    };
    let end = window
        .rfind(' ')
        .filter(|&end| end > start)
        .unwrap_or(window.len());
    window[start..end].trim().to_string()
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

impl DeepSearch {
    pub fn new(
        config: &Config,
        index: Arc<SearchIndex>,
        store: Arc<Store>,
    ) -> anyhow::Result<Option<DeepSearch>> {
        let Some(url) = config.rerank.url.clone() else {
            return Ok(None);
        };
        Ok(Some(DeepSearch {
            index,
            store,
            fetcher: crate::crawl::crawl_client(config)?,
            reranker: reqwest::Client::builder()
                .user_agent(config.user_agent())
                .build()?,
            url,
            key: config.rerank_key()?,
            settings: config.rerank.clone(),
            stats: Arc::default(),
        }))
    }

    pub async fn search(
        &self,
        query: &str,
        language: Option<Language>,
    ) -> anyhow::Result<Vec<SearchResult>> {
        let started = Instant::now();
        let deadline = started + Duration::from_millis(self.settings.deadline_ms);
        let found = {
            let index = Arc::clone(&self.index);
            let query = query.to_string();
            let wanted = self.settings.candidates;
            tokio::task::spawn_blocking(move || index.top(&query, language, wanted)).await??
        };
        let fetch_budget = Duration::from_millis(self.settings.fetch_timeout_ms)
            .min(deadline.saturating_duration_since(Instant::now()));
        let lives = futures::future::join_all(
            found
                .iter()
                .map(|result| tokio::time::timeout(fetch_budget, self.live(&result.url))),
        )
        .await;
        let mut candidates = Vec::new();
        for (result, live) in found.into_iter().zip(lives) {
            let passage = match live {
                Ok(Live::Gone) => continue,
                Ok(Live::Text(text)) => passage(&text, query, self.settings.passage_chars),
                Ok(Live::Unavailable) | Err(_) => {
                    self.stats.fetch_failures.fetch_add(1, Ordering::Relaxed);
                    result.content.clone()
                }
            };
            candidates.push(Candidate { result, passage });
        }
        let order = match tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            self.rerank(query, &candidates),
        )
        .await
        {
            Ok(Ok(order)) => Some(order),
            Ok(Err(error)) => {
                tracing::warn!("reranking failed: {error:#}");
                None
            }
            Err(_) => {
                tracing::warn!("reranking missed the deadline");
                None
            }
        };
        let ranked: Vec<(usize, f32)> = match order {
            Some(order) => order,
            None => {
                self.stats.rerank_failures.fetch_add(1, Ordering::Relaxed);
                candidates
                    .iter()
                    .enumerate()
                    .map(|(position, candidate)| (position, candidate.result.score))
                    .collect()
            }
        };
        let results = ranked
            .into_iter()
            .filter_map(|(position, score)| {
                let candidate = candidates.get(position)?;
                Some(SearchResult {
                    url: candidate.result.url.clone(),
                    title: candidate.result.title.clone(),
                    content: passage(&candidate.passage, query, CONTENT_CHARS),
                    score,
                })
            })
            .collect();
        self.stats.searches.fetch_add(1, Ordering::Relaxed);
        self.stats
            .search_ms
            .fetch_add(elapsed_ms(started), Ordering::Relaxed);
        Ok(results)
    }

    async fn live(&self, address: &str) -> Live {
        self.stats.fetches.fetch_add(1, Ordering::Relaxed);
        let Ok(url) = Url::parse(address) else {
            return Live::Unavailable;
        };
        if !self.allowed(&url) {
            return Live::Unavailable;
        }
        let Ok(response) = self
            .fetcher
            .get(url.clone())
            .header(ACCEPT, "text/html")
            .send()
            .await
        else {
            return Live::Unavailable;
        };
        let status = response.status().as_u16();
        if status == 404 || status == 410 {
            return Live::Gone;
        }
        if !response.status().is_success() {
            return Live::Unavailable;
        }
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let Ok(body) = response.bytes().await else {
            return Live::Unavailable;
        };
        let html = page::decode(&body, content_type.as_deref());
        match tokio::task::spawn_blocking(move || page::parse(&html, &url, &[])).await {
            Ok(parsed) if !parsed.noindex => Live::Text(parsed.text),
            Ok(_) => Live::Gone,
            Err(_) => Live::Unavailable,
        }
    }

    fn allowed(&self, url: &Url) -> bool {
        let Some(host) = host_key(url) else {
            return false;
        };
        match self.store.robots(&host) {
            Ok(Some(cached)) => Robot::new("gwundernas", cached.text.as_bytes())
                .map(|robot| robot.allowed(url.as_str()))
                .unwrap_or(false),
            Ok(None) => true,
            Err(_) => false,
        }
    }

    async fn rerank(
        &self,
        query: &str,
        candidates: &[Candidate],
    ) -> anyhow::Result<Vec<(usize, f32)>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let request = RerankRequest {
            model: &self.settings.model,
            query,
            documents: candidates
                .iter()
                .map(|candidate| format!("{}\n{}", candidate.result.title, candidate.passage))
                .collect(),
            top_n: candidates.len(),
        };
        let mut call = self.reranker.post(&self.url).json(&request);
        if let Some(key) = &self.key {
            call = call.bearer_auth(key);
        }
        let response: RerankResponse = call
            .send()
            .await
            .context("requesting the reranker")?
            .error_for_status()?
            .json()
            .await
            .context("reading the reranker's answer")?;
        let mut order: Vec<(usize, f32)> = response
            .results
            .into_iter()
            .filter(|ranked| ranked.index < candidates.len())
            .map(|ranked| (ranked.index, ranked.relevance_score))
            .collect();
        order.sort_by(|a, b| b.1.total_cmp(&a.1));
        Ok(order)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passage_picks_the_window_richest_in_the_query() {
        let text = format!(
            "{} The moraine near the glacier holds stones that the glacier carried. {}",
            "Unrelated words about cooking and bread. ".repeat(20),
            "More unrelated words about trains and timetables. ".repeat(20)
        );
        let found = passage(&text, "glacier moraine", 120);
        assert!(found.contains("moraine near the glacier"), "{found}");
        assert!(found.chars().count() <= 120);
    }

    #[test]
    fn passage_keeps_short_text_whole() {
        assert_eq!(passage("  short text  ", "anything", 100), "short text");
    }

    #[test]
    fn passage_starts_at_the_text_without_matches() {
        let text = "alpha beta gamma delta ".repeat(20);
        assert!(passage(&text, "zeta", 50).starts_with("alpha beta"));
    }

    #[test]
    fn passage_handles_multibyte_text() {
        let text = "Grüße aus Zürich über die Gletscher der Schweiz. ".repeat(10);
        let found = passage(&text, "Gletscher", 60);
        assert!(found.contains("Gletscher"), "{found}");
    }
}
