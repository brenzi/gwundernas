use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, timeout_at};
use url::Url;

use crate::api::SearchStats;
use crate::config::Config;
use crate::crawl::{Fetched, Fetcher, Robots, Turn};
use crate::index::{SearchIndex, SearchResult};
use crate::page::{Language, host_key};

const CONTENT_CHARS: usize = 300;
const TITLE_CHARS: usize = 200;
const MIN_WORD_CHARS: usize = 3;

#[derive(Debug, Default)]
pub struct DeepStats {
    pub search: SearchStats,
    pub fetches: AtomicU64,
    pub skips: AtomicU64,
    pub fetch_failures: AtomicU64,
    pub rerank_failures: AtomicU64,
}

pub struct DeepSearch {
    index: Arc<SearchIndex>,
    fetcher: Arc<Fetcher>,
    reranker: Reranker,
    candidates: usize,
    passage_chars: usize,
    fetch_timeout: Duration,
    deadline: Duration,
    pub stats: Arc<DeepStats>,
}

struct Reranker {
    client: reqwest::Client,
    url: Url,
    model: String,
    key: Option<String>,
}

enum Live {
    Passage(String),
    Gone,
    Skipped,
    Failed,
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

fn fold(c: char) -> char {
    c.to_lowercase().next().unwrap_or(c)
}

fn words(query: &str) -> Vec<Vec<char>> {
    query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| word.chars().count() >= MIN_WORD_CHARS)
        .map(|word| word.chars().map(fold).collect())
        .collect()
}

fn hits(text: &str, words: &[Vec<char>]) -> Vec<usize> {
    let mut hits = Vec::new();
    let mut inside_word = false;
    for (position, (offset, c)) in text.char_indices().enumerate() {
        let alphanumeric = c.is_alphanumeric();
        if alphanumeric && !inside_word {
            let rest = &text[offset..];
            if words.iter().any(|word| {
                rest.chars()
                    .map(fold)
                    .take(word.len())
                    .eq(word.iter().copied())
            }) {
                hits.push(position);
            }
        }
        inside_word = alphanumeric;
    }
    hits
}

fn densest(hits: &[usize], size: usize) -> Option<(usize, usize)> {
    let mut best: Option<(usize, usize, usize)> = None;
    let mut last = 0;
    for (first, &start) in hits.iter().enumerate() {
        last = last.max(first);
        while hits.get(last + 1).is_some_and(|&next| next < start + size) {
            last += 1;
        }
        let count = last - first + 1;
        if best.is_none_or(|(most, _, _)| count > most) {
            best = Some((count, start, hits[last]));
        }
    }
    best.map(|(_, first, last)| (first, last))
}

pub fn passage(text: &str, query: &str, size: usize) -> String {
    let text = text.trim();
    let length = text.chars().count();
    if length <= size {
        return text.to_string();
    }
    let start = densest(&hits(text, &words(query)), size).map_or(0, |(first, last)| {
        let lead = (size - (last - first).min(size)) / 2;
        first.saturating_sub(lead).min(length - size)
    });
    let mut offsets = text.char_indices().map(|(offset, _)| offset).skip(start);
    let from = offsets.next().unwrap_or(text.len());
    let to = offsets.nth(size.saturating_sub(1)).unwrap_or(text.len());
    let window = &text[from..to];
    let window = if start > 0 && !text[..from].ends_with(char::is_whitespace) {
        window
            .split_once(char::is_whitespace)
            .map_or(window, |(_, rest)| rest)
    } else {
        window
    };
    let window = if to < text.len() && !text[to..].starts_with(char::is_whitespace) {
        window
            .rsplit_once(char::is_whitespace)
            .map_or(window, |(kept, _)| kept)
    } else {
        window
    };
    window.trim().to_string()
}

impl Reranker {
    async fn order(
        &self,
        query: &str,
        documents: Vec<String>,
    ) -> anyhow::Result<Vec<(usize, f32)>> {
        let top_n = documents.len();
        let mut call = self.client.post(self.url.clone()).json(&RerankRequest {
            model: &self.model,
            query,
            documents,
            top_n,
        });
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
            .map(|ranked| (ranked.index, ranked.relevance_score))
            .collect();
        order.sort_by(|a, b| b.1.total_cmp(&a.1));
        Ok(order)
    }
}

impl DeepSearch {
    pub fn new(
        config: &Config,
        index: Arc<SearchIndex>,
        fetcher: Arc<Fetcher>,
    ) -> anyhow::Result<Option<DeepSearch>> {
        let settings = &config.rerank;
        let Some(url) = settings.url.clone() else {
            return Ok(None);
        };
        Ok(Some(DeepSearch {
            index,
            fetcher,
            reranker: Reranker {
                client: reqwest::Client::builder()
                    .user_agent(config.user_agent())
                    .build()?,
                url,
                model: settings.model.clone(),
                key: config.rerank_key()?,
            },
            candidates: settings.candidates,
            passage_chars: settings.passage_chars,
            fetch_timeout: Duration::from_millis(settings.fetch_timeout_ms),
            deadline: Duration::from_millis(settings.deadline_ms),
            stats: Arc::default(),
        }))
    }

    pub async fn search(
        &self,
        query: &str,
        language: Option<Language>,
    ) -> anyhow::Result<Vec<SearchResult>> {
        let started = std::time::Instant::now();
        let deadline = Instant::now() + self.deadline;
        let found = {
            let index = Arc::clone(&self.index);
            let query = query.to_string();
            let wanted = self.candidates;
            timeout_at(
                deadline,
                tokio::task::spawn_blocking(move || index.top(&query, language, wanted)),
            )
            .await
            .context("the keyword search missed the deadline")???
        };
        let fetched_by = (Instant::now() + self.fetch_timeout).min(deadline);
        let lives = futures_util::future::join_all(found.iter().map(|result| async {
            timeout_at(fetched_by, self.live(&result.url, query))
                .await
                .unwrap_or(Live::Failed)
        }))
        .await;
        let mut candidates = Vec::new();
        for (result, live) in found.into_iter().zip(lives) {
            let passage = match live {
                Live::Passage(passage) => passage,
                Live::Gone => continue,
                Live::Skipped => {
                    self.stats.skips.fetch_add(1, Ordering::Relaxed);
                    result.content.clone()
                }
                Live::Failed => {
                    self.stats.fetch_failures.fetch_add(1, Ordering::Relaxed);
                    result.content.clone()
                }
            };
            candidates.push(Candidate { result, passage });
        }
        let order = self.order(query, &candidates, deadline).await;
        let mut candidates: Vec<Option<Candidate>> = candidates.into_iter().map(Some).collect();
        let results = order
            .into_iter()
            .filter_map(|(position, score)| {
                let candidate = candidates.get_mut(position)?.take()?;
                Some(SearchResult {
                    content: passage(&candidate.passage, query, CONTENT_CHARS),
                    score,
                    ..candidate.result
                })
            })
            .collect();
        self.stats.search.record(started);
        Ok(results)
    }

    async fn order(
        &self,
        query: &str,
        candidates: &[Candidate],
        deadline: Instant,
    ) -> Vec<(usize, f32)> {
        if candidates.is_empty() {
            return Vec::new();
        }
        let documents = candidates
            .iter()
            .map(|candidate| {
                let title: String = candidate.result.title.chars().take(TITLE_CHARS).collect();
                format!("{title}\n{}", candidate.passage)
            })
            .collect();
        let failure = match timeout_at(deadline, self.reranker.order(query, documents)).await {
            Ok(Ok(order)) => return order,
            Ok(Err(error)) => format!("reranking failed: {error:#}"),
            Err(_) => "reranking missed the deadline".to_string(),
        };
        tracing::warn!("{failure}");
        self.stats.rerank_failures.fetch_add(1, Ordering::Relaxed);
        candidates
            .iter()
            .enumerate()
            .map(|(position, candidate)| (position, candidate.result.score))
            .collect()
    }

    async fn live(&self, address: &str, query: &str) -> Live {
        let Some((url, host)) = Url::parse(address)
            .ok()
            .and_then(|url| host_key(&url).map(|host| (url, host)))
        else {
            return Live::Skipped;
        };
        if !self.fetcher.admits(&url) || !self.fetcher.is_free(&host) {
            return Live::Skipped;
        }
        let Ok(Robots::Rules(robot)) = self.fetcher.robots(&host).await else {
            return Live::Skipped;
        };
        if !robot.allowed(url.as_str()) {
            return Live::Skipped;
        }
        let delay = self.fetcher.delay(&robot);
        if let Turn::Busy(_) = self.fetcher.claim_turn(&host, delay, Duration::ZERO) {
            return Live::Skipped;
        }
        self.stats.fetches.fetch_add(1, Ordering::Relaxed);
        let (reached, html, robots) = match self.fetcher.fetch(&host, url.as_str(), delay).await {
            Fetched::Page {
                url: reached,
                html,
                robots,
                ..
            } if host_key(&reached).as_deref() == Some(host.as_str()) => (reached, html, robots),
            Fetched::Refused {
                status: 404 | 410, ..
            } => return Live::Gone,
            _ => return Live::Failed,
        };
        let Ok(parsed) = self.fetcher.parse(html, &reached, robots).await else {
            return Live::Failed;
        };
        if parsed.noindex {
            return Live::Gone;
        }
        if parsed.text.is_empty() {
            return Live::Failed;
        }
        let query = query.to_string();
        let chars = self.passage_chars;
        match tokio::task::spawn_blocking(move || passage(&parsed.text, &query, chars)).await {
            Ok(passage) => Live::Passage(passage),
            Err(_) => Live::Failed,
        }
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

    #[test]
    fn passage_reaches_the_end_of_the_text() {
        let text = format!("{}moraine", "filler words here ".repeat(100));
        assert!(passage(&text, "moraine", 120).ends_with("moraine"));
    }

    #[test]
    fn passage_ignores_case_where_it_changes_lengths() {
        let text = format!(
            "İstanbul {}Gletscher {}",
            "Wort ".repeat(100),
            "Wort ".repeat(100)
        );
        assert!(passage(&text, "gletscher", 60).contains("Gletscher"));
    }

    #[test]
    fn passage_matches_the_start_of_words() {
        let text = format!(
            "{}start {}art {}",
            "x ".repeat(100),
            "y ".repeat(100),
            "z ".repeat(100)
        );
        let found = passage(&text, "art", 20);
        assert!(found.contains("art") && !found.contains("start"), "{found}");
    }
}
