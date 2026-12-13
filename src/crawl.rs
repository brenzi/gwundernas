use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use texting_robots::Robot;
use tokio::sync::{mpsc, watch};
use url::Url;

use crate::config::Config;
use crate::index::Document;
use crate::page::{self, host_key};
use crate::store::{DueUrl, HostState, Store, UrlState};

const ROBOTS_MAX_AGE_SECS: i64 = 86_400;
const ROBOTS_MAX_BYTES: usize = 500_000;
const MAX_CRAWL_DELAY_SECS: f32 = 60.0;
const RETRY_SECS: i64 = 3_600;
const IDLE_WAIT: Duration = Duration::from_secs(1);
const MAX_REDIRECTS: usize = 5;
const ROBOT_NAME: &str = "gwundernas";

#[derive(Default)]
pub struct Stats {
    pub fetched: AtomicU64,
    pub indexed: AtomicU64,
    pub failed: AtomicU64,
}

pub struct Crawler {
    config: Arc<Config>,
    store: Arc<Store>,
    client: reqwest::Client,
    documents: mpsc::Sender<Document>,
    claimed: Mutex<HashSet<String>>,
    pub stats: Stats,
}

enum Robots {
    Rules(Robot),
    Unreachable,
    Unavailable,
}

enum Fetched {
    Page { url: Url, status: u16, html: String },
    Unusable { status: u16 },
    Unreachable,
}

pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

pub fn client(config: &Config) -> anyhow::Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .user_agent(config.user_agent())
        .timeout(Duration::from_secs(config.crawl.timeout_secs))
        .connect_timeout(Duration::from_secs(config.crawl.timeout_secs.min(10)))
        .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS))
        .pool_max_idle_per_host(1)
        .build()?)
}

impl Crawler {
    pub fn new(
        config: Arc<Config>,
        store: Arc<Store>,
        documents: mpsc::Sender<Document>,
    ) -> anyhow::Result<Crawler> {
        Ok(Crawler {
            client: client(&config)?,
            config,
            store,
            documents,
            claimed: Mutex::new(HashSet::new()),
            stats: Stats::default(),
        })
    }

    pub async fn run(
        self: Arc<Self>,
        stop: watch::Receiver<bool>,
        until_idle: bool,
    ) -> anyhow::Result<()> {
        let workers: Vec<_> = (0..self.config.crawl.workers.max(1))
            .map(|_| tokio::spawn(Arc::clone(&self).work(stop.clone(), until_idle)))
            .collect();
        for worker in workers {
            worker.await??;
        }
        Ok(())
    }

    async fn work(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        until_idle: bool,
    ) -> anyhow::Result<()> {
        while !*stop.borrow() {
            let Some(host) = self.claim()? else {
                if until_idle && self.claimed_count() == 0 {
                    return Ok(());
                }
                tokio::select! {
                    _ = tokio::time::sleep(IDLE_WAIT) => {}
                    _ = stop.changed() => {}
                }
                continue;
            };
            let result = self.session(&host, &stop).await;
            self.release(&host);
            if let Err(error) = result {
                tracing::warn!(host, "session failed: {error:#}");
            }
        }
        Ok(())
    }

    fn claim(&self) -> anyhow::Result<Option<String>> {
        let mut claimed = self
            .claimed
            .lock()
            .map_err(|_| anyhow::anyhow!("claim lock poisoned"))?;
        let candidates = self.store.due_hosts(now(), claimed.len() + 1)?;
        let host = candidates.into_iter().find(|host| !claimed.contains(host));
        if let Some(host) = &host {
            claimed.insert(host.clone());
        }
        Ok(host)
    }

    fn release(&self, host: &str) {
        if let Ok(mut claimed) = self.claimed.lock() {
            claimed.remove(host);
        }
    }

    fn claimed_count(&self) -> usize {
        self.claimed
            .lock()
            .map(|claimed| claimed.len())
            .unwrap_or_default()
    }

    fn root(&self, host: &str, scheme_index: usize) -> Option<String> {
        self.config
            .crawl
            .schemes
            .get(scheme_index)
            .map(|scheme| format!("{scheme}://{host}/"))
    }

    async fn session(&self, host: &str, stop: &watch::Receiver<bool>) -> anyhow::Result<()> {
        let crawl = &self.config.crawl;
        let Some(row) = self.store.host(host)? else {
            return Ok(());
        };
        let robot = match self.robots(host, row.robots, row.robots_fetched).await? {
            Robots::Rules(robot) => robot,
            Robots::Unavailable => {
                self.store.postpone_host(host, now() + RETRY_SECS)?;
                return Ok(());
            }
            Robots::Unreachable => {
                self.store.record_host_failure(host)?;
                self.store.postpone_host(host, now() + RETRY_SECS)?;
                return Ok(());
            }
        };
        let delay = robot
            .delay
            .map(|seconds| Duration::from_secs_f32(seconds.clamp(0.0, MAX_CRAWL_DELAY_SECS)))
            .unwrap_or_default()
            .max(crawl.host_delay());
        if !self.store.has_urls(host)? {
            if !robot.allowed("/") {
                self.store.set_host_state(host, HostState::Excluded, None)?;
                return Ok(());
            }
            let root = self.root(host, 0).context("no scheme configured")?;
            self.store
                .queue_urls(host, &[root], 0, crawl.pages_per_host)?;
        }
        let mut links: HashMap<String, u32> = HashMap::new();
        for due in self.store.due_urls(host, now(), crawl.session_pages)? {
            if *stop.borrow() {
                break;
            }
            if self.visit(host, row.rank, &robot, &due, &mut links).await? == HostState::Excluded {
                break;
            }
            tokio::time::sleep(delay).await;
        }
        self.store.add_host_links(host, &links)?;
        self.store
            .finish_session(host, now() + delay.as_secs() as i64)?;
        Ok(())
    }

    async fn robots(
        &self,
        host: &str,
        cached: Option<String>,
        fetched: Option<i64>,
    ) -> anyhow::Result<Robots> {
        let fresh = fetched.is_some_and(|at| now() - at < ROBOTS_MAX_AGE_SECS);
        let text = match cached {
            Some(text) if fresh => text,
            _ => {
                let mut outcome = None;
                for scheme in &self.config.crawl.schemes {
                    let url = format!("{scheme}://{host}/robots.txt");
                    match self.client.get(&url).send().await {
                        Ok(response) => {
                            outcome = Some(response);
                            break;
                        }
                        Err(error) => tracing::debug!(url, "robots.txt unreachable: {error}"),
                    }
                }
                let Some(response) = outcome else {
                    return Ok(Robots::Unreachable);
                };
                let status = response.status();
                if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    return Ok(Robots::Unavailable);
                }
                let text = if status.is_success() {
                    String::from_utf8_lossy(&read_capped(response, ROBOTS_MAX_BYTES).await?)
                        .into_owned()
                } else {
                    String::new()
                };
                self.store.set_robots(host, &text, now())?;
                text
            }
        };
        Ok(Robot::new(ROBOT_NAME, text.as_bytes())
            .map(Robots::Rules)
            .unwrap_or_else(|_| {
                Robots::Rules(Robot::new(ROBOT_NAME, b"").expect("empty robots.txt parses"))
            }))
    }

    async fn visit(
        &self,
        host: &str,
        rank: f32,
        robot: &Robot,
        due: &DueUrl,
        links: &mut HashMap<String, u32>,
    ) -> anyhow::Result<HostState> {
        let crawl = &self.config.crawl;
        let store = &self.store;
        let recrawl = now() + crawl.recrawl_secs();
        let state = store
            .host(host)?
            .map(|row| row.state)
            .unwrap_or(HostState::Excluded);
        if !robot.allowed(&due.url) {
            store.set_url_state(&due.url, UrlState::Skipped, None, recrawl)?;
            return Ok(state);
        }
        let fetched = self.fetch(&due.url).await?;
        self.stats.fetched.fetch_add(1, Ordering::Relaxed);
        let (url, status, html) = match fetched {
            Fetched::Page { url, status, html } => (url, status, html),
            Fetched::Unusable { status } => {
                store.set_url_state(&due.url, UrlState::Skipped, Some(status), recrawl)?;
                if due.depth == 0 && state == HostState::Pending {
                    store.set_host_state(host, HostState::Excluded, None)?;
                    return Ok(HostState::Excluded);
                }
                return Ok(state);
            }
            Fetched::Unreachable => {
                self.stats.failed.fetch_add(1, Ordering::Relaxed);
                store.set_url_state(&due.url, UrlState::Failed, None, recrawl)?;
                return self.unreachable(host, state, due).await;
            }
        };
        let final_host = host_key(&url);
        if final_host.as_deref() != Some(host) {
            store.set_url_state(&due.url, UrlState::Skipped, Some(status), recrawl)?;
            if due.depth == 0 && state == HostState::Pending {
                if let Some(target) = final_host {
                    store.seed_hosts(&[(target, rank)])?;
                }
                store.set_host_state(host, HostState::Excluded, None)?;
                return Ok(HostState::Excluded);
            }
            return Ok(state);
        }
        let parsed = page::parse(&html, &url);
        let language = parsed.language();
        let state = match (state, language) {
            (HostState::Pending, Some(language)) => {
                store.set_host_state(host, HostState::Active, Some(language))?;
                HostState::Active
            }
            (HostState::Pending, None) => {
                store.set_url_state(&due.url, UrlState::Skipped, Some(status), recrawl)?;
                store.set_host_state(host, HostState::Excluded, None)?;
                return Ok(HostState::Excluded);
            }
            (state, _) => state,
        };
        let mut same_host = Vec::new();
        for link in &parsed.links {
            match host_key(link) {
                Some(target) if target == host => same_host.push(link.to_string()),
                Some(target) => *links.entry(target).or_default() += 1,
                None => {}
            }
        }
        if due.depth < crawl.max_depth {
            store.queue_urls(host, &same_host, due.depth + 1, crawl.pages_per_host)?;
        }
        let canonical_elsewhere = parsed.canonical.as_ref().is_some_and(|canonical| {
            canonical != &url && host_key(canonical).as_deref() == Some(host)
        });
        if canonical_elsewhere {
            let canonical = parsed
                .canonical
                .as_ref()
                .map(Url::to_string)
                .unwrap_or_default();
            store.queue_urls(host, &[canonical], due.depth, crawl.pages_per_host)?;
        }
        let indexable = !parsed.noindex && !canonical_elsewhere && language.is_some();
        let Some(language) = language.filter(|_| indexable) else {
            store.set_url_state(&due.url, UrlState::Skipped, Some(status), recrawl)?;
            return Ok(state);
        };
        self.documents
            .send(Document {
                excerpt: parsed.excerpt(),
                url: url.to_string(),
                host: host.to_string(),
                title: parsed.title,
                text: parsed.text,
                language,
                rank,
            })
            .await
            .context("indexer stopped")?;
        self.stats.indexed.fetch_add(1, Ordering::Relaxed);
        store.set_url_state(&due.url, UrlState::Fetched, Some(status), recrawl)?;
        store.count_indexed_page(host)?;
        Ok(state)
    }

    async fn unreachable(
        &self,
        host: &str,
        state: HostState,
        due: &DueUrl,
    ) -> anyhow::Result<HostState> {
        if due.depth != 0 || state != HostState::Pending {
            return Ok(state);
        }
        let schemes = &self.config.crawl.schemes;
        let current = schemes
            .iter()
            .position(|scheme| due.url.starts_with(&format!("{scheme}://")))
            .unwrap_or(0);
        if let Some(next) = self.root(host, current + 1) {
            self.store
                .queue_urls(host, &[next], 0, self.config.crawl.pages_per_host)?;
            return Ok(state);
        }
        let state = self.store.record_host_failure(host)?;
        if state != HostState::Excluded
            && let Some(first) = self.root(host, 0)
        {
            self.store
                .set_url_state(&first, UrlState::Queued, None, now() + RETRY_SECS)?;
        }
        Ok(state)
    }

    async fn fetch(&self, url: &str) -> anyhow::Result<Fetched> {
        let response = match self
            .client
            .get(url)
            .header(ACCEPT, "text/html")
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                tracing::debug!(url, "fetch failed: {error}");
                return Ok(Fetched::Unreachable);
            }
        };
        let status = response.status().as_u16();
        let html = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.to_ascii_lowercase().contains("text/html"));
        if !response.status().is_success() || !html {
            return Ok(Fetched::Unusable { status });
        }
        let final_url = response.url().clone();
        match read_capped(response, self.config.crawl.max_page_bytes).await {
            Ok(body) => Ok(Fetched::Page {
                url: final_url,
                status,
                html: String::from_utf8_lossy(&body).into_owned(),
            }),
            Err(error) => {
                tracing::debug!(url, "body failed: {error}");
                Ok(Fetched::Unreachable)
            }
        }
    }
}

async fn read_capped(mut response: reqwest::Response, limit: usize) -> anyhow::Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        let room = limit.saturating_sub(body.len());
        body.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if body.len() >= limit {
            break;
        }
    }
    Ok(body)
}
