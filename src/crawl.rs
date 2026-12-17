use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{ACCEPT, CONTENT_TYPE, RETRY_AFTER};
use texting_robots::Robot;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use url::{Host, Url};

use crate::config::{AddressFamily, Config};
use crate::index::{Document, IndexOp};
use crate::page::{self, Parsed, host_key};
use crate::store::{DueUrl, HostState, Source, Store, UrlState};

const ROBOTS_MAX_AGE_SECS: i64 = 86_400;
const ROBOTS_MAX_BYTES: usize = 500_000;
const MAX_CRAWL_DELAY_SECS: f32 = 60.0;
const RETRY_SECS: i64 = 3_600;
const MIN_BACK_OFF_SECS: i64 = 60;
const MAX_BACK_OFF_SECS: i64 = 86_400;
const FAILED_RETRY_SECS: i64 = 86_400;
const OUTAGE_SECS: i64 = 300;
const OUTAGE_WAIT_SECS: i64 = 600;
const CLAIM_BATCH: usize = 1_000;
const IDLE_WAIT: Duration = Duration::from_secs(1);
const IDLE_HORIZON_SECS: i64 = 10;
const DOWNLOAD_READ_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_REDIRECTS: usize = 5;
const ROBOT_NAME: &str = "gwundernas";
const TURNS_KEPT: usize = 10_000;
const WEIGHTS_MAX_AGE: Duration = Duration::from_secs(600);
const URLS_KEPT_PER_SHARED_PAGE: u32 = 4;

#[derive(Default)]
pub struct Stats {
    pub sessions: AtomicU64,
    pub robots: AtomicU64,
    pub fetched: AtomicU64,
    pub indexed: AtomicU64,
    pub failed: AtomicU64,
    pub request_ms: AtomicU64,
    pub response_bytes: AtomicU64,
    statuses: Mutex<std::collections::BTreeMap<u16, u64>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Totals {
    pub sessions: u64,
    pub robots: u64,
    pub fetched: u64,
    pub indexed: u64,
    pub failed: u64,
    pub request_ms: u64,
    pub response_bytes: u64,
    pub statuses: std::collections::BTreeMap<u16, u64>,
}

impl Stats {
    fn add_request_time(&self, started: std::time::Instant) {
        self.request_ms
            .fetch_add(crate::elapsed_ms(started), Ordering::Relaxed);
    }

    fn add_response(&self, status: u16, bytes: usize) {
        self.response_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        if let Ok(mut statuses) = self.statuses.lock() {
            *statuses.entry(status).or_default() += 1;
        }
    }

    pub fn totals(&self) -> Totals {
        Totals {
            sessions: self.sessions.load(Ordering::Relaxed),
            robots: self.robots.load(Ordering::Relaxed),
            fetched: self.fetched.load(Ordering::Relaxed),
            indexed: self.indexed.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            request_ms: self.request_ms.load(Ordering::Relaxed),
            response_bytes: self.response_bytes.load(Ordering::Relaxed),
            statuses: self
                .statuses
                .lock()
                .map(|statuses| statuses.clone())
                .unwrap_or_default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finish {
    OnStop,
    WhenIdle,
}

#[derive(Debug)]
pub struct IndexerStopped;

pub struct Crawler {
    config: Arc<Config>,
    store: Arc<Store>,
    pub fetcher: Arc<Fetcher>,
    index: mpsc::Sender<IndexOp>,
    schedule: Mutex<Schedule>,
    total_weight: Mutex<Option<(f64, Instant)>>,
}

#[derive(Default)]
struct Outlinks {
    hosts: HashMap<String, u32>,
    urls: HashMap<String, String>,
}

pub struct Fetcher {
    config: Arc<Config>,
    store: Arc<Store>,
    client: reqwest::Client,
    last_response: AtomicI64,
    parses: tokio::sync::Semaphore,
    turns: Mutex<HashMap<String, Instant>>,
    pub stats: Arc<Stats>,
}

#[derive(Default)]
struct Schedule {
    queue: VecDeque<String>,
    claimed: HashSet<String>,
    empty_until: i64,
}

pub(crate) enum Robots {
    Rules(Box<Robot>),
    Unparseable,
    Unavailable,
    Unreachable,
}

pub(crate) enum Fetched {
    Page {
        url: Url,
        status: u16,
        html: String,
        robots: Vec<String>,
    },
    Refused {
        url: Url,
        status: u16,
    },
    BackOff {
        until: i64,
    },
    Unreachable,
}

pub(crate) enum Turn {
    Claimed(Instant),
    Busy(Instant),
}

struct Visit {
    state: HostState,
    back_off: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub struct AddressPolicy {
    pub public_only: bool,
    pub family: AddressFamily,
}

impl std::fmt::Display for IndexerStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the indexer stopped")
    }
}

impl std::error::Error for IndexerStopped {}

impl Resolve for AddressPolicy {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        let policy = *self;
        Box::pin(async move {
            let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|address| policy.admits(address.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(format!("{host} has no address the crawler may use").into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

impl AddressPolicy {
    pub fn of(config: &Config) -> AddressPolicy {
        AddressPolicy {
            public_only: !config.crawl.allow_private_addresses,
            family: config.crawl.address_family,
        }
    }

    pub fn admits(self, ip: IpAddr) -> bool {
        let family = match self.family {
            AddressFamily::Any => true,
            AddressFamily::Ipv4 => ip.is_ipv4(),
            AddressFamily::Ipv6 => ip.is_ipv6(),
        };
        family && (!self.public_only || is_public(ip))
    }

    pub fn admits_url(self, url: &Url) -> bool {
        match url.host() {
            Some(Host::Domain(domain)) => {
                let domain = domain.trim_end_matches('.').to_ascii_lowercase();
                !self.public_only || (domain != "localhost" && !domain.ends_with(".localhost"))
            }
            Some(Host::Ipv4(v4)) => self.admits(IpAddr::V4(v4)),
            Some(Host::Ipv6(v6)) => self.admits(IpAddr::V6(v6)),
            None => false,
        }
    }
}

pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || a == 0
                || a >= 240
                || (a == 100 && (64..128).contains(&b))
                || (a == 192 && b == 0 && c == 0)
                || (a == 198 && (b == 18 || b == 19)))
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public(IpAddr::V4(v4));
            }
            let [first, second, ..] = v6.segments();
            !(v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || first & 0xfe00 == 0xfc00
                || first & 0xffc0 == 0xfe80
                || first & 0xffc0 == 0xfec0
                || (first == 0x2001 && second == 0x0db8))
        }
    }
}

fn base_client(config: &Config) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .user_agent(config.user_agent())
        .connect_timeout(Duration::from_secs(config.crawl.timeout_secs.min(10)))
        .no_proxy()
}

pub fn download_client(config: &Config) -> anyhow::Result<reqwest::Client> {
    Ok(base_client(config)
        .read_timeout(DOWNLOAD_READ_TIMEOUT)
        .build()?)
}

fn crawl_client(config: &Config) -> anyhow::Result<reqwest::Client> {
    let builder = base_client(config)
        .timeout(Duration::from_secs(config.crawl.timeout_secs))
        .pool_max_idle_per_host(1);
    let policy = AddressPolicy::of(config);
    Ok(builder
        .dns_resolver(policy)
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= MAX_REDIRECTS {
                attempt.error("too many redirects")
            } else if policy.admits_url(attempt.url()) {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }))
        .build()?)
}

fn weight(rank: f32) -> f64 {
    10f64.powf((1.0 - 1.0 / f64::from(rank)) / 2.0)
}

fn share(page_budget: u64, rank: f32, total: f64) -> u32 {
    let weight = weight(rank);
    ((page_budget as f64 * weight / total.max(weight)) as u32).max(1)
}

fn seconds(duration: Duration) -> i64 {
    duration.as_secs_f64().ceil() as i64
}

fn next_visit_secs(delay: Duration) -> i64 {
    if delay.is_zero() {
        0
    } else {
        seconds(delay) + 1
    }
}

fn unix_seconds(at: Instant) -> i64 {
    now() + seconds(at.saturating_duration_since(Instant::now()))
}

fn instant(unix_seconds: i64) -> Instant {
    Instant::now() + Duration::from_secs(u64::try_from(unix_seconds - now()).unwrap_or_default())
}

impl Crawler {
    pub fn new(
        config: Arc<Config>,
        store: Arc<Store>,
        index: mpsc::Sender<IndexOp>,
    ) -> anyhow::Result<Crawler> {
        Ok(Crawler {
            fetcher: Arc::new(Fetcher::new(Arc::clone(&config), Arc::clone(&store))?),
            config,
            store,
            index,
            schedule: Mutex::new(Schedule::default()),
            total_weight: Mutex::default(),
        })
    }

    pub async fn run(
        self: Arc<Self>,
        stop: watch::Receiver<bool>,
        finish: Finish,
    ) -> anyhow::Result<()> {
        let mut workers = tokio::task::JoinSet::new();
        for _ in 0..self.config.crawl.workers.max(1) {
            workers.spawn(Arc::clone(&self).work(stop.clone(), finish));
        }
        while let Some(worker) = workers.join_next().await {
            if let Err(error) = worker
                .map_err(anyhow::Error::from)
                .and_then(|result| result)
            {
                workers.abort_all();
                return Err(error);
            }
        }
        Ok(())
    }

    async fn work(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        finish: Finish,
    ) -> anyhow::Result<()> {
        while !*stop.borrow() {
            let Some(host) = self.claim()? else {
                if finish == Finish::WhenIdle && self.idle()? {
                    return Ok(());
                }
                tokio::select! {
                    _ = tokio::time::sleep(IDLE_WAIT) => {}
                    _ = stop.changed() => {}
                }
                continue;
            };
            self.fetcher.stats.sessions.fetch_add(1, Ordering::Relaxed);
            let result = self.session(&host, &stop).await;
            self.release(&host);
            if let Err(error) = result {
                self.store.postpone_host(&host, now() + RETRY_SECS)?;
                if error.is::<IndexerStopped>() {
                    return Err(error);
                }
                tracing::warn!(host, "session failed: {error:#}");
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    fn claim(&self) -> anyhow::Result<Option<String>> {
        let mut schedule = self
            .schedule
            .lock()
            .map_err(|_| anyhow::anyhow!("schedule lock poisoned"))?;
        let mut refilled = false;
        loop {
            while let Some(host) = schedule.queue.pop_front() {
                if schedule.claimed.contains(&host) {
                    continue;
                }
                let due = self
                    .store
                    .host(&host)?
                    .is_some_and(|row| row.state != HostState::Excluded && row.next_fetch <= now());
                if due {
                    schedule.claimed.insert(host.clone());
                    return Ok(Some(host));
                }
            }
            if refilled || schedule.empty_until > now() {
                return Ok(None);
            }
            let due = self.store.due_hosts(now(), CLAIM_BATCH)?;
            let fresh: Vec<String> = due
                .into_iter()
                .filter(|host| !schedule.claimed.contains(host))
                .collect();
            if fresh.is_empty() {
                schedule.empty_until = now() + seconds(IDLE_WAIT);
                return Ok(None);
            }
            schedule.queue.extend(fresh);
            refilled = true;
        }
    }

    fn release(&self, host: &str) {
        if let Ok(mut schedule) = self.schedule.lock() {
            schedule.claimed.remove(host);
        }
    }

    fn idle(&self) -> anyhow::Result<bool> {
        let claimed = self
            .schedule
            .lock()
            .map(|schedule| schedule.claimed.len())
            .unwrap_or_default();
        let soon = self
            .store
            .earliest_due()?
            .is_some_and(|due| due <= now() + IDLE_HORIZON_SECS);
        Ok(claimed == 0 && !soon)
    }

    fn root(&self, host: &str, scheme_index: usize) -> Option<String> {
        self.config
            .crawl
            .schemes
            .get(scheme_index)
            .map(|scheme| format!("{}://{host}/", scheme.as_str()))
    }

    async fn exclude(&self, host: &str) -> anyhow::Result<()> {
        self.store.set_host_state(host, HostState::Excluded)?;
        self.store.prune(host, 0)?;
        self.send(IndexOp::DeleteHost(host.to_string())).await
    }

    async fn send(&self, op: IndexOp) -> anyhow::Result<()> {
        self.index.send(op).await.map_err(|_| IndexerStopped)?;
        Ok(())
    }

    async fn session(&self, host: &str, stop: &watch::Receiver<bool>) -> anyhow::Result<()> {
        let crawl = &self.config.crawl;
        let store = &self.store;
        let Some(row) = store.host(host)? else {
            return Ok(());
        };
        let admitted = Url::parse(&format!("http://{host}/"))
            .is_ok_and(|url| AddressPolicy::of(&self.config).admits_url(&url));
        if !admitted {
            self.exclude(host).await?;
            return Ok(());
        }
        let robot = match self.fetcher.robots(host).await? {
            Robots::Rules(robot) => robot,
            Robots::Unparseable => {
                self.exclude(host).await?;
                return Ok(());
            }
            Robots::Unavailable => {
                store.postpone_host(host, now() + RETRY_SECS)?;
                return Ok(());
            }
            Robots::Unreachable if self.fetcher.outage() => {
                store.postpone_host(host, now() + OUTAGE_WAIT_SECS)?;
                return Ok(());
            }
            Robots::Unreachable => {
                if store.record_host_failure(host)? == HostState::Excluded {
                    self.exclude(host).await?;
                }
                store.postpone_host(host, now() + RETRY_SECS)?;
                return Ok(());
            }
        };
        let delay = self.fetcher.delay(&robot);
        let share = self.host_share(row.rank)?;
        for url in store.evict(host, share)? {
            self.send(IndexOp::Delete(url)).await?;
        }
        if !store.has_root(host)? {
            if !robot.allowed("/") {
                self.exclude(host).await?;
                return Ok(());
            }
            let root = self.root(host, 0).context("no scheme configured")?;
            store.queue_urls(host, &[root], 0)?;
        }
        let mut state = row.state;
        let mut outlinks = Outlinks::default();
        let mut earliest = now() + seconds(delay);
        let mut stop = stop.clone();
        for due in store.due_urls(host, now(), share, crawl.session_pages)? {
            if !robot.allowed(&due.url) {
                if state == HostState::Pending {
                    self.exclude(host).await?;
                    return Ok(());
                }
                self.skip(&due, None, None).await?;
                continue;
            }
            let start = match self.fetcher.claim_turn(host, delay, delay) {
                Turn::Claimed(start) => start,
                Turn::Busy(free) => {
                    earliest = earliest.max(unix_seconds(free));
                    break;
                }
            };
            tokio::select! {
                _ = tokio::time::sleep_until(start) => {}
                _ = stop.changed() => break,
            }
            if *stop.borrow() {
                break;
            }
            let visit = self
                .visit(host, row.rank, state, delay, &due, &mut outlinks)
                .await?;
            state = visit.state;
            if let Some(until) = visit.back_off {
                earliest = until;
                break;
            }
            if state == HostState::Excluded {
                break;
            }
        }
        store.add_host_links(host, &outlinks.hosts)?;
        store.add_referrers(host, &outlinks.urls)?;
        store.prune(host, share.saturating_mul(URLS_KEPT_PER_SHARED_PAGE))?;
        store.schedule_host(
            host,
            earliest.max(now() + next_visit_secs(delay)),
            now() + crawl.recrawl_secs(),
            share,
        )?;
        Ok(())
    }

    fn host_share(&self, rank: f32) -> anyhow::Result<u32> {
        let mut measured = self
            .total_weight
            .lock()
            .map_err(|_| anyhow::anyhow!("total weight lock poisoned"))?;
        let total = match *measured {
            Some((total, at)) if at.elapsed() < WEIGHTS_MAX_AGE => total,
            _ => {
                let total = self.store.ranks()?.into_iter().map(weight).sum();
                *measured = Some((total, Instant::now()));
                total
            }
        };
        Ok(share(self.config.crawl.page_budget, rank, total))
    }

    async fn skip(
        &self,
        due: &DueUrl,
        status: Option<u16>,
        reached: Option<&Url>,
    ) -> anyhow::Result<()> {
        self.store.set_url_state(
            &due.url,
            UrlState::Skipped,
            status,
            now() + self.config.crawl.recrawl_secs(),
        )?;
        self.send(IndexOp::Delete(due.url.clone())).await?;
        match reached.map(Url::to_string) {
            Some(reached) if reached != due.url => self.send(IndexOp::Delete(reached)).await,
            _ => Ok(()),
        }
    }

    async fn visit(
        &self,
        host: &str,
        rank: f32,
        state: HostState,
        delay: Duration,
        due: &DueUrl,
        outlinks: &mut Outlinks,
    ) -> anyhow::Result<Visit> {
        let crawl = &self.config.crawl;
        let store = &self.store;
        let pending_root = due.depth == 0 && state == HostState::Pending;
        let stay = |state| {
            Ok(Visit {
                state,
                back_off: None,
            })
        };
        let fetched = self.fetcher.fetch(host, &due.url, delay).await;
        let (url, status, html, robots_header) = match fetched {
            Fetched::Unreachable => return self.unreachable(host, state, due).await,
            Fetched::BackOff { until } => {
                store.requeue_url(&due.url, host, due.depth, until)?;
                return Ok(Visit {
                    state,
                    back_off: Some(until),
                });
            }
            Fetched::Refused { status, .. } if status >= 500 => {
                return self.unreachable(host, state, due).await;
            }
            Fetched::Refused { url, status } => {
                self.skip(due, Some(status), Some(&url)).await?;
                if pending_root {
                    self.exclude(host).await?;
                    return stay(HostState::Excluded);
                }
                return stay(state);
            }
            Fetched::Page {
                url,
                status,
                html,
                robots,
            } => (url, status, html, robots),
        };
        store.clear_host_failures(host)?;
        let final_host = host_key(&url);
        if final_host.as_deref() != Some(host) {
            self.skip(due, Some(status), None).await?;
            if pending_root {
                if let Some(target) = final_host {
                    store.insert_hosts(&[(target, rank)], Source::Discovered)?;
                }
                self.exclude(host).await?;
                return stay(HostState::Excluded);
            }
            return stay(state);
        }
        if url.as_str() != due.url {
            store.move_url(host, &due.url, url.as_str(), due.depth)?;
            self.skip(due, Some(status), None).await?;
            return stay(state);
        }
        let parsed = self.fetcher.parse(html, &url, robots_header).await?;
        let language = parsed.language();
        let state = match (state, language) {
            (HostState::Pending, Some(_)) => {
                store.set_host_state(host, HostState::Active)?;
                HostState::Active
            }
            (HostState::Pending, None) => {
                let alternate = parsed
                    .alternates
                    .iter()
                    .find(|(_, alternate)| host_key(alternate).as_deref() == Some(host));
                self.skip(due, Some(status), Some(&url)).await?;
                let Some((_, alternate)) = alternate else {
                    self.exclude(host).await?;
                    return stay(HostState::Excluded);
                };
                store.set_host_state(host, HostState::Active)?;
                store.queue_urls(host, &[alternate.to_string()], 0)?;
                return stay(HostState::Active);
            }
            (state, _) => state,
        };
        let mut same_host = Vec::new();
        for link in &parsed.links {
            match host_key(link) {
                Some(target) if target == host => same_host.push(link.to_string()),
                Some(target) => {
                    *outlinks.hosts.entry(target.clone()).or_default() += 1;
                    outlinks.urls.insert(link.to_string(), target);
                }
                None => {}
            }
        }
        if due.depth < crawl.max_depth {
            store.queue_urls(host, &same_host, due.depth + 1)?;
        }
        let canonical = parsed
            .canonical
            .as_ref()
            .filter(|canonical| *canonical != &url && host_key(canonical).as_deref() == Some(host));
        if let Some(canonical) = canonical {
            store.move_url(host, &due.url, canonical.as_str(), due.depth)?;
        }
        let Some(language) = language.filter(|_| !parsed.noindex && canonical.is_none()) else {
            self.skip(due, Some(status), Some(&url)).await?;
            return stay(state);
        };
        self.send(IndexOp::Put(Document {
            excerpt: parsed.excerpt(),
            url: url.to_string(),
            host: host.to_string(),
            title: parsed.title,
            text: parsed.text,
            language,
            rank,
        }))
        .await?;
        self.fetcher.stats.indexed.fetch_add(1, Ordering::Relaxed);
        store.set_url_state(
            &due.url,
            UrlState::Fetched,
            Some(status),
            now() + crawl.recrawl_secs(),
        )?;
        stay(state)
    }

    async fn unreachable(
        &self,
        host: &str,
        state: HostState,
        due: &DueUrl,
    ) -> anyhow::Result<Visit> {
        let store = &self.store;
        if self.fetcher.outage() {
            let until = now() + OUTAGE_WAIT_SECS;
            store.requeue_url(&due.url, host, due.depth, until)?;
            return Ok(Visit {
                state,
                back_off: Some(until),
            });
        }
        if !(due.depth == 0 && state == HostState::Pending) {
            store.set_url_state(&due.url, UrlState::Failed, None, now() + FAILED_RETRY_SECS)?;
            return Ok(Visit {
                state,
                back_off: None,
            });
        }
        store.forget_url(&due.url)?;
        let schemes = &self.config.crawl.schemes;
        let current = schemes
            .iter()
            .position(|scheme| due.url.starts_with(&format!("{}://", scheme.as_str())))
            .unwrap_or(0);
        if let Some(next) = self.root(host, current + 1) {
            store.requeue_url(&next, host, 0, now())?;
            return Ok(Visit {
                state,
                back_off: None,
            });
        }
        let state = store.record_host_failure(host)?;
        if state == HostState::Excluded {
            self.exclude(host).await?;
            return Ok(Visit {
                state,
                back_off: None,
            });
        }
        let until = now() + RETRY_SECS;
        let first = self.root(host, 0).context("no scheme configured")?;
        store.requeue_url(&first, host, 0, until)?;
        Ok(Visit {
            state,
            back_off: Some(until),
        })
    }
}

impl Fetcher {
    pub fn new(config: Arc<Config>, store: Arc<Store>) -> anyhow::Result<Fetcher> {
        Ok(Fetcher {
            client: crawl_client(&config)?,
            config,
            store,
            last_response: AtomicI64::new(0),
            parses: tokio::sync::Semaphore::new(
                std::thread::available_parallelism().map_or(4, |cores| cores.get()),
            ),
            turns: Mutex::default(),
            stats: Arc::default(),
        })
    }

    fn outage(&self) -> bool {
        now() - self.last_response.load(Ordering::Relaxed) > OUTAGE_SECS
    }

    pub(crate) fn admits(&self, url: &Url) -> bool {
        AddressPolicy::of(&self.config).admits_url(url)
    }

    pub(crate) fn delay(&self, robot: &Robot) -> Duration {
        robot
            .delay
            .map(|seconds| Duration::from_secs_f32(seconds.clamp(0.0, MAX_CRAWL_DELAY_SECS)))
            .unwrap_or_default()
            .max(self.config.crawl.host_delay())
    }

    fn turns(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        self.turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn is_free(&self, host: &str) -> bool {
        self.turns()
            .get(host)
            .is_none_or(|free| *free <= Instant::now())
    }

    pub(crate) fn claim_turn(&self, host: &str, delay: Duration, wait: Duration) -> Turn {
        let now = Instant::now();
        let mut turns = self.turns();
        let free = turns.get(host).map_or(now, |free| (*free).max(now));
        if free > now + wait {
            return Turn::Busy(free);
        }
        let timeout = Duration::from_secs(self.config.crawl.timeout_secs);
        turns.insert(host.to_string(), free + timeout + delay);
        if turns.len() > TURNS_KEPT {
            turns.retain(|_, free| *free > now);
        }
        Turn::Claimed(free)
    }

    fn back_off(&self, host: &str) {
        let until = instant(now() + RETRY_SECS);
        let mut turns = self.turns();
        let free = turns.entry(host.to_string()).or_insert(until);
        *free = (*free).max(until);
    }

    pub(crate) async fn robots(&self, host: &str) -> anyhow::Result<Robots> {
        let text = match self.store.robots(host)? {
            Some(cached) if now() - cached.fetched < ROBOTS_MAX_AGE_SECS => cached.text,
            _ => {
                let mut response = None;
                for scheme in &self.config.crawl.schemes {
                    let url = format!("{}://{host}/robots.txt", scheme.as_str());
                    self.stats.robots.fetch_add(1, Ordering::Relaxed);
                    let started = std::time::Instant::now();
                    let sent = self.client.get(&url).send().await;
                    self.stats.add_request_time(started);
                    match sent {
                        Ok(answer) => {
                            response = Some(answer);
                            break;
                        }
                        Err(error) => tracing::debug!(url, "robots.txt unreachable: {error}"),
                    }
                }
                let Some(response) = response else {
                    return Ok(Robots::Unreachable);
                };
                self.last_response.store(now(), Ordering::Relaxed);
                let status = response.status();
                if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    self.back_off(host);
                    return Ok(Robots::Unavailable);
                }
                let text = if status.is_success() {
                    match read_capped(response, ROBOTS_MAX_BYTES).await {
                        Ok(body) => {
                            self.stats
                                .response_bytes
                                .fetch_add(body.len() as u64, Ordering::Relaxed);
                            String::from_utf8_lossy(&body).into_owned()
                        }
                        Err(error) => {
                            tracing::debug!(host, "robots.txt body failed: {error}");
                            self.back_off(host);
                            return Ok(Robots::Unavailable);
                        }
                    }
                } else {
                    String::new()
                };
                self.store.set_robots(host, &text, now())?;
                text
            }
        };
        Ok(match Robot::new(ROBOT_NAME, text.as_bytes()) {
            Ok(robot) => Robots::Rules(Box::new(robot)),
            Err(_) => Robots::Unparseable,
        })
    }

    pub(crate) async fn fetch(&self, host: &str, url: &str, delay: Duration) -> Fetched {
        let started = std::time::Instant::now();
        let fetched = self.request(url).await;
        self.stats.fetched.fetch_add(1, Ordering::Relaxed);
        self.stats.add_request_time(started);
        if matches!(
            fetched,
            Fetched::Unreachable | Fetched::Refused { status: 500.., .. }
        ) {
            self.stats.failed.fetch_add(1, Ordering::Relaxed);
        }
        let free = Instant::now() + delay;
        let free = match &fetched {
            Fetched::BackOff { until } => instant(*until).max(free),
            _ => free,
        };
        self.turns().insert(host.to_string(), free);
        fetched
    }

    async fn request(&self, url: &str) -> Fetched {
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
                return Fetched::Unreachable;
            }
        };
        self.last_response.store(now(), Ordering::Relaxed);
        let status = response.status().as_u16();
        let header = |name| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        if status == 429 || status == 503 {
            self.stats.add_response(status, 0);
            let wait = header(RETRY_AFTER)
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(RETRY_SECS)
                .clamp(MIN_BACK_OFF_SECS, MAX_BACK_OFF_SECS);
            return Fetched::BackOff {
                until: now() + wait,
            };
        }
        let content_type = header(CONTENT_TYPE);
        let html = content_type
            .as_deref()
            .is_some_and(|value| value.to_ascii_lowercase().contains("text/html"));
        if !response.status().is_success() || !html {
            self.stats.add_response(status, 0);
            return Fetched::Refused {
                url: response.url().clone(),
                status,
            };
        }
        let robots = response
            .headers()
            .get_all("x-robots-tag")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_string)
            .collect();
        let final_url = response.url().clone();
        match read_capped(response, self.config.crawl.max_page_bytes).await {
            Ok(body) => {
                self.stats.add_response(status, body.len());
                Fetched::Page {
                    url: final_url,
                    status,
                    html: page::decode(&body, content_type.as_deref()),
                    robots,
                }
            }
            Err(error) => {
                tracing::debug!(url, "body failed: {error}");
                Fetched::Unreachable
            }
        }
    }

    pub(crate) async fn parse(
        &self,
        html: String,
        url: &Url,
        robots: Vec<String>,
    ) -> anyhow::Result<Parsed> {
        let _permit = self.parses.acquire().await?;
        let url = url.clone();
        Ok(tokio::task::spawn_blocking(move || page::parse(&html, &url, &robots)).await?)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shares_grow_with_rank_and_fill_the_budget() {
        let ranks: Vec<f32> = (1..=10_000).map(crate::seed::rank).collect();
        let total: f64 = ranks.iter().copied().map(weight).sum();
        let shares: Vec<u32> = ranks
            .iter()
            .map(|rank| share(1_000_000, *rank, total))
            .collect();
        assert!(shares.windows(2).all(|pair| pair[0] >= pair[1]));
        let sum: u64 = shares.iter().copied().map(u64::from).sum();
        assert!((990_000..=1_000_000).contains(&sum), "{sum}");
        assert_eq!(share(1_000_000, 0.5, 0.0), 1_000_000);
        assert_eq!(share(10, 0.15, total), 1);
    }

    #[test]
    fn tells_public_addresses_apart() {
        for private in [
            "127.0.0.1",
            "10.1.2.3",
            "192.168.1.1",
            "172.16.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "::1",
            "fd00::1",
            "fe80::1",
            "::ffff:10.0.0.1",
        ] {
            assert!(!is_public(private.parse().unwrap()), "{private}");
        }
        for public in [
            "8.8.8.8",
            "193.0.14.129",
            "2a00:1450:4001::200e",
            "::ffff:8.8.8.8",
        ] {
            assert!(is_public(public.parse().unwrap()), "{public}");
        }
        let public = AddressPolicy {
            public_only: true,
            family: AddressFamily::Any,
        };
        let url = |text: &str| Url::parse(text).unwrap();
        assert!(!public.admits_url(&url("http://localhost:8080/")));
        assert!(!public.admits_url(&url("http://api.localhost/")));
        assert!(!public.admits_url(&url("http://[::1]/")));
        assert!(public.admits_url(&url("https://example.org/")));
        let ipv4 = AddressPolicy {
            public_only: true,
            family: AddressFamily::Ipv4,
        };
        assert!(ipv4.admits("8.8.8.8".parse().unwrap()));
        assert!(!ipv4.admits("2a00:1450:4001::200e".parse().unwrap()));
        assert!(!ipv4.admits_url(&url("http://[2a00:1450:4001::200e]/")));
        assert!(ipv4.admits_url(&url("https://example.org/")));
    }
}
