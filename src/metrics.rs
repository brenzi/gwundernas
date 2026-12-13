use std::collections::HashMap;
use std::fmt::Write;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;

use crate::api::SearchStats;
use crate::config::Config;
use crate::crawl::{Stats, Totals};
use crate::deep::DeepStats;
use crate::index::SearchIndex;
use crate::store::Counts;

#[derive(Clone)]
pub struct Metrics {
    pub crawl: Arc<Stats>,
    pub search: Arc<SearchStats>,
    pub deep: Arc<DeepStats>,
    pub index: Arc<SearchIndex>,
    pub counts: Arc<RwLock<Option<Counts>>>,
    pub sizes: Arc<RwLock<Option<DataSizes>>>,
    pub cgroup: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Memory {
    charged: u64,
    anon: u64,
    active_file: u64,
    inactive_file: u64,
    limit: Option<u64>,
    swap: Option<u64>,
}

impl Memory {
    fn read(cgroup: &Path) -> Option<Memory> {
        let read = |name: &str| std::fs::read_to_string(cgroup.join(name)).ok();
        let number = |name: &str| read(name)?.trim().parse().ok();
        let stat = read("memory.stat")?;
        let field = |key: &str| {
            stat.lines()
                .find_map(|line| line.strip_prefix(key)?.strip_prefix(' '))?
                .parse()
                .ok()
        };
        Some(Memory {
            charged: number("memory.current")?,
            anon: field("anon")?,
            active_file: field("active_file")?,
            inactive_file: field("inactive_file")?,
            limit: number("memory.max"),
            swap: number("memory.swap.current"),
        })
    }
}

pub fn own_cgroup() -> Option<PathBuf> {
    cgroup_of(&std::fs::read_to_string("/proc/self/cgroup").ok()?)
}

fn cgroup_of(proc_cgroup: &str) -> Option<PathBuf> {
    let path = proc_cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))?;
    (!path.split('/').any(|part| part == "..")).then(|| Path::new("/sys/fs/cgroup").join(path))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataSizes {
    pub index: u64,
    pub state: u64,
}

impl DataSizes {
    pub fn measure(config: &Config) -> anyhow::Result<DataSizes> {
        let index = config.index_path();
        let index =
            directory_bytes(&index).with_context(|| format!("measuring {}", index.display()))?;
        let state = ["", "-wal", "-shm"]
            .into_iter()
            .map(|suffix| {
                let mut path = config.state_path().into_os_string();
                path.push(suffix);
                let path = PathBuf::from(path);
                file_bytes(std::fs::metadata(&path))
                    .with_context(|| format!("measuring {}", path.display()))
            })
            .sum::<anyhow::Result<u64>>()?;
        Ok(DataSizes { index, state })
    }
}

fn file_bytes(metadata: io::Result<std::fs::Metadata>) -> io::Result<u64> {
    match metadata {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

fn directory_bytes(path: &Path) -> io::Result<u64> {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    entries
        .map(|entry| {
            let entry = entry?;
            match entry.metadata() {
                Ok(metadata) if metadata.is_dir() => directory_bytes(&entry.path()),
                metadata => file_bytes(metadata),
            }
        })
        .sum()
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

pub async fn refresh<T: Send + Sync + 'static>(
    what: &'static str,
    every: Duration,
    into: Arc<RwLock<Option<T>>>,
    measure: impl FnOnce() -> anyhow::Result<T> + Clone + Send + 'static,
) {
    let mut ticker = tokio::time::interval(every);
    loop {
        ticker.tick().await;
        match tokio::task::spawn_blocking(measure.clone()).await {
            Ok(Ok(fresh)) => {
                if let Ok(mut slot) = into.write() {
                    *slot = Some(fresh);
                }
            }
            Ok(Err(error)) => tracing::warn!("{what} failed: {error:#}"),
            Err(error) => tracing::warn!("{what} failed: {error}"),
        }
    }
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn value(out: &mut String, name: &str, labels: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "{name}{labels} {value}");
}

fn labelled<K: std::fmt::Display, V: std::fmt::Display>(
    out: &mut String,
    name: &str,
    metric_type: &str,
    help: &str,
    label: &str,
    values: impl IntoIterator<Item = (K, V)>,
) {
    family(out, name, metric_type, help);
    for (key, sample) in values {
        value(out, name, &format!("{{{label}=\"{key}\"}}"), sample);
    }
}

fn by_state(out: &mut String, name: &str, help: &str, states: &HashMap<String, i64>) {
    let mut states: Vec<_> = states.iter().collect();
    states.sort();
    labelled(out, name, "gauge", help, "state", states);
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
        labelled(
            &mut out,
            "gwundernas_responses_total",
            "counter",
            "Page responses by HTTP status.",
            "status",
            statuses,
        );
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
        if let Some(sizes) = self.sizes.read().ok().and_then(|sizes| *sizes) {
            labelled(
                &mut out,
                "gwundernas_data_bytes",
                "gauge",
                "Bytes of files in the data directory by part, measured every few minutes.",
                "part",
                [("index", sizes.index), ("state", sizes.state)],
            );
        }
        if let Some(memory) = self.cgroup.as_deref().and_then(Memory::read) {
            family(
                &mut out,
                "gwundernas_memory_bytes",
                "gauge",
                "Memory charged to the process's cgroup (memory.current): anonymous memory, page cache of the files it read or wrote, and kernel memory.",
            );
            value(&mut out, "gwundernas_memory_bytes", "", memory.charged);
            labelled(
                &mut out,
                "gwundernas_memory_stat_bytes",
                "gauge",
                "Parts of that memory from memory.stat; docker stats shows gwundernas_memory_bytes minus inactive_file.",
                "kind",
                [
                    ("anon", memory.anon),
                    ("active_file", memory.active_file),
                    ("inactive_file", memory.inactive_file),
                ],
            );
            for (name, help, bytes) in [
                (
                    "gwundernas_memory_limit_bytes",
                    "Memory limit of the process's cgroup (memory.max).",
                    memory.limit,
                ),
                (
                    "gwundernas_memory_swap_bytes",
                    "Swap used by the process's cgroup (memory.swap.current).",
                    memory.swap,
                ),
            ] {
                if let Some(bytes) = bytes {
                    family(&mut out, name, "gauge", help);
                    value(&mut out, name, "", bytes);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metrics(cgroup: &Path) -> Metrics {
        let counts = Counts {
            hosts: HashMap::from([("active".to_string(), 3), ("pending".to_string(), 7)]),
            urls: HashMap::from([("queued".to_string(), 11)]),
        };
        Metrics {
            crawl: Arc::new(Stats::default()),
            search: Arc::new(SearchStats::default()),
            deep: Arc::new(DeepStats::default()),
            index: Arc::new(SearchIndex::in_memory().unwrap()),
            counts: Arc::new(RwLock::new(Some(counts))),
            sizes: Arc::new(RwLock::new(Some(DataSizes {
                index: 4096,
                state: 512,
            }))),
            cgroup: Some(cgroup.to_path_buf()),
        }
    }

    fn cgroup(max: &str, swap: Option<&str>) -> tempfile::TempDir {
        let cgroup = tempfile::tempdir().unwrap();
        let write =
            |name: &str, text: &str| std::fs::write(cgroup.path().join(name), text).unwrap();
        write("memory.current", "1000\n");
        write("memory.max", &format!("{max}\n"));
        write(
            "memory.stat",
            "anon 600\nfile 300\nkernel 50\nanon_thp 0\nactive_file 120\ninactive_file 180\nfile_mapped 200\n",
        );
        if let Some(swap) = swap {
            write("memory.swap.current", &format!("{swap}\n"));
        }
        cgroup
    }

    #[test]
    fn renders_the_text_format() {
        let limited = cgroup("25769803776", Some("4096"));
        let metrics = metrics(limited.path());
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
            "# TYPE gwundernas_data_bytes gauge",
            "gwundernas_data_bytes{part=\"index\"} 4096",
            "gwundernas_data_bytes{part=\"state\"} 512",
            "# TYPE gwundernas_memory_bytes gauge",
            "gwundernas_memory_bytes 1000",
            "# TYPE gwundernas_memory_stat_bytes gauge",
            "gwundernas_memory_stat_bytes{kind=\"anon\"} 600",
            "gwundernas_memory_stat_bytes{kind=\"active_file\"} 120",
            "gwundernas_memory_stat_bytes{kind=\"inactive_file\"} 180",
            "gwundernas_memory_limit_bytes 25769803776",
            "gwundernas_memory_swap_bytes 4096",
        ] {
            assert!(
                text.lines().any(|candidate| candidate == line),
                "{line} missing in\n{text}"
            );
        }
    }

    #[test]
    fn leaves_out_an_unset_limit_and_swap() {
        let unlimited = cgroup("max", None);
        let text = metrics(unlimited.path()).render();
        assert!(
            text.lines()
                .any(|line| line == "gwundernas_memory_bytes 1000")
        );
        assert!(!text.contains("gwundernas_memory_limit_bytes"), "{text}");
        assert!(!text.contains("gwundernas_memory_swap_bytes"), "{text}");
    }

    #[test]
    fn reads_the_memory_of_a_cgroup() {
        let limited = cgroup("2048", Some("0"));
        assert_eq!(
            Memory::read(limited.path()),
            Some(Memory {
                charged: 1000,
                anon: 600,
                active_file: 120,
                inactive_file: 180,
                limit: Some(2048),
                swap: Some(0),
            })
        );
        let unlimited = cgroup("max", None);
        let memory = Memory::read(unlimited.path()).unwrap();
        assert_eq!((memory.limit, memory.swap), (None, None));
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(Memory::read(empty.path()), None);
    }

    #[test]
    fn finds_the_own_cgroup() {
        assert_eq!(cgroup_of("0::/\n"), Some(PathBuf::from("/sys/fs/cgroup")));
        assert_eq!(
            cgroup_of("0::/system.slice/gwundernas.service\n"),
            Some(PathBuf::from(
                "/sys/fs/cgroup/system.slice/gwundernas.service"
            ))
        );
        assert_eq!(
            cgroup_of("12:memory:/docker/abc\n4:cpu:/docker/abc\n0::/docker/abc\n"),
            Some(PathBuf::from("/sys/fs/cgroup/docker/abc"))
        );
        assert_eq!(cgroup_of("4:memory:/docker/abc\n"), None);
        assert_eq!(cgroup_of("0::/../other/sub\n"), None);
    }

    #[test]
    fn measures_the_data_directory() {
        let data = tempfile::tempdir().unwrap();
        let config = Config {
            data_dir: data.path().to_path_buf(),
            ..Config::default()
        };
        assert_eq!(
            DataSizes::measure(&config).unwrap(),
            DataSizes { index: 0, state: 0 }
        );
        let segments = config.index_path().join("segments");
        std::fs::create_dir_all(&segments).unwrap();
        std::fs::write(config.index_path().join("meta.json"), [0; 10]).unwrap();
        std::fs::write(segments.join("a.idx"), [0; 20]).unwrap();
        std::fs::write(config.state_path(), [0; 7]).unwrap();
        std::fs::write(data.path().join("state.sqlite-wal"), [0; 3]).unwrap();
        std::fs::write(data.path().join("unrelated"), [0; 100]).unwrap();
        assert_eq!(
            DataSizes::measure(&config).unwrap(),
            DataSizes {
                index: 30,
                state: 10
            }
        );
    }

    #[tokio::test]
    async fn refresh_keeps_the_last_measurement() {
        let slot = Arc::new(RwLock::new(None));
        let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let measure = {
            let calls = Arc::clone(&calls);
            move || match calls.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(7),
                _ => Err(anyhow::anyhow!("unavailable")),
            }
        };
        let refreshing = tokio::spawn(refresh(
            "testing",
            Duration::from_millis(10),
            Arc::clone(&slot),
            measure,
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::SeqCst) < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        refreshing.abort();
        assert_eq!(*slot.read().unwrap(), Some(7));
    }
}
