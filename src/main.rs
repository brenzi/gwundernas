use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tokio::sync::{mpsc, watch};

use gwundernas::api::{Api, SearchStats, router};
use gwundernas::config::Config;
use gwundernas::crawl::{self, Crawler, Finish, Stats, Totals};
use gwundernas::deep::DeepSearch;
use gwundernas::index::{SearchIndex, run_indexer};
use gwundernas::metrics::{self, DataSizes, Metrics};
use gwundernas::page::Language;
use gwundernas::store::{Source, Store};
use gwundernas::{normalize_hosts, seed};

const DOCUMENT_QUEUE: usize = 1024;
const PROGRESS_EVERY: Duration = Duration::from_secs(60);
const MEASURE_EVERY: Duration = Duration::from_secs(300);

#[derive(Parser)]
#[command(version, about = "A web crawler and search index for SearXNG")]
struct Cli {
    #[arg(long, short, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Seed {
        source: String,
        #[arg(long, default_value_t = 1_000_000)]
        top: usize,
    },
    Add {
        #[arg(required = true)]
        hosts: Vec<String>,
    },
    Run,
    Search {
        #[arg(required = true)]
        query: Vec<String>,
        #[arg(long)]
        lang: Option<String>,
        #[arg(long, default_value_t = 1)]
        page: usize,
    },
    Status,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,html5ever=error")),
        )
        .init();
    let cli = Cli::parse();
    let config = Config::load(cli.config.as_deref())?;
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating {}", config.data_dir.display()))?;
    match cli.command {
        Command::Seed { source, top } => seed_hosts(&config, &source, top).await,
        Command::Add { hosts } => {
            Store::open(&config.state_path())?.add_hosts(&normalize_hosts(&hosts)?)?;
            println!("added {} hosts", hosts.len());
            Ok(())
        }
        Command::Run => run(config).await,
        Command::Search { query, lang, page } => {
            let index = SearchIndex::open(&config.index_path())?;
            let language = lang.as_deref().and_then(Language::from_code);
            for result in index.search(&query.join(" "), language, page)? {
                println!(
                    "{:.3}  {}\n       {}\n       {}",
                    result.score, result.url, result.title, result.content
                );
            }
            Ok(())
        }
        Command::Status => {
            let store = Store::open(&config.state_path())?;
            let index = SearchIndex::open(&config.index_path())?;
            let counts = store.counts()?;
            println!(
                "{}",
                serde_json::json!({"documents": index.documents(), "hosts": counts.hosts, "urls": counts.urls})
            );
            Ok(())
        }
    }
}

async fn seed_hosts(config: &Config, source: &str, top: usize) -> anyhow::Result<()> {
    let hosts = if source.starts_with("http://") || source.starts_with("https://") {
        seed::download(&crawl::download_client(config)?, source, top).await?
    } else {
        let file = std::fs::File::open(source).with_context(|| format!("opening {source}"))?;
        seed::read(file, source.ends_with(".gz"), top)?
    };
    let inserted = Store::open(&config.state_path())?.insert_hosts(&hosts, Source::Seed)?;
    println!("read {} hosts, {inserted} new", hosts.len());
    Ok(())
}

async fn run(config: Config) -> anyhow::Result<()> {
    let config = Arc::new(config);
    let store = Arc::new(Store::open(&config.state_path())?);
    let index = Arc::new(SearchIndex::open(&config.index_path())?);
    let writer = index.writer(config.index.writer_memory_mb)?;
    let (operations, received) = mpsc::channel(DOCUMENT_QUEUE);
    let indexer = tokio::spawn(run_indexer(
        Arc::clone(&index),
        writer,
        received,
        Duration::from_secs(config.index.commit_secs),
    ));
    let crawler = Arc::new(Crawler::new(
        Arc::clone(&config),
        Arc::clone(&store),
        operations,
    )?);
    let (stop, stopped) = watch::channel(false);
    let (crawl_ended, crawl_end) = tokio::sync::oneshot::channel::<()>();
    let crawling = tokio::spawn({
        let crawler = Arc::clone(&crawler);
        async move {
            let result = crawler.run(stopped, Finish::OnStop).await;
            let _ = crawl_ended.send(());
            result
        }
    });
    let progress = tokio::spawn(report_progress(Arc::clone(&crawler.fetcher.stats)));
    let search_stats = Arc::new(SearchStats::default());
    let deep =
        DeepSearch::new(&config, Arc::clone(&index), Arc::clone(&crawler.fetcher))?.map(Arc::new);
    let deep_stats = deep
        .as_ref()
        .map_or_else(Arc::default, |deep| Arc::clone(&deep.stats));
    let metrics_server = match &config.metrics_listen {
        Some(address) => {
            let counts = Arc::default();
            let counting = tokio::spawn(metrics::refresh(
                "counting hosts and URLs",
                MEASURE_EVERY,
                Arc::clone(&counts),
                {
                    let store = Arc::clone(&store);
                    move || store.counts()
                },
            ));
            let sizes = Arc::default();
            let measuring = tokio::spawn(metrics::refresh(
                "measuring the index and the crawl state",
                MEASURE_EVERY,
                Arc::clone(&sizes),
                {
                    let config = Arc::clone(&config);
                    move || DataSizes::measure(&config)
                },
            ));
            let listener = tokio::net::TcpListener::bind(address)
                .await
                .with_context(|| format!("listening on {address}"))?;
            tracing::info!(metrics = address, "serving metrics");
            let router = metrics::router(Metrics {
                crawl: Arc::clone(&crawler.fetcher.stats),
                search: Arc::clone(&search_stats),
                deep: deep_stats,
                index: Arc::clone(&index),
                counts,
                sizes,
                cgroup: metrics::own_cgroup(),
            });
            let server = tokio::spawn(async move { axum::serve(listener, router).await });
            vec![
                counting.abort_handle(),
                measuring.abort_handle(),
                server.abort_handle(),
            ]
        }
        None => Vec::new(),
    };
    let listener = tokio::net::TcpListener::bind(&config.listen)
        .await
        .with_context(|| format!("listening on {}", config.listen))?;
    tracing::info!(listen = config.listen, "serving");
    let api = Api {
        index,
        store,
        token: config.api_token()?,
        stats: search_stats,
        deep,
    };
    axum::serve(listener, router(api))
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = shutdown_signal() => {}
                _ = crawl_end => tracing::error!("the crawler stopped"),
            }
            let _ = stop.send(true);
        })
        .await?;
    progress.abort();
    for task in metrics_server {
        task.abort();
    }
    let crawled = crawling.await?;
    drop(crawler);
    indexer.await??;
    crawled?;
    tracing::info!("stopped");
    Ok(())
}

async fn report_progress(stats: Arc<Stats>) {
    let mut ticker = tokio::time::interval(PROGRESS_EVERY);
    ticker.tick().await;
    let mut previous = Totals::default();
    loop {
        ticker.tick().await;
        let current = stats.totals();
        let fetched = current.fetched - previous.fetched;
        let robots = current.robots - previous.robots;
        let request_ms = current.request_ms - previous.request_ms;
        tracing::info!(
            sessions = current.sessions - previous.sessions,
            robots,
            fetched,
            indexed = current.indexed - previous.indexed,
            failed = current.failed - previous.failed,
            average_request_ms = request_ms / (fetched + robots).max(1),
            "last minute"
        );
        previous = current;
    }
}

async fn shutdown_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("installing the SIGTERM handler");
        tokio::select! {
            _ = interrupt => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = interrupt.await;
    }
}
