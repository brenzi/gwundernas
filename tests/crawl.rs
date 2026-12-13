use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse};
use axum::routing::get;
use tokio::sync::{mpsc, watch};

use gwundernas::api::{Api, router};
use gwundernas::config::Config;
use gwundernas::crawl::Crawler;
use gwundernas::index::{SearchIndex, run_indexer};
use gwundernas::store::Store;

type Requests = Arc<Mutex<Vec<(String, String)>>>;

const ENGLISH: &str = "The museum shows how glaciers formed the valleys of the Alps over many thousands of years, with maps, photographs and stones.";

async fn page(
    State(requests): State<Requests>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> impl IntoResponse {
    let agent = headers
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    requests.lock().unwrap().push((path.clone(), agent));
    match path.as_str() {
        "robots.txt" => ([(header::CONTENT_TYPE, "text/plain")], "User-agent: *\nDisallow: /private\n".to_string()).into_response(),
        "" => Html(format!(
            r#"<html><head><title>Glacier museum</title></head><body><p>{ENGLISH}</p>
               <a href="/a">a</a> <a href="/b">b</a> <a href="/c">c</a> <a href="/d">d</a>
               <a href="/private/x">private</a> <a href="/fr">fr</a>
               <a href="https://external.example/">external</a></body></html>"#
        ))
        .into_response(),
        "fr" => Html(
            "<html><head><title>Musée</title></head><body><p>Le musée montre comment les glaciers ont formé les vallées des Alpes pendant des milliers d'années, avec des cartes et des photographies.</p></body></html>"
                .to_string(),
        )
        .into_response(),
        "a" | "b" | "c" | "d" | "private/x" => Html(format!(
            "<html><head><title>Room {path}</title></head><body><p>Exhibit {path}word. {ENGLISH}</p></body></html>"
        ))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn site() -> (String, Requests) {
    let requests: Requests = Arc::default();
    let app = Router::new()
        .route(
            "/",
            get(|state, headers| page(state, headers, Path(String::new()))),
        )
        .route("/{*path}", get(page))
        .with_state(Arc::clone(&requests));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (host, requests)
}

fn config(data_dir: &std::path::Path, pages_per_host: u32) -> Config {
    let mut config = Config {
        data_dir: data_dir.to_path_buf(),
        ..Config::default()
    };
    config.crawl.workers = 2;
    config.crawl.host_delay_secs = 0.0;
    config.crawl.pages_per_host = pages_per_host;
    config.crawl.schemes = vec!["http".into()];
    config.crawl.timeout_secs = 5;
    config
}

async fn crawl(config: Config, host: &str) -> (Arc<SearchIndex>, Arc<Store>) {
    let config = Arc::new(config);
    let store = Arc::new(Store::open(&config.state_path()).unwrap());
    store.add_hosts(&[host.to_string()]).unwrap();
    let index = Arc::new(SearchIndex::open(&config.index_path()).unwrap());
    let (documents, received) = mpsc::channel(16);
    let indexer = tokio::spawn(run_indexer(
        Arc::clone(&index),
        index.writer(16).unwrap(),
        received,
        Duration::from_secs(1),
    ));
    let crawler =
        Arc::new(Crawler::new(Arc::clone(&config), Arc::clone(&store), documents).unwrap());
    let (_stop, stopped) = watch::channel(false);
    tokio::time::timeout(
        Duration::from_secs(60),
        Arc::clone(&crawler).run(stopped, true),
    )
    .await
    .expect("crawl finishes")
    .unwrap();
    drop(crawler);
    indexer.await.unwrap().unwrap();
    (index, store)
}

fn result_paths(index: &SearchIndex, query: &str, host: &str) -> Vec<String> {
    let mut paths: Vec<String> = index
        .search(query, None, 1)
        .unwrap()
        .into_iter()
        .map(|result| {
            result
                .url
                .trim_start_matches(&format!("http://{host}"))
                .to_string()
        })
        .collect();
    paths.sort();
    paths
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crawls_politely_and_indexes_english_pages() {
    let (host, requests) = site().await;
    let data = tempfile::tempdir().unwrap();
    let (index, store) = crawl(config(data.path(), 50), &host).await;

    assert_eq!(index.documents(), 5);
    assert_eq!(result_paths(&index, "glaciers", &host).len(), 2);
    assert_eq!(result_paths(&index, "exhibit", &host), ["/a", "/b"]);
    assert!(index.search("musée", None, 1).unwrap().is_empty());
    assert!(index.search("privatexword", None, 1).unwrap().is_empty());

    let requests = requests.lock().unwrap();
    let paths: Vec<&str> = requests.iter().map(|(path, _)| path.as_str()).collect();
    assert!(
        !paths.contains(&"private/x"),
        "robots.txt disallows /private: {paths:?}"
    );
    assert!(paths.contains(&"fr"));
    assert!(
        requests
            .iter()
            .all(|(_, agent)| agent.starts_with("gwundernas/"))
    );

    let counts = store.counts().unwrap();
    assert_eq!(counts.hosts.get("active"), Some(&1));
    assert_eq!(
        counts.hosts.len(),
        1,
        "the external host is not crawled: {counts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stops_at_the_page_limit() {
    let (host, _) = site().await;
    let data = tempfile::tempdir().unwrap();
    let (index, _) = crawl(config(data.path(), 3), &host).await;
    assert_eq!(index.documents(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn excludes_a_site_in_another_language() {
    let requests: Requests = Arc::default();
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                Html("<html><head><title>Accueil</title></head><body><p>Le musée montre comment les glaciers ont formé les vallées des Alpes pendant des milliers d'années.</p><a href=\"/x\">x</a></body></html>")
            }),
        )
        .with_state(Arc::clone(&requests));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let data = tempfile::tempdir().unwrap();
    let (index, store) = crawl(config(data.path(), 50), &host).await;
    assert_eq!(index.documents(), 0);
    assert_eq!(store.counts().unwrap().hosts.get("excluded"), Some(&1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serves_search_results_behind_a_token() {
    let (host, _) = site().await;
    let data = tempfile::tempdir().unwrap();
    let (index, store) = crawl(config(data.path(), 50), &host).await;
    let app = router(Api {
        index,
        store,
        token: Some("secret".into()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::new();
    let url = format!("http://{address}/search?q=glacier&page=1&lang=all");

    let refused = client.get(&url).send().await.unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);

    let answer = client.get(&url).bearer_auth("secret").send().await.unwrap();
    assert_eq!(answer.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&answer.text().await.unwrap()).unwrap();
    let first = &body["results"][0];
    assert!(
        first["url"]
            .as_str()
            .unwrap()
            .starts_with(&format!("http://{host}/"))
    );
    assert!(
        first["title"].is_string() && first["content"].is_string() && first["score"].is_number()
    );

    let health = client
        .get(format!("http://{address}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
}
