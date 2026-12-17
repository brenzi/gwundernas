use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::get;
use tokio::sync::{mpsc, watch};

use gwundernas::api::{Api, router};
use gwundernas::config::{AddressFamily, Config, Scheme};
use gwundernas::crawl::{Crawler, Fetcher, Finish, now};
use gwundernas::deep::DeepSearch;
use gwundernas::index::{SearchIndex, run_indexer};
use gwundernas::store::{HostState, Store, UrlState};

const ENGLISH: &str = "The museum shows how glaciers formed the valleys of the Alps over many thousands of years, with maps, photographs and stones.";
const FRENCH: &str = "Le musée montre comment les glaciers ont formé les vallées des Alpes pendant des milliers d'années, avec des cartes et des photographies.";
const GERMAN: &str = "Das Museum zeigt, wie die Gletscher die Täler der Alpen während vieler tausend Jahre geformt haben, mit Karten, Fotografien und Steinen.";

#[derive(Default)]
struct Site {
    requests: Mutex<Vec<(String, String, Instant)>>,
    variant: Mutex<&'static str>,
}

fn change(site: &Site, variant: &'static str) {
    *site.variant.lock().unwrap() = variant;
}

type Shared = Arc<Site>;

fn html(title: &str, body: &str) -> Response {
    Html(format!(
        "<html><head><title>{title}</title></head><body>{body}</body></html>"
    ))
    .into_response()
}

async fn museum(
    State(site): State<Shared>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Response {
    let agent = headers
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    site.requests
        .lock()
        .unwrap()
        .push((path.clone(), agent, Instant::now()));
    let variant = *site.variant.lock().unwrap();
    match path.as_str() {
        "robots.txt" if variant == "robots busy" => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        "robots.txt" => (
            [(header::CONTENT_TYPE, "text/plain")],
            "User-agent: *\nDisallow: /private\n",
        )
            .into_response(),
        "" => html(
            "Glacier museum",
            &format!(
                r#"<p>{ENGLISH}</p><a href="/a">a</a> <a href="/b">b</a> <a href="/c">c</a> <a href="/d">d</a>
                   <a href="/private/x">private</a> <a href="/fr">fr</a> <a href="https://external.example/">external</a>"#
            ),
        ),
        "fr" => html("Musée", &format!("<p>{FRENCH}</p>")),
        "a" => match variant {
            "gone" => StatusCode::NOT_FOUND.into_response(),
            "busy" => (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "120")],
                "busy",
            )
                .into_response(),
            "slow" => {
                tokio::time::sleep(Duration::from_secs(10)).await;
                room(&path)
            }
            "hidden" => ([("x-robots-tag", "noindex")], room(&path)).into_response(),
            "binary" => (
                [(header::CONTENT_TYPE, "application/octet-stream")],
                "Exhibit aword binary",
            )
                .into_response(),
            "moved" => {
                let host = headers
                    .get(header::HOST)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .replace("127.0.0.1", "localhost");
                Redirect::temporary(&format!("http://{host}/b")).into_response()
            }
            "long" => html(
                "Room a",
                &format!(
                    "<p>Exhibit aword. {}</p><p>{}</p>",
                    "Filler text without the word. ".repeat(200),
                    "aword tailword ".repeat(20)
                ),
            ),
            _ => room(&path),
        },
        "b" | "c" | "d" | "e" | "private/x" => room(&path),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

fn room(path: &str) -> Response {
    html(
        &format!("Room {path}"),
        &format!("<p>Exhibit {path}word. {ENGLISH}</p>"),
    )
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    host
}

async fn museum_site() -> (String, Shared) {
    let site: Shared = Arc::default();
    let app = Router::new()
        .route(
            "/",
            get(|state, headers| museum(state, headers, Path(String::new()))),
        )
        .route("/{*path}", get(museum))
        .with_state(Arc::clone(&site));
    (serve(app).await, site)
}

fn config(data_dir: &std::path::Path, page_budget: u64) -> Config {
    let mut config = Config {
        data_dir: data_dir.to_path_buf(),
        ..Config::default()
    };
    config.crawl.workers = 2;
    config.crawl.host_delay_secs = 0.0;
    config.crawl.page_budget = page_budget;
    config.crawl.schemes = vec![Scheme::Http];
    config.crawl.timeout_secs = 5;
    config.crawl.allow_private_addresses = true;
    config
}

struct Crawl {
    index: Arc<SearchIndex>,
    store: Arc<Store>,
    stats: Arc<gwundernas::crawl::Stats>,
}

async fn crawl(config: Config, hosts: &[&str]) -> Crawl {
    let config = Arc::new(config);
    let store = Arc::new(Store::open(&config.state_path()).unwrap());
    store
        .add_hosts(
            &hosts
                .iter()
                .map(|host| host.to_string())
                .collect::<Vec<_>>(),
        )
        .unwrap();
    let index = Arc::new(SearchIndex::open(&config.index_path()).unwrap());
    let (operations, received) = mpsc::channel(16);
    let indexer = tokio::spawn(run_indexer(
        Arc::clone(&index),
        index.writer(16).unwrap(),
        received,
        Duration::from_secs(1),
    ));
    let crawler =
        Arc::new(Crawler::new(Arc::clone(&config), Arc::clone(&store), operations).unwrap());
    let (_stop, stopped) = watch::channel(false);
    tokio::time::timeout(
        Duration::from_secs(60),
        Arc::clone(&crawler).run(stopped, Finish::WhenIdle),
    )
    .await
    .expect("crawl finishes")
    .unwrap();
    let stats = Arc::clone(&crawler.fetcher.stats);
    drop(crawler);
    indexer.await.unwrap().unwrap();
    Crawl {
        index,
        store,
        stats,
    }
}

fn paths(index: &SearchIndex, query: &str, host: &str) -> Vec<String> {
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

fn requested(site: &Site, path: &str) -> usize {
    site.requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, _, _)| p == path)
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crawls_english_pages_within_robots_txt() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;

    assert_eq!(crawl.index.documents(), 5);
    assert_eq!(paths(&crawl.index, "glaciers", &host).len(), 2);
    assert_eq!(paths(&crawl.index, "exhibit", &host), ["/a", "/b"]);
    let found = crawl.index.search("musée", None, 1).unwrap();
    assert!(
        found.is_empty(),
        "{found:?} requests {:?}",
        site.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _, _)| p.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        requested(&site, "private/x"),
        0,
        "robots.txt disallows /private"
    );
    assert_eq!(requested(&site, "fr"), 1);
    assert!(
        site.requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, agent, _)| agent.starts_with("gwundernas/"))
    );
    let counts = crawl.store.counts().unwrap();
    assert_eq!(counts.hosts.get("active"), Some(&1));
    assert_eq!(
        counts.hosts.len(),
        1,
        "the external host is not crawled: {counts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waits_between_requests_to_a_host() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 3);
    config.crawl.host_delay_secs = 1.0;
    crawl(config, &[host.as_str()]).await;
    let requests = site.requests.lock().unwrap();
    let pages: Vec<Instant> = requests
        .iter()
        .filter(|(path, _, _)| path != "robots.txt")
        .map(|(_, _, at)| *at)
        .collect();
    assert_eq!(pages.len(), 3);
    assert!(
        pages
            .windows(2)
            .all(|pair| pair[1] - pair[0] >= Duration::from_millis(950)),
        "{pages:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stops_at_the_page_budget() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 3), &[host.as_str()]).await;
    assert_eq!(crawl.index.documents(), 3);
    assert_eq!(
        site.requests.lock().unwrap().len(),
        4,
        "robots.txt and three pages"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fills_the_place_of_a_skipped_page() {
    let (host, site) = museum_site().await;
    change(&site, "hidden");
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 3), &[host.as_str()]).await;
    assert_eq!(crawl.index.documents(), 3);
    assert_eq!(paths(&crawl.index, "exhibit", &host), ["/b", "/c"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admits_a_page_that_another_site_links_to() {
    let (museum, _) = museum_site().await;
    let room = format!("http://{museum}/e");
    let linking = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&linking);
    let guide = serve(Router::new().route(
        "/",
        get(move || {
            let link = if flag.load(Ordering::Relaxed) {
                format!(r#"<a href="{room}">room e</a>"#)
            } else {
                String::new()
            };
            async move { html("Guide", &format!("<p>{ENGLISH}</p>{link}")) }
        }),
    ))
    .await;
    let data = tempfile::tempdir().unwrap();
    let first = crawl(config(data.path(), 6), &[museum.as_str(), guide.as_str()]).await;
    assert_eq!(paths(&first.index, "exhibit", &museum), ["/a", "/b"]);
    linking.store(true, Ordering::Relaxed);
    recrawl_now(&first.store, &guide, &[""]).await;
    drop(first);
    let second = crawl(config(data.path(), 6), &[]).await;
    second.store.postpone_host(&museum, 0).unwrap();
    drop(second);
    let third = crawl(config(data.path(), 6), &[]).await;
    assert_eq!(paths(&third.index, "exhibit", &museum), ["/a", "/e"]);
    assert_eq!(
        third.index.documents(),
        4,
        "three pages of the museum and the guide"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removes_pages_that_disappear() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let first = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(first.index.documents(), 5);
    let page_a = format!("http://{host}/a");
    for path in ["", "a", "b", "c", "d"] {
        first
            .store
            .set_url_state(
                &format!("http://{host}/{path}"),
                UrlState::Fetched,
                Some(200),
                0,
            )
            .unwrap();
    }
    first.store.postpone_host(&host, 0).unwrap();
    drop(first);
    change(&site, "gone");
    let second = crawl(config(data.path(), 50), &[]).await;
    assert_eq!(second.index.documents(), 4);
    assert!(
        !second
            .index
            .search("exhibit", None, 1)
            .unwrap()
            .iter()
            .any(|r| r.url == page_a)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn excludes_a_site_in_another_language() {
    let app = Router::new().route(
        "/",
        get(|| async { html("Accueil", &format!("<p>{FRENCH}</p><a href=\"/x\">x</a>")) }),
    );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(crawl.index.documents(), 0);
    assert_eq!(
        crawl.store.counts().unwrap().hosts.get("excluded"),
        Some(&1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follows_a_german_alternate_of_a_french_root() {
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                Html(format!(
                    r#"<html><head><title>Accueil</title><link rel="alternate" hreflang="de" href="/de/"></head>
                       <body><p>{FRENCH}</p></body></html>"#
                ))
            }),
        )
        .route("/de/", get(|| async { html("Startseite", &format!("<p>{GERMAN}</p>")) }));
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(paths(&crawl.index, "Gletscher", &host), ["/de/"]);
    assert_eq!(crawl.index.documents(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backs_off_when_the_root_is_unavailable() {
    let app = Router::new().route(
        "/",
        get(|| async {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, "120")],
                "busy",
            )
        }),
    );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    let row = crawl.store.host(&host).unwrap().unwrap();
    assert_eq!(row.state, HostState::Pending);
    assert!(row.next_fetch >= now() + 100, "{row:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postpones_a_host_whose_robots_txt_fails() {
    let requests = Arc::new(Mutex::new(0));
    let counter = Arc::clone(&requests);
    let app = Router::new().route(
        "/robots.txt",
        get(move || {
            *counter.lock().unwrap() += 1;
            async {
                (
                    [
                        (header::CONTENT_ENCODING, "gzip"),
                        (header::CONTENT_TYPE, "text/plain"),
                    ],
                    "User-agent: *\nAllow: /\n",
                )
            }
        }),
    );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(*requests.lock().unwrap(), 1);
    assert!(crawl.store.host(&host).unwrap().unwrap().next_fetch > now() + 3000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_private_addresses() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    config.crawl.allow_private_addresses = false;
    let crawl = crawl(config, &[host.as_str()]).await;
    assert!(site.requests.lock().unwrap().is_empty());
    assert_eq!(
        crawl.store.host(&host).unwrap().unwrap().state,
        HostState::Excluded
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_addresses_of_another_family() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    config.crawl.address_family = AddressFamily::Ipv6;
    let crawl = crawl(config, &[host.as_str()]).await;
    assert!(site.requests.lock().unwrap().is_empty());
    assert_eq!(
        crawl.store.host(&host).unwrap().unwrap().state,
        HostState::Excluded
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moves_a_redirected_root_to_its_target_host() {
    let (target, _) = museum_site().await;
    let port = target.rsplit(':').next().unwrap().to_string();
    let destination = format!("http://localhost:{port}/");
    let app = Router::new().route(
        "/",
        get(move || async move { Redirect::permanent(&destination) }),
    );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(
        crawl.store.host(&host).unwrap().unwrap().state,
        HostState::Excluded
    );
    assert_eq!(
        crawl
            .store
            .host(&format!("localhost:{port}"))
            .unwrap()
            .unwrap()
            .state,
        HostState::Active
    );
    assert_eq!(crawl.index.documents(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serves_the_api_behind_a_token() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    let store = Arc::clone(&crawl.store);
    let address = serve(router(Api {
        index: crawl.index,
        store: crawl.store,
        token: Some("secret".into()),
        stats: Arc::default(),
        deep: None,
    }))
    .await;
    let client = reqwest::Client::new();
    let get = |path: &str| {
        client
            .get(format!("http://{address}{path}"))
            .bearer_auth("secret")
    };

    let refused = client
        .get(format!("http://{address}/search?q=glacier"))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    let health = client
        .get(format!("http://{address}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    let body: serde_json::Value = get("/search?q=glacier&page=1&lang=all")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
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
    let german: serde_json::Value = get("/search?q=glacier&lang=de")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(german["results"].as_array().unwrap().len(), 0);

    let status: serde_json::Value = get("/status").send().await.unwrap().json().await.unwrap();
    assert_eq!(status["documents"], 5);
    assert_eq!(status["hosts"]["active"], 1);

    let added = client
        .post(format!("http://{address}/sites"))
        .bearer_auth("secret")
        .json(&serde_json::json!({"hosts": ["https://docs.example.org/x"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(added.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        store.host("docs.example.org").unwrap().unwrap().state,
        HostState::Pending
    );
}

async fn recrawl_now(store: &Store, host: &str, paths: &[&str]) {
    for path in paths {
        store
            .set_url_state(
                &format!("http://{host}/{path}"),
                UrlState::Fetched,
                Some(200),
                0,
            )
            .unwrap();
    }
    store.postpone_host(host, 0).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removes_a_redirected_page_that_disappears() {
    let gone = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&gone);
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                html(
                    "Home",
                    &format!(r#"<p>{ENGLISH}</p><a href="/old">old</a>"#),
                )
            }),
        )
        .route("/old", get(|| async { Redirect::permanent("/new") }))
        .route(
            "/new",
            get(move || {
                let gone = flag.load(Ordering::Relaxed);
                async move {
                    if gone {
                        StatusCode::NOT_FOUND.into_response()
                    } else {
                        html("Moraine", &format!("<p>Moraine. {ENGLISH}</p>"))
                    }
                }
            }),
        );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let first = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(paths(&first.index, "moraine", &host), ["/new"]);
    recrawl_now(&first.store, &host, &["", "new"]).await;
    drop(first);
    gone.store(true, Ordering::Relaxed);
    let second = crawl(config(data.path(), 50), &[]).await;
    assert!(second.index.search("moraine", None, 1).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn falls_back_to_http_and_forgets_the_https_root() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    config.crawl.schemes = vec![Scheme::Https, Scheme::Http];
    let crawl = crawl(config, &[host.as_str()]).await;
    assert_eq!(
        crawl.store.host(&host).unwrap().unwrap().state,
        HostState::Active
    );
    assert_eq!(crawl.index.documents(), 5);
    let kept = crawl.store.due_urls(&host, i64::MAX, 50, 50).unwrap();
    assert!(
        kept.iter().all(|url| url.url.starts_with("http://")),
        "{kept:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn excludes_a_host_whose_root_redirects_where_robots_txt_disallows() {
    let app = Router::new()
        .route(
            "/robots.txt",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/plain")],
                    "User-agent: *\nDisallow: /private\n",
                )
            }),
        )
        .route("/", get(|| async { Redirect::permanent("/private/") }))
        .route(
            "/private/",
            get(|| async { html("Members", &format!("<p>{ENGLISH}</p>")) }),
        );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let crawl = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(
        crawl.store.host(&host).unwrap().unwrap().state,
        HostState::Excluded
    );
    assert_eq!(crawl.index.documents(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keeps_a_page_through_a_temporary_server_error() {
    let failing = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&failing);
    let app = Router::new()
        .route(
            "/",
            get(|| async { html("Home", &format!(r#"<p>{ENGLISH}</p><a href="/a">a</a>"#)) }),
        )
        .route(
            "/a",
            get(move || {
                let failing = flag.load(Ordering::Relaxed);
                async move {
                    if failing {
                        StatusCode::BAD_GATEWAY.into_response()
                    } else {
                        html("Drumlin", &format!("<p>Drumlin. {ENGLISH}</p>"))
                    }
                }
            }),
        );
    let host = serve(app).await;
    let data = tempfile::tempdir().unwrap();
    let first = crawl(config(data.path(), 50), &[host.as_str()]).await;
    assert_eq!(paths(&first.index, "drumlin", &host), ["/a"]);
    recrawl_now(&first.store, &host, &["a"]).await;
    drop(first);
    failing.store(true, Ordering::Relaxed);
    let second = crawl(config(data.path(), 50), &[]).await;
    assert_eq!(paths(&second.index, "drumlin", &host), ["/a"]);
    let due = second
        .store
        .due_urls(&host, now() + 2 * 86_400, 50, 10)
        .unwrap();
    assert!(due.iter().any(|url| url.url.ends_with("/a")), "{due:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stops_when_the_indexer_stops() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    config.crawl.workers = 8;
    let config = Arc::new(config);
    let store = Arc::new(Store::open(&config.state_path()).unwrap());
    store.add_hosts(std::slice::from_ref(&host)).unwrap();
    let (operations, received) = mpsc::channel(1);
    drop(received);
    let crawler =
        Arc::new(Crawler::new(Arc::clone(&config), Arc::clone(&store), operations).unwrap());
    let (_stop, stopped) = watch::channel(false);
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        crawler.run(stopped, Finish::OnStop),
    )
    .await
    .expect("the crawler stops by itself");
    assert!(
        result
            .unwrap_err()
            .is::<gwundernas::crawl::IndexerStopped>()
    );
    assert!(store.host(&host).unwrap().unwrap().next_fetch > now() + 3000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exposes_crawl_and_search_metrics() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let counts = Arc::new(std::sync::RwLock::new(Some(crawl.store.counts().unwrap())));
    let sizes = Arc::new(std::sync::RwLock::new(Some(
        gwundernas::metrics::DataSizes::measure(&config).unwrap(),
    )));
    let search = Arc::new(gwundernas::api::SearchStats::default());
    let api = serve(router(Api {
        index: Arc::clone(&crawl.index),
        store: Arc::clone(&crawl.store),
        token: None,
        stats: Arc::clone(&search),
        deep: None,
    }))
    .await;
    let metrics = serve(gwundernas::metrics::router(gwundernas::metrics::Metrics {
        crawl: crawl.stats,
        search,
        deep: Arc::default(),
        index: crawl.index,
        counts,
        sizes,
        cgroup: None,
    }))
    .await;
    reqwest::get(format!("http://{api}/search?q=glacier"))
        .await
        .unwrap();
    let text = reqwest::get(format!("http://{metrics}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let value = |name: &str| -> f64 {
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{name} ")))
            .unwrap_or_else(|| panic!("{name} missing in\n{text}"))
            .parse()
            .unwrap()
    };
    assert_eq!(value("gwundernas_pages_indexed_total"), 5.0);
    assert_eq!(value("gwundernas_page_requests_total"), 6.0);
    assert_eq!(value("gwundernas_robots_requests_total"), 1.0);
    assert_eq!(value("gwundernas_responses_total{status=\"200\"}"), 6.0);
    assert!(value("gwundernas_response_bytes_total") > 1000.0);
    assert_eq!(value("gwundernas_documents"), 5.0);
    assert_eq!(value("gwundernas_hosts{state=\"active\"}"), 1.0);
    assert_eq!(value("gwundernas_searches_total"), 1.0);
    assert!(value("gwundernas_data_bytes{part=\"index\"}") > 1000.0);
    assert!(value("gwundernas_data_bytes{part=\"state\"}") > 1000.0);
}

#[derive(Default)]
struct Reranker {
    requests: Mutex<Vec<(String, serde_json::Value)>>,
}

async fn reranker(delay: Duration, status: StatusCode) -> (String, Arc<Reranker>) {
    let log: Arc<Reranker> = Arc::default();
    let app = Router::new()
        .route(
            "/v1/rerank",
            axum::routing::post(
                move |State(log): State<Arc<Reranker>>,
                      headers: HeaderMap,
                      axum::Json(request): axum::Json<serde_json::Value>| async move {
                    let authorization = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    log.requests
                        .lock()
                        .unwrap()
                        .push((authorization, request.clone()));
                    tokio::time::sleep(delay).await;
                    let documents = request["documents"].as_array().cloned().unwrap_or_default();
                    let results: Vec<serde_json::Value> = documents
                        .iter()
                        .enumerate()
                        .map(|(index, _)| {
                            serde_json::json!({"index": index, "relevance_score": index as f64})
                        })
                        .collect();
                    (status, axum::Json(serde_json::json!({"results": results})))
                },
            ),
        )
        .with_state(Arc::clone(&log));
    (format!("http://{}/v1/rerank", serve(app).await), log)
}

fn deep_search(config: &Config, crawl: &Crawl, rerank_url: &str) -> DeepSearch {
    let mut config = config.clone();
    config.rerank.url = Some(rerank_url.parse().unwrap());
    let fetcher =
        Arc::new(Fetcher::new(Arc::new(config.clone()), Arc::clone(&crawl.store)).unwrap());
    DeepSearch::new(&config, Arc::clone(&crawl.index), fetcher)
        .unwrap()
        .unwrap()
}

fn urls(results: &[gwundernas::index::SearchResult]) -> Vec<String> {
    results.iter().map(|result| result.url.clone()).collect()
}

fn requested_now(site: &Site) -> Vec<String> {
    site.requests
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _, _)| path.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_orders_by_the_reranker() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    let key = data.path().join("model-key");
    std::fs::write(&key, "model secret\n").unwrap();
    config.rerank.api_key_file = Some(key);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let keyword = urls(&crawl.index.search("exhibit", None, 1).unwrap());
    assert_eq!(keyword.len(), 2);
    let (url, log) = reranker(Duration::ZERO, StatusCode::OK).await;
    let deep = deep_search(&config, &crawl, &url);
    let results = deep.search("exhibit", None).await.unwrap();
    assert_eq!(
        urls(&results),
        keyword.iter().rev().cloned().collect::<Vec<_>>()
    );
    assert!(
        results
            .iter()
            .all(|r| r.content.to_lowercase().contains("exhibit")),
        "{results:?}"
    );
    let requests = log.requests.lock().unwrap();
    let (authorization, request) = &requests[0];
    assert_eq!(authorization, "Bearer model secret");
    assert_eq!(request["model"], "rerank");
    assert_eq!(request["query"], "exhibit");
    assert_eq!(request["top_n"], 2);
    let documents = request["documents"].as_array().unwrap();
    assert_eq!(documents.len(), 2);
    assert!(
        documents
            .iter()
            .all(|document| document.as_str().unwrap().starts_with("Room ")),
        "{documents:?}"
    );
    assert_eq!(deep.stats.fetches.load(Ordering::Relaxed), 1);
    assert_eq!(deep.stats.skips.load(Ordering::Relaxed), 1);
    assert_eq!(deep.stats.rerank_failures.load(Ordering::Relaxed), 0);
    assert_eq!(deep.stats.search.searches.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_drops_vanished_pages_and_pages_that_opt_out() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let (url, _) = reranker(Duration::ZERO, StatusCode::OK).await;
    let deep = deep_search(&config, &crawl, &url);
    assert_eq!(deep.search("aword", None).await.unwrap().len(), 1);
    change(&site, "gone");
    assert!(deep.search("aword", None).await.unwrap().is_empty());
    change(&site, "hidden");
    assert!(deep.search("aword", None).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_keeps_the_stored_excerpt_of_pages_without_fresh_text() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let stored = crawl.index.search("aword", None, 1).unwrap()[0]
        .content
        .clone();
    let (url, log) = reranker(Duration::ZERO, StatusCode::OK).await;
    let deep = deep_search(&config, &crawl, &url);
    for variant in ["binary", "moved"] {
        change(&site, variant);
        let results = deep.search("aword", None).await.unwrap();
        assert_eq!(results.len(), 1, "{variant}");
        assert_eq!(results[0].content, stored, "{variant}");
    }
    assert_eq!(deep.stats.fetch_failures.load(Ordering::Relaxed), 2);
    let requests = log.requests.lock().unwrap();
    assert!(
        requests
            .iter()
            .all(|(_, request)| !request.to_string().contains("binary")),
        "{requests:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_reads_at_most_the_page_limit() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    change(&site, "long");
    let (url, _) = reranker(Duration::ZERO, StatusCode::OK).await;
    let unlimited = deep_search(&config, &crawl, &url);
    let results = unlimited.search("aword", None).await.unwrap();
    assert!(results[0].content.contains("tailword"), "{results:?}");
    config.crawl.max_page_bytes = 2_000;
    let limited = deep_search(&config, &crawl, &url);
    let results = limited.search("aword", None).await.unwrap();
    assert!(!results[0].content.contains("tailword"), "{results:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_obeys_robots_txt_and_the_request_interval() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let (url, _) = reranker(Duration::ZERO, StatusCode::OK).await;
    let before = requested_now(&site).len();

    crawl
        .store
        .set_robots(&host, "User-agent: *\nDisallow: /a\n", now())
        .unwrap();
    let deep = deep_search(&config, &crawl, &url);
    assert_eq!(deep.search("aword", None).await.unwrap().len(), 1);
    assert_eq!(requested_now(&site).len(), before);
    assert_eq!(deep.stats.skips.load(Ordering::Relaxed), 1);

    crawl
        .store
        .set_robots(&host, "User-agent: *\nAllow: /\n", now())
        .unwrap();
    config.crawl.host_delay_secs = 30.0;
    let deep = deep_search(&config, &crawl, &url);
    assert_eq!(deep.search("exhibit", None).await.unwrap().len(), 2);
    assert_eq!(deep.search("exhibit", None).await.unwrap().len(), 2);
    assert_eq!(
        requested_now(&site).len(),
        before + 1,
        "{:?}",
        requested_now(&site)
    );
    assert_eq!(deep.stats.fetches.load(Ordering::Relaxed), 1);
    assert_eq!(deep.stats.skips.load(Ordering::Relaxed), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_skips_a_host_in_back_off() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let (url, _) = reranker(Duration::ZERO, StatusCode::OK).await;

    change(&site, "busy");
    let deep = deep_search(&config, &crawl, &url);
    let before = requested_now(&site).len();
    assert_eq!(deep.search("aword", None).await.unwrap().len(), 1);
    assert_eq!(deep.search("aword", None).await.unwrap().len(), 1);
    assert_eq!(requested_now(&site).len(), before + 1);
    assert_eq!(deep.stats.fetch_failures.load(Ordering::Relaxed), 1);
    assert_eq!(deep.stats.skips.load(Ordering::Relaxed), 1);

    change(&site, "robots busy");
    crawl
        .store
        .set_robots(&host, "User-agent: *\nAllow: /\n", 0)
        .unwrap();
    let deep = deep_search(&config, &crawl, &url);
    let before = requested_now(&site).len();
    assert_eq!(deep.search("aword", None).await.unwrap().len(), 1);
    assert_eq!(deep.search("aword", None).await.unwrap().len(), 1);
    assert_eq!(requested_now(&site)[before..], ["robots.txt"]);
    assert_eq!(deep.stats.fetches.load(Ordering::Relaxed), 0);
    assert_eq!(deep.stats.skips.load(Ordering::Relaxed), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crawler_waits_for_a_back_off_met_by_deep_search() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    let first = crawl(config.clone(), &[host.as_str()]).await;
    recrawl_now(&first.store, &host, &["", "a", "b", "c", "d"]).await;
    let (url, _) = reranker(Duration::ZERO, StatusCode::OK).await;
    config.rerank.url = Some(url.parse().unwrap());
    let config = Arc::new(config);
    let (operations, received) = mpsc::channel(16);
    let indexer = tokio::spawn(run_indexer(
        Arc::clone(&first.index),
        first.index.writer(16).unwrap(),
        received,
        Duration::from_secs(1),
    ));
    let crawler =
        Arc::new(Crawler::new(Arc::clone(&config), Arc::clone(&first.store), operations).unwrap());
    let deep = DeepSearch::new(
        &config,
        Arc::clone(&first.index),
        Arc::clone(&crawler.fetcher),
    )
    .unwrap()
    .unwrap();

    change(&site, "busy");
    deep.search("aword", None).await.unwrap();
    let before = requested_now(&site).len();
    let (_stop, stopped) = watch::channel(false);
    tokio::time::timeout(
        Duration::from_secs(30),
        Arc::clone(&crawler).run(stopped, Finish::WhenIdle),
    )
    .await
    .expect("crawl finishes")
    .unwrap();
    assert_eq!(requested_now(&site).len(), before);
    let row = first.store.host(&host).unwrap().unwrap();
    assert!(row.next_fetch >= now() + 100, "{row:?}");
    drop(deep);
    drop(crawler);
    indexer.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_answers_in_time_when_a_site_is_slow() {
    let (host, site) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let stored = crawl.index.search("aword", None, 1).unwrap()[0]
        .content
        .clone();
    change(&site, "slow");
    let (url, _) = reranker(Duration::ZERO, StatusCode::OK).await;
    let deep = deep_search(&config, &crawl, &url);
    let started = Instant::now();
    let results = deep.search("aword", None).await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(2400) && elapsed < Duration::from_millis(3500),
        "{elapsed:?}"
    );
    assert_eq!(results[0].content, stored);
    assert_eq!(deep.stats.fetch_failures.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_search_keeps_keyword_order_when_the_reranker_is_late_or_fails() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let mut config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let keyword = urls(&crawl.index.search("exhibit", None, 1).unwrap());

    let (url, _) = reranker(Duration::ZERO, StatusCode::INTERNAL_SERVER_ERROR).await;
    let deep = deep_search(&config, &crawl, &url);
    assert_eq!(urls(&deep.search("exhibit", None).await.unwrap()), keyword);
    assert_eq!(deep.stats.rerank_failures.load(Ordering::Relaxed), 1);

    config.rerank.deadline_ms = 1000;
    let (url, _) = reranker(Duration::from_secs(5), StatusCode::OK).await;
    let deep = deep_search(&config, &crawl, &url);
    let started = Instant::now();
    let results = deep.search("exhibit", None).await.unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(1800),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(urls(&results), keyword);
    assert_eq!(deep.stats.rerank_failures.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serves_deep_search_through_the_api() {
    let (host, _) = museum_site().await;
    let data = tempfile::tempdir().unwrap();
    let config = config(data.path(), 50);
    let crawl = crawl(config.clone(), &[host.as_str()]).await;
    let keyword = urls(&crawl.index.search("exhibit", None, 1).unwrap());
    let (url, log) = reranker(Duration::ZERO, StatusCode::OK).await;
    let deep = Arc::new(deep_search(&config, &crawl, &url));
    let api = |deep: Option<Arc<DeepSearch>>| {
        router(Api {
            index: Arc::clone(&crawl.index),
            store: Arc::clone(&crawl.store),
            token: None,
            stats: Arc::default(),
            deep,
        })
    };
    let with = serve(api(Some(deep))).await;
    let without = serve(api(None)).await;
    let found = |address: String, query: &'static str| async move {
        let response = reqwest::get(format!("http://{address}/search?q=exhibit{query}"))
            .await
            .unwrap();
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap_or_default();
        let urls: Vec<String> = body["results"]
            .as_array()
            .map(|results| {
                results
                    .iter()
                    .map(|result| result["url"].as_str().unwrap().to_string())
                    .collect()
            })
            .unwrap_or_default();
        (status, urls)
    };
    let reversed: Vec<String> = keyword.iter().rev().cloned().collect();
    assert_eq!(
        found(with.clone(), "&mode=deep").await,
        (StatusCode::OK, reversed)
    );
    assert_eq!(
        found(with.clone(), "&mode=deep&page=2").await,
        (StatusCode::OK, Vec::new())
    );
    assert_eq!(
        found(with.clone(), "").await,
        (StatusCode::OK, keyword.clone())
    );
    assert_eq!(
        found(with.clone(), "&mode=other").await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        found(without.clone(), "&mode=deep").await,
        (StatusCode::OK, keyword.clone())
    );
    assert_eq!(log.requests.lock().unwrap().len(), 1);
}
