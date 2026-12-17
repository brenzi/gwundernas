# gwundernas, an own search index: specification

## 1. Types

```rust
enum Language { English, German }

enum HostState { Pending, Active, Excluded }

enum UrlState { Queued, Fetched, Failed, Skipped }

enum Source { Seed, Added, Discovered }

enum Scheme { Https, Http }

struct HostRow { state: HostState, rank: f32, next_fetch: i64 }

struct DueUrl { url: String, depth: u32 }

struct Parsed {
    title: String,
    description: String,
    text: String,
    links: Vec<Url>,
    canonical: Option<Url>,
    alternates: Vec<(Language, Url)>,
    noindex: bool,
    nofollow: bool,
}

struct Document {
    url: String,
    host: String,
    title: String,
    excerpt: String,
    text: String,
    language: Language,
    rank: f32,
}

enum IndexOp { Put(Document), Delete(String), DeleteHost(String) }

struct SearchResult { url: String, title: String, content: String, score: f32 }
```

A host is its lower-case name, with `:port` when the URL names a port. Politeness and state are kept per host; the page budget is shared by all hosts (plans/2026-12-17-page-budget).

`rank` of a seed host: `1 / (1 + log10(position))`, with `position` its harmonic centrality position in the Common Crawl host ranks file. An added host has rank 0.5 or its seed rank, whichever is higher. A discovered host, the target of a root redirect, has the rank of the redirecting host.

## 2. State machines

Host:

| state | event | next state |
|---|---|---|
| Pending | root page in English or German | Active |
| Pending | root page in another language with an English or German `hreflang` alternate on the same host | Active; the alternate is queued as a root |
| Pending | root page in another language without such an alternate, not HTML, 4xx, or robots.txt disallows the root | Excluded |
| Pending | root page answers 429 or 503 | unchanged; retried after `Retry-After`, 1 h by default, 1 min to 1 day |
| Pending | root page redirects to another host | Excluded; the target is added as Discovered |
| Pending | root page unreachable or 5xx other than 503 with every scheme | failure counted; retried after 1 h; Excluded at 3 consecutive failures |
| any | robots.txt answers 5xx or 429, or its body fails | unchanged, next session after 1 h |
| any | robots.txt cannot be parsed | Excluded |
| any | robots.txt unreachable with every scheme | failure counted, Excluded at 3 consecutive failures, next session after 1 h |
| any | a page is fetched | failure count reset |
| any | host name is `localhost`, or an address that is not public or not of `address_family` | Excluded |
| Excluded | `add` by the owner | Pending, its URLs forgotten |

On every transition to Excluded, `DeleteHost` removes the host's pages from the index.

A failure is not counted while no fetch at all has answered for 5 minutes, or since the start before any fetch answered; the URL is then retried after 10 minutes.

URL:

| state | event | next state |
|---|---|---|
| Queued | 2xx HTML, indexable | Fetched, `next_fetch = now + recrawl_days`; `Put` to the index |
| Queued | robots.txt disallows, not HTML, 4xx, other language, noindex, canonical elsewhere, redirect to another host | Skipped; `Delete` of the URL and of the URL a same-host redirect reached |
| Queued | 429 or 503 | Queued, retried after `Retry-After`; the session ends |
| Queued | network error, or 5xx other than 503 | Failed, retried after 1 day; the index keeps the page |
| Fetched, Failed | `next_fetch <= now` | fetched again |

A host's next session is at the earliest `next_fetch` of its admitted URLs (plans/2026-12-17-page-budget), at least `delay` after the session's last request; without such URLs, at `now + recrawl_days`.

Crawl session of one worker:

```
loop:
  host = next from a batch of up to 1,000 due hosts, highest rank first, not claimed
  claim host
  robots = cached robots.txt of host, refreshed after 24 h
  delay = max(config.host_delay, robots crawl-delay capped at 60 s)
  if host has no URL of depth 0: queue root of the first scheme
  for up to session_pages admitted URLs of host, in the order of plans/2026-12-17-page-budget, next_fetch <= now:
    if robots disallows url: Skipped; continue
    turn = the host's turn
    turn more than delay away: next session at the turn; end the session
    claim the turn; wait for it, or stop
    response = GET url, through the resolver that returns public addresses of address_family only
    the host's turn = delay after the response, or the end of a back-off
    page = parse(response), on a blocking thread, at most one parse per CPU
    apply URL and host transitions
    queue same-host links while depth < max_depth; the host's share of page_budget: plans/2026-12-17-page-budget
    count links to other hosts in host_links
  schedule host: next session at least delay after the last request, rounded up to whole seconds
  release host
on any error of a session: next session of the host after 1 h
when the indexer stops: the host is postponed, all workers stop, and the process exits with an error
```

Turns of hosts are kept in memory and shared by the crawler and deep search (section 7a); they pace page requests, while a stale robots.txt is fetched before a turn is claimed. A claimed turn holds the host until its request ends; a request that deep search abandons at its deadline holds the host for `timeout_secs` and the delay after the claim. 429 or 503 of a page set the turn to the end of its back-off, and 429 or 5xx of robots.txt to 1 h later.

## 3. Flows

![Crawling and indexing](images/3-01-pipeline.svg)

One process runs crawler workers, one indexer task and the HTTP API. Workers send `IndexOp`s to the indexer over a bounded channel; the indexer commits every `commit_secs` and at shutdown; the API reads the index through a reader that reloads after each commit. A URL is marked Fetched when its page is sent, before the commit; the deployment gives the process enough time to stop for its last commit.

## 4. API

`GET /search?q=<query>&page=<n>&lang=<en|de|all>`, response:

```json
{"query": "…", "results": [{"url": "…", "title": "…", "content": "…", "score": 1.0}]}
```

- 10 results per page, `page` from 1 to 50; a later page is empty.
- `lang` with primary subtag `en` or `de` searches the fields of that language; anything else searches both.

`GET /status`: counts of hosts and URLs by state, and of indexed documents, read through a separate read-only connection.

`POST /sites` with `{"hosts": ["example.org"]}`: adds hosts as in `gwundernas add`.

`GET /healthz`: `ok`.

With `metrics_listen` set, a second listener serves `GET /metrics` in Prometheus' text format, without a token; the deployment keeps it off the public API:

| metric | type |
|---|---|
| `gwundernas_sessions_total`, `gwundernas_robots_requests_total`, `gwundernas_page_requests_total`, `gwundernas_pages_indexed_total`, `gwundernas_request_failures_total` | counter |
| `gwundernas_request_seconds_total`, `gwundernas_response_bytes_total` (bodies after decompression) | counter |
| `gwundernas_responses_total{status}` | counter |
| `gwundernas_searches_total`, `gwundernas_search_seconds_total` | counter |
| `gwundernas_documents` | gauge |
| `gwundernas_hosts{state}`, `gwundernas_urls{state}`, counted every 5 minutes | gauge |
| `gwundernas_data_bytes{part}`, measured every 5 minutes: `part="index"` the files under `index/`, `part="state"` `state.sqlite` with its `-wal` and `-shm` files; a missing file counts as 0, and a failed measurement keeps the last value | gauge |
| Memory of the process's cgroup v2, found at start from the line `0::/<path>` of `/proc/self/cgroup` under `/sys/fs/cgroup`, its files read at each scrape: `gwundernas_memory_bytes` from `memory.current` (anonymous memory, page cache of the files it read or wrote, kernel memory); `gwundernas_memory_stat_bytes{kind}` with `anon`, `active_file` and `inactive_file` of `memory.stat`, where `docker stats` shows `memory_bytes − inactive_file`; `gwundernas_memory_limit_bytes` from `memory.max` unless it is `max`; `gwundernas_memory_swap_bytes` from `memory.swap.current` where it exists. All are left out when `memory.current` or `memory.stat` cannot be read | gauge |

With `api_token_file` set, every route except `/healthz` requires `Authorization: Bearer <token>`, else 401. An empty token file is refused at start.

SearXNG reaches `/search` through its `json_engine`, with `results_query: results`, `url_query: url`, `title_query: title`, `content_query: content`, `paging: true`, `lang_all: all`, the token in `headers` and its `timeout` of 2 s as the browser deadline of R2.

## 5. Storage

`<data_dir>/state.sqlite`, WAL mode:

```sql
CREATE TABLE hosts (
  host TEXT PRIMARY KEY,
  rank REAL NOT NULL,
  source TEXT NOT NULL,
  state TEXT NOT NULL,
  failures INTEGER NOT NULL DEFAULT 0,
  next_fetch INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX hosts_rank ON hosts (rank DESC);

CREATE TABLE robots (
  host TEXT PRIMARY KEY,
  text TEXT NOT NULL,
  fetched INTEGER NOT NULL
);

CREATE TABLE urls (
  url TEXT PRIMARY KEY,
  host TEXT NOT NULL,
  depth INTEGER NOT NULL,
  state TEXT NOT NULL,
  status INTEGER,
  next_fetch INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX urls_due ON urls (host, state, depth); -- replaced by urls_order, plans/2026-12-17-page-budget

CREATE TABLE host_links (
  source TEXT NOT NULL,
  target TEXT NOT NULL,
  count INTEGER NOT NULL,
  PRIMARY KEY (source, target)
);
```

`host_links` records links between hosts for the own link graph of a later step; the first version crawls seeded, added and discovered hosts only.

`<data_dir>/index/`: tantivy index:

| field | type | indexed | stored |
|---|---|---|---|
| url | string | yes | yes |
| host | string | yes | yes |
| title | text | no | yes |
| excerpt | text | no | yes |
| title_en, title_de | text, stemmed | with positions | no |
| body_en, body_de | text, stemmed | frequencies only | no |
| rank | f64, fast | no | no |

A page fills the title and body fields of its language only. Tokenizers: simple tokenizer, long-token removal, lower-casing, the Snowball stemmer of the language, ASCII folding. Without positions in the body, a quoted phrase matches titles only.

Size, measured on synthetic data: about 260 bytes per URL row and 740 bytes per indexed document of 150 words; 100 million pages take about 100 GB.

## 6. Changes by module

| module | contents |
|---|---|
| `main.rs` | commands: `seed`, `add`, `run`, `search`, `status` |
| `config.rs` | TOML configuration with defaults |
| `store.rs` | SQLite schema and the transitions of section 2 |
| `seed.rs` | reading the first `top` hosts of a host ranks file, from a path or URL, gzip |
| `page.rs` | HTML parsing: title, meta description, robots directives of the meta tag and every `X-Robots-Tag` header, canonical, `hreflang` alternates, links, text, declared character set, language |
| `crawl.rs` | HTTP client, address policy, robots.txt, turns of hosts, page fetch and parse shared with deep search, batch claims, workers, sessions |
| `deep.rs` | deep search: live fetch, passages, reranker request (section 7a) |
| `index.rs` | schema, indexer task, search |
| `api.rs` | HTTP routes, token check |
| `metrics.rs` | Prometheus text format, counts and data sizes refreshed every 5 minutes, memory of the process's cgroup read at each scrape |

Configuration defaults:

```toml
data_dir = "data"
listen = "127.0.0.1:8090"
# metrics_listen = "127.0.0.1:9108"
contact_url = "https://github.com/brenzi/gwundernas"
# api_token_file = "/run/secrets/gwundernas-token"

[crawl]
workers = 256
host_delay_secs = 5
session_pages = 10
page_budget = 100000000
max_depth = 5
max_page_bytes = 2000000
timeout_secs = 20
recrawl_days = 30
schemes = ["https", "http"]
allow_private_addresses = false
address_family = "any"

[index]
writer_memory_mb = 512
commit_secs = 60
```

256 workers at one request per 5 s fetch about 4.4 million pages a day, 100 million pages in about 23 days, within `recrawl_days`.

User agent: `gwundernas/<version> (+<contact_url>)`. robots.txt rules and meta robots or `X-Robots-Tag` directives for the agent `gwundernas` apply. The crawler ignores proxy variables of the environment. `address_family` limits connections to IPv4 or IPv6 addresses; the deployment sets `ipv4`.

Search:
1. Parse the query leniently over the title and body fields of the requested languages, title boosted 3, terms joined by AND; with no hit, terms joined by OR.
2. Collect `page * 50` candidates, scored `bm25 * (1 + rank)`.
3. Keep at most 2 results per host, in score order; while fewer than `page * 10` remain and more candidates exist, collect four times as many, up to 5,000.
4. Return results `(page - 1) * 10` to `page * 10`.

The process runs in a container whose memory and CPU limits are set by the deployment; `writer_memory_mb` bounds the indexer, and the reader uses the page cache within that limit.

## 7. Tests

| rule | test |
|---|---|
| R1, R2 | `crawl::serves_the_api_behind_a_token`: JSON shape, 401 without the token, `lang`, `/status`, `/sites`, `/healthz` |
| R5 | `index::stores_title_and_excerpt_but_not_body`; `index::delete_removes_a_page`; `crawl::removes_pages_that_disappear` |
| R6 | `crawl::stops_at_the_page_budget`; `crawl::excludes_a_site_in_another_language`; `crawl::follows_a_german_alternate_of_a_french_root`; `index::finds_english_and_german_stems`; the tests of plans/2026-12-17-page-budget |
| R7 | `crawl::crawls_english_pages_within_robots_txt`: robots.txt, user agent, external hosts not crawled; `crawl::waits_between_requests_to_a_host`: requests to a host at least the delay apart; `page::reads_directives_exactly_and_from_the_header`; `crawl::backs_off_when_the_root_is_unavailable`; `crawl::postpones_a_host_whose_robots_txt_fails`; `crawl::refuses_private_addresses`; `crawl::refuses_addresses_of_another_family` |
| R9 | `seed`: the first `top` hosts are read, reversed host names restored, header skipped, rank decreasing |
| section 2 | `store`: exclusion after consecutive failures only, `add` of an excluded host, scheduling without due URLs, requeue of a failed URL; `crawl::moves_a_redirected_root_to_its_target_host`; `crawl::removes_a_redirected_page_that_disappears`; `crawl::keeps_a_page_through_a_temporary_server_error`; `crawl::stops_when_the_indexer_stops`; `index::delete_removes_a_page` |
| metrics | `crawl::exposes_crawl_and_search_metrics`; `metrics::renders_the_text_format`; `metrics::measures_the_data_directory`; `metrics::refresh_keeps_the_last_measurement`; `metrics::reads_the_memory_of_a_cgroup`; `metrics::leaves_out_an_unset_limit_and_swap`; `metrics::finds_the_own_cgroup` |
| search | `index`: rank order, at most 2 results per host, full pages despite a dominant host, re-crawl replaces, OR fallback, page clamp |
| parse | `page`: title, description, canonical, links, character sets, alternates, script and style text left out |

The crawl tests run against local HTTP servers started by the test, with `allow_private_addresses = true`, except the test of that rule.

## 7a. Deep search (step 3)

`GET /search?q=<query>&mode=deep&lang=<...>` answers up to `rerank.candidates` results on page 1; a later page is empty. `mode` is `keyword`, the default, or `deep`; another value is refused with 400.

```
deep(query), within rerank.deadline_ms:
  candidates = keyword search, the first `rerank.candidates` results after the per-host limit
  for each candidate, in parallel, within rerank.fetch_timeout_ms:
    skip the fetch while the host's turn has not come (section 2),
      or its robots.txt, refreshed after 24 h, disallows the page
    claim the host's turn; GET the page through the crawler's fetcher:
      address policy, max_page_bytes, HTML only, back-off on 429 and 503
    404 or 410, or noindex of meta robots or X-Robots-Tag: drop the candidate
    HTML of the same host with text, parsed within the crawler's parse limit:
      passage = the window of rerank.passage_chars with the most query words at word starts
    otherwise: passage = stored excerpt
  POST rerank.url {model, query, documents: [first 200 characters of the title, "\n", passage], top_n}
    within what remains of the deadline
  results ordered by relevance_score; content = the 300-character window with the most query words
  reranker failed or late: candidates in keyword order, with their passages
```

Without `rerank.url`, `mode=deep` answers as a keyword search.

A bidirectional reranker on llama.cpp ranks a document only within one batch; the deployment runs it with `--ubatch-size` and `--batch-size` of at least 2048.

Agents over MCP reach deep search through SearXNG: `!gwai <query>` asks the engine `gwundernas-ai` alone, after an ordinary search.

Configuration:

```toml
[rerank]
# url = "https://<host>/v1/rerank"
model = "rerank"
# api_key_file = "/run/secrets/model-key"
candidates = 20
passage_chars = 1200
fetch_timeout_ms = 2500
deadline_ms = 4500
```

Metrics: `gwundernas_deep_searches_total`, `gwundernas_deep_search_seconds_total`, `gwundernas_live_fetches_total`, `gwundernas_live_fetch_skips_total`, `gwundernas_live_fetch_failures_total`, `gwundernas_rerank_failures_total`. Live fetches also count in the crawler's request, failure, response and status metrics.

SearXNG reaches deep search as the engine `gwundernas-ai`, `disabled: true`, shortcut `gwai`, `paging: false`, timeout 5 s; a shortcut selects an engine also when it is disabled.

Tests:

| rule | test |
|---|---|
| order | `crawl::deep_search_orders_by_the_reranker`: order, request body, key, one request to a host at a time |
| R5 | `crawl::deep_search_drops_vanished_pages_and_pages_that_opt_out`: 404, `X-Robots-Tag: noindex` |
| R7 | `crawl::deep_search_obeys_robots_txt_and_the_request_interval`; `crawl::deep_search_skips_a_host_in_back_off`: 429 of a page, 503 of robots.txt; `crawl::crawler_waits_for_a_back_off_met_by_deep_search`: one turns map for both; `crawl::deep_search_reads_at_most_the_page_limit`; `crawl::deep_search_keeps_the_stored_excerpt_of_pages_without_fresh_text`: not HTML, redirect to another host |
| R2 | `crawl::deep_search_answers_in_time_when_a_site_is_slow`; `crawl::deep_search_keeps_keyword_order_when_the_reranker_is_late_or_fails` |
| API | `crawl::serves_deep_search_through_the_api`: JSON shape, page 2, `mode` values, without a reranker |
| metrics | `metrics::renders_the_text_format` |
| passage | `deep::passage_*`: richest window, end of text, case where lowercase changes lengths, word starts, multibyte text |

## 8. Order of work

1. This pull request: the specification and the first version: seed, crawl, index, search, API, container image, CI. No language model, no live fetch, no site layer.
2. Deployment in the owner's infrastructure repository, and SearXNG's engine `gwundernas`.
3. Live fetch and reranking with a resident reranking model, for agents over MCP and an opt-in engine `gwundernas-ai` (section 7a). Query rewriting with a language model follows if reranked results need it.
4. Own link graph ranking from `host_links`, and crawling of hosts it discovers.
5. Site layer.
