# gwundernas, an own search index: specification

## 1. Types

```rust
enum Language { English, German }

enum HostState { Pending, Active, Excluded }

enum UrlState { Queued, Fetched, Failed, Skipped }

struct HostRow { state: HostState, rank: f32, robots: Option<String>, robots_fetched: Option<i64> }

struct DueUrl { url: String, depth: u32 }

struct Parsed {
    title: String,
    description: String,
    text: String,
    links: Vec<Url>,
    canonical: Option<Url>,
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

struct SearchResult { url: String, title: String, content: String, score: f32 }
```

A host is its lower-case name, with `:port` when the URL names a port. Its source, `seed` or `added`, is stored in the `hosts` table.

`rank` of a seed host: `1 / (1 + log10(position))`, with `position` its harmonic centrality position in the Common Crawl host ranks file. An added host has rank 0.5 or its seed rank, whichever is higher.

## 2. State machines

Host:

| state | event | next state |
|---|---|---|
| Pending | root page in a configured language | Active |
| Pending | root page in another language, not HTML or not 2xx, or robots.txt disallows the root | Excluded |
| Pending | root page redirects to another host | Excluded; the target host is added as a seed with the same rank |
| Pending | root page unreachable with every scheme, 3 times, an hour apart | Excluded |
| any | robots.txt answers 5xx or 429 | unchanged, next session after an hour |
| any | robots.txt unreachable with every scheme | failure counted, Excluded at 3, next session after an hour |
| Active | page limit reached | Active, no new URLs queued |
| Excluded | `add` by the owner | Pending |

URL:

| state | event | next state |
|---|---|---|
| Queued | 2xx HTML, indexable | Fetched, `next_fetch = now + recrawl_days` |
| Queued | robots.txt disallows, not HTML, other language, noindex, redirect to another host | Skipped |
| Queued | network error or non-2xx | Failed |
| Fetched | `next_fetch <= now` | eligible again, as Queued |

Crawl session of one worker:

```
loop:
  host = next host: state Pending or Active, next_fetch <= now, not claimed, highest rank
  claim host
  robots = cached robots.txt of host, refreshed after 24 h
  delay = max(config.host_delay, robots crawl-delay capped at 60 s)
  if host has no URL: queue root
  for up to session_pages URLs of host, lowest depth first, next_fetch <= now:
    if robots disallows url: Skipped; continue
    response = GET url
    page = parse(response)
    apply URL and host transitions
    if page indexable: send to indexer
    queue same-host links while host.pages + queued < pages_per_host and depth < max_depth
    sleep delay
  host.next_fetch = now + delay
  release host
```

## 3. Flows

![Crawling and indexing](images/3-01-pipeline.svg)

One process runs crawler workers, one indexer task and the HTTP API. Workers send pages to the indexer over a bounded channel; the indexer commits every `commit_secs`; the API reads the index through a reader that reloads after each commit.

## 4. API

`GET /search?q=<query>&page=<n>&lang=<en|de|all>`, response:

```json
{"query": "…", "results": [{"url": "…", "title": "…", "content": "…", "score": 1.0}]}
```

- 10 results per page, `page` from 1.
- `lang=en` or `de` searches the fields of that language; anything else searches both.

`GET /status`: counts of hosts and URLs by state, and of indexed documents.

`POST /sites` with `{"hosts": ["example.org"]}`: adds hosts as in `gwundernas add`.

`GET /healthz`: `ok`.

With `api_token_file` set, every route except `/healthz` requires `Authorization: Bearer <token>`, else 401.

SearXNG reaches `/search` through its `json_engine`, with `results_query: results`, `url_query: url`, `title_query: title`, `content_query: content`, `paging: true`, `lang_all: all` and the token in `headers`.

## 5. Storage

`<data_dir>/state.sqlite`, WAL mode:

```sql
CREATE TABLE hosts (
  host TEXT PRIMARY KEY,
  rank REAL NOT NULL,
  source TEXT NOT NULL,
  state TEXT NOT NULL,
  language TEXT,
  pages INTEGER NOT NULL DEFAULT 0,
  failures INTEGER NOT NULL DEFAULT 0,
  robots TEXT,
  robots_fetched INTEGER,
  next_fetch INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX hosts_due ON hosts (state, next_fetch, rank);

CREATE TABLE urls (
  url TEXT PRIMARY KEY,
  host TEXT NOT NULL,
  depth INTEGER NOT NULL,
  state TEXT NOT NULL,
  status INTEGER,
  next_fetch INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX urls_due ON urls (host, state, depth);

CREATE TABLE host_links (
  source TEXT NOT NULL,
  target TEXT NOT NULL,
  count INTEGER NOT NULL,
  PRIMARY KEY (source, target)
);
```

`host_links` records links between hosts for the own link graph of a later step.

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

A page fills the title and body fields of its language only. Tokenizers: simple tokenizer, long-token removal, lower-casing, the Snowball stemmer of the language, ASCII folding.

## 6. Changes by module

| module | contents |
|---|---|
| `main.rs` | commands: `seed`, `add`, `run`, `search`, `status` |
| `config.rs` | TOML configuration with defaults |
| `store.rs` | SQLite schema and the transitions of section 2 |
| `seed.rs` | reading the first `top` lines of a host ranks file, from a path or URL, gzip |
| `page.rs` | HTML parsing: title, meta description, meta robots, canonical, links, text, language |
| `crawl.rs` | HTTP client, robots.txt, workers, sessions |
| `index.rs` | schema, indexer task, search |
| `api.rs` | HTTP routes |

Configuration defaults:

```toml
data_dir = "data"
listen = "127.0.0.1:8090"
contact_url = "https://github.com/brenzi/gwundernas"
# api_token_file = "/run/secrets/gwundernas-token"

[crawl]
workers = 64
host_delay_secs = 5
session_pages = 10
pages_per_host = 200
max_depth = 5
max_page_bytes = 2000000
timeout_secs = 20
recrawl_days = 30
schemes = ["https", "http"]

[index]
writer_memory_mb = 512
commit_secs = 60
```

User agent: `gwundernas/<version> (+<contact_url>)`.

Search:
1. Parse the query leniently over the title and body fields of the requested languages, title boosted 3, terms joined by AND.
2. With no hit, parse again with terms joined by OR.
3. Collect `page * 50` candidates, scored `bm25 * (1 + rank)`.
4. Keep at most 2 results per host, in score order; return results `(page - 1) * 10` to `page * 10`.

The process runs in a container whose memory limit is set by the deployment; `writer_memory_mb` bounds the indexer, and the reader uses the page cache within that limit.

## 7. Tests

| rule | test |
|---|---|
| R1, R2 | `api`: `/search` returns the JSON shape of section 4; a request without the token gets 401 |
| R5 | `index`: a stored document holds title and excerpt, no body |
| R6 | `crawl`: a site with 5 pages and `pages_per_host = 3` gets 3 pages indexed; a French page is not indexed; an external link is not crawled |
| R7 | `crawl`: a path disallowed by robots.txt is not fetched; every request carries the user agent |
| R9 | `seed`: the first `top` lines are read, reversed host names restored, header skipped, rank decreasing |
| R6 | `index`: an English query finds a page by its stem; a German query finds a German page by its stem; `crawl`: a site whose root page is French is excluded |
| search | `index`: a higher-ranked host is ordered first at equal text score; at most 2 results per host; a re-crawled URL replaces its document; OR fallback when AND has no hit |
| parse | `page`: title, description, noindex, nofollow, canonical, links resolved, script and style text left out |

The crawl tests run against a local HTTP server started by the test.

## 8. Order of work

1. This pull request: the specification and the first version: seed, crawl, index, search, API, container image, CI. No language model, no live fetch, no site layer.
2. Deployment in the owner's infrastructure repository, and SearXNG's engine `gwundernas`.
3. Live fetch and reranking with a resident language model.
4. Own link graph ranking from `host_links`.
5. Site layer.
