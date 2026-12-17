# gwundernas

A web crawler and search index that SearXNG asks as one more search engine, beside the large ones. When those refuse a search, its own results remain.

- Crawls the best-ranked English and German sites, starting from Common Crawl's host ranks, and sites you add.
- Keeps a title, a short excerpt and a keyword index of each page, not the page itself.
- Answers over HTTP in the shape of SearXNG's `json_engine`.

The plan and its decisions are in [`plans/`](plans/2026-12-13-own-search-index/).

## Install

Download the archive for your system from the [releases](https://github.com/brenzi/gwundernas/releases): Linux on x86_64 or aarch64 (glibc 2.35 or later), or macOS on Apple silicon. Check it against its `.sha256` file, unpack it and run `./gwundernas --help`. Or build it with `cargo build --release`, or use the container image below.

## Commands

```sh
gwundernas -c gwundernas.toml seed <host-ranks.txt.gz or URL> --top 1000000
gwundernas -c gwundernas.toml add example.org docs.example.net
gwundernas -c gwundernas.toml run
gwundernas -c gwundernas.toml search "alpine glaciers" --lang en
gwundernas -c gwundernas.toml status
```

`run` crawls, indexes and serves the API in one process. `seed` reads the first lines of a host ranks file of the [Common Crawl web graph](https://commoncrawl.org/web-graphs), which is sorted by rank, so the top million hosts are about the first 30 MB of the download.

## Configuration

Every setting has a default; [`gwundernas.example.toml`](gwundernas.example.toml) lists them.

## API

| route | response |
|---|---|
| `GET /search?q=<query>&page=<n>&lang=<en, de or all>` | `{"query": …, "results": [{"url", "title", "content", "score"}]}`, 10 per page |
| `GET /search?q=<query>&mode=deep` | the same shape: up to `[rerank] candidates` (20) keyword results, fetched again and ordered by a reranking model; a later page is empty |
| `GET /status` | indexed documents, hosts and URLs by state |
| `POST /sites` `{"hosts": [...]}` | adds sites |
| `GET /healthz` | `ok` |

With `api_token_file` set, every route except `/healthz` requires `Authorization: Bearer <token>`.

## Deep search

With `[rerank] url` set to a reranking endpoint such as llama.cpp's `/v1/rerank` with a model like bge-reranker-v2-m3, `mode=deep` fetches the best keyword results again, picks the passage of each page richest in the query's words, and orders them by the reranker's relevance score. Pages that are gone or opt out drop out; if the reranker fails or misses `deadline_ms`, the results come back in keyword order.

Fetching again follows the crawler's rules: robots.txt at most a day old, the page size limit, one page request to a site at a time, the delay after the site's last page request and its back-off. A page not fetched in time keeps its stored excerpt.

A bidirectional reranker on llama.cpp ranks a document only within one batch: run it with `--ubatch-size` and `--batch-size` of at least 2048, for the query, a title of up to 200 characters and a passage of `passage_chars`.

A second SearXNG engine reaches deep search:

```yaml
  - name: gwundernas-ai
    engine: json_engine
    shortcut: gwai
    disabled: true
    categories: [general]
    paging: false
    lang_all: all
    search_url: https://<host>/search?q={query}&lang={lang}&mode=deep
    headers:
      Authorization: Bearer <token>
    results_query: results
    url_query: url
    title_query: title
    content_query: content
    timeout: 5.0
```

`disabled: true` keeps it out of ordinary searches; `!gwai <query>` selects it, also for agents that search through SearXNG.

## Metrics

With `metrics_listen` set, `GET /metrics` on that address serves Prometheus metrics without a token: sessions, robots.txt and page requests, indexed pages, failures, responses by HTTP status, request time, response bytes, searches and search time, documents in the index, hosts and URLs by state, and the bytes of the index and of the crawl state on disk, measured every 5 minutes; the memory of the process's cgroup v2, such as its container: memory charged with page cache, its anonymous and file parts, the limit and swap, where `docker stats` shows memory charged minus inactive file pages; for deep search, searches and their time, page requests, pages skipped or failed, and reranker failures. Keep that address private.

## SearXNG

```yaml
engines:
  - name: gwundernas
    engine: json_engine
    shortcut: gw
    categories: [general]
    paging: true
    lang_all: all
    search_url: https://<host>/search?q={query}&page={pageno}&lang={lang}
    headers:
      Authorization: Bearer <token>
    results_query: results
    url_query: url
    title_query: title
    content_query: content
    timeout: 2.0
```

## Crawler

The crawler identifies itself as `gwundernas/<version> (+https://github.com/brenzi/gwundernas)`, obeys robots.txt and robots directives for the agent `gwundernas` and its crawl delay, sends one page request to a host at a time and waits at least 5 seconds after it, also for deep search, backs off on 429 and 503, fetches public addresses only, of the `address_family` configured, and removes pages from the index that disappear or opt out. It ignores proxy variables of the environment.

`page_budget` is the number of pages kept in the index and fetched again in one recrawl period, `recrawl_days`, across all sites: about the pages indexed per second, from the metrics, times 86,400 times `recrawl_days`. Each site that is not excluded receives a share in proportion to position^-½ of its host rank. Within its share, a site's home page comes first, then the pages that the most other sites link to, then the shallowest pages. Pages that are skipped, such as noindex pages, take no place, and pages that fall behind the share are removed from the index.

## Container

```sh
docker build -t gwundernas .
docker run -v gwundernas-data:/data -v ./gwundernas.toml:/etc/gwundernas.toml:ro -p 8090:8090 gwundernas
docker run --rm -v gwundernas-data:/data -v ./gwundernas.toml:/etc/gwundernas.toml:ro gwundernas --config /etc/gwundernas.toml seed <URL> --top 1000000
```

## Licence

GPL-3.0, see [LICENSE](LICENSE).
