# Page budget by rank and links: specification

Sitemaps (Q2) and the own count of linking sites in a site's share (Q1) are left out, as their questions recommend.

## 1. Types

```rust
pub struct CrawlConfig {
    pub page_budget: u64,
    …
}
```

`page_budget` replaces `pages_per_host`; default 100,000,000.

## 2. State machines

The share of a host, in pages:

```
weight(rank) = 10 ^ ((1 - 1 / rank) / 2)
pages(rank)  = max(1, floor(page_budget * weight(rank) / max(total, weight(rank))))
total        = sum of weight(rank) over the hosts that are not Excluded,
               measured at most every 10 minutes
```

`weight` is position^-½ for the harmonic centrality position from which the seed derived the rank (`rank = 1 / (1 + log10(position))`).

Order of a host's URLs that are not Skipped:

```
depth > 0, referrers descending, depth, state = Queued, url
```

`referrers` is the number of other hosts whose fetched pages have linked to the URL since it was first linked, skipped pages included; a URL that replaces another, as its canonical URL or its same-host redirect target, receives the other's referring hosts too. Among URLs of equal referrers and depth, fetched ones stay ahead of queued ones, so that a newly found link evicts no page of equal rank. The first `pages(rank)` URLs of the order are admitted; the first `4 * pages(rank)` are kept. A URL that moves into the admitted set of an idle host is fetched at that host's next session, within one recrawl period.

Queueing a URL that is present lowers its depth to the smaller one and refreshes its referrers.

URL states, changed rows only:

| state | event | next state |
|---|---|---|
| Fetched, Failed | behind the host's first `pages` URLs at the start of a session | Queued, `status` NULL, `next_fetch = 0`; `Delete` to the index |
| Queued | behind the host's first `4 * pages` URLs at the end of a session, or the host is Excluded | row deleted |
| (none) | a fetched page of another host links to it, and its host is Active | Queued, depth 1 |
| Queued | the root of a Pending host fails with one scheme | row deleted; the next scheme's root or, after the failure count, the first scheme's root Queued |
| Queued | robots.txt disallows a URL of a Pending host, which holds roots only | host Excluded |
| Fetched, Failed | 429, 503 or an outage | unchanged state, `next_fetch` at the end of the back-off |
| Queued, Fetched, Failed | the response comes from another URL of the same host | Skipped; `Delete` of the URL; the final URL Queued at the same depth, with the referring hosts of the URL |

Crawl session of one worker, changed lines marked `*`:

```
loop:
  host = next from a batch of up to 1,000 due hosts, highest rank first, not claimed
  claim host
  robots = cached robots.txt of host, refreshed after 24 h
  delay = max(config.host_delay, robots crawl-delay capped at 60 s)
* pages = pages(rank of host)
* evict the Fetched and Failed URLs of host behind its first pages URLs
* if host has no URL of depth 0: queue root of the first scheme
* for up to session_pages of the host's first pages URLs, Queued, Fetched or Failed, next_fetch <= now, in order:
*   if robots disallows url: the host Excluded and the session ended if it is Pending, else Skipped; continue
    turn = the host's turn
    turn more than delay away: next session at the turn; end the session
    claim the turn; wait for it, or stop
    response = GET url, through the resolver that returns public addresses of address_family only
    the host's turn = delay after the response, or the end of a back-off
    page = parse(response), on a blocking thread, at most one parse per CPU
    apply URL and host transitions
*   queue same-host links while depth < max_depth
    count links to other hosts in host_links
*   collect the URLs of links to other hosts
* add a referrer of each collected URL: (URL, host)
* delete the Queued URLs of host behind its first 4 * pages URLs
* schedule host: next session at the earliest next_fetch of its first pages URLs that are Queued, Fetched or Failed,
*   at least delay after the last request; without such URLs, at now + recrawl_days
  release host
```

Adding referrers, in one transaction:

```
for url in collected, host_key(url) = target:
  if target is Active and (url, source) is not in url_referrers:
    insert (url, source) into url_referrers
    queue url for target at depth 1
    referrers of url = rows of url in url_referrers
```

## 5. Database

Migration at `Store::open`, by `PRAGMA user_version` read inside an immediate transaction, so that a second process waits for the first:

```sql
-- user_version 0 → 1
ALTER TABLE urls ADD COLUMN referrers INTEGER NOT NULL DEFAULT 0;
CREATE TABLE url_referrers (
  url TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY (url, source)
) WITHOUT ROWID;
DROP INDEX urls_due;
CREATE INDEX urls_order ON urls (host, depth > 0, referrers DESC, depth, state = 'queued', url);
DELETE FROM urls WHERE depth = 0 AND state = 'failed' AND next_fetch = 9223372036854775807;
PRAGMA user_version = 1;
```

A new state file is created with the first version's schema and migrated the same way. Existing URLs start with 0 referrers; the first recrawl period collects them. Building `urls_order` reads every URL row once at the first start.

## 6. Changes by module

| module | change |
|---|---|
| `config.rs` | `page_budget` replaces `pages_per_host` |
| `store.rs` | migration; `ranks` of hosts not Excluded through the read-only connection; `evict`, `due_urls`, `prune`, `schedule_host` over the order and a share; `queue_urls` without a limit, lowering depths; `move_url`; `has_root`; `add_referrers` |
| `crawl.rs` | `weight`, the measured total and `share`; session as in section 2; links to other hosts collected as URLs; same-host redirects and canonical URLs moved; failed scheme roots Skipped; Queued URLs of an Excluded host deleted |
| `README.md`, `gwundernas.example.toml` | `page_budget` and the crawler's description |

## 7. Tests

| rule | tests |
|---|---|
| R1 | `crawl::shares_grow_with_rank_and_fill_the_budget` |
| R2 | `store::orders_root_then_referrers_then_depth`; `store::records_referrers_of_active_hosts_only`; `store::a_moved_url_keeps_its_referrers`; `store::queueing_a_url_again_lowers_its_depth`; `crawl` integration: `admits_a_page_that_another_site_links_to`, which also evicts a page |
| Pending hosts | `crawl` integration: `excludes_a_host_whose_root_redirects_where_robots_txt_disallows`, `falls_back_to_http_and_forgets_the_https_root` |
| R3 | `store::evicts_fetched_urls_behind_the_share`; `store::keeps_candidates_up_to_four_shares`; `store::schedules_by_admitted_urls_only`; `store::a_requeued_page_keeps_its_place`; `crawl` integration: `stops_at_the_page_budget` |
| R4 | `store::skipped_urls_take_no_place`; `crawl` integration: `fills_the_place_of_a_skipped_page` |
| R5 | `store::counts_each_linking_host_once` |
| migration | `store::migrates_the_first_schema` |

## 8. Order of work

1. gwundernas: this change.
2. chesa-ansible: `gwundernas_commit` of its merge, and `page_budget` in place of `pages_per_host`: 20,000,000 for 64 workers, from the measured 687,000 indexed pages a day over 30 days.
