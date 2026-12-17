# gwundernas, an own search index: overview

## 1. Problem

Every search of the owner and of the agents depends on the large search engines, which often rate-limit them. An own index answers part of the searches without them. A language model that the owner runs can improve its results; the index works without one.

## 2. User stories

- U1. The owner searches in a browser at the existing SearXNG address and sees results of the own index beside those of the other engines.
- U2. An agent searches over the existing MCP tools and receives results of the own index beside the others, within 5 seconds.
- U3. When the large engines refuse a search, the owner and the agents still receive the results of the own index.
- U4. The owner or an agent adds a site, and its pages become searchable.
- U5. A site owner who sees the crawler in the logs finds out who runs it, and can exclude it with robots.txt.
- U6. The owner uses the language models on the index host while the index is built, without noticeable delay.
- U7. With a language model available, the owner and the agents get better-ordered results; without one, the search still answers.

## 3. Product surface

- SearXNG: one more engine, named `gwundernas`, in the result list and in the engine settings.
- MCP: unchanged tools; results of `gwundernas` are among the results.
- A public page that describes the crawler and gives a contact.
- A command on the index host to add a site and to show the state of crawl and index.

## 4. Flows

![A search: SearXNG asks gwundernas and the other engines, and merges the results](images/1-01-query-flow.svg)

![Building the index: seed list and added sites, frontier, crawler, parser, keyword index, link graph, site layer](images/1-02-build-flow.svg)

## 5. Principles and rules

- R1 (U1, U2, U3). The own index is one more engine of SearXNG; the existing engines stay and are asked on every search, as today.
- R2 (U1, U2, U7). A search in the browser is answered from the keyword index within 2 seconds. Language-model steps run only for agents over MCP and for an engine the owner chooses explicitly, within 5 seconds in total; without a loaded model the keyword index answers alone.
- R11 (U7). Language models are optional: they rewrite queries, reorder results and describe sites; every function has a path without them.
- R3 (U2, U6). Only models that stay loaded on the index host take part in a query.
- R4 (U1, U2). Everything new runs on one host, the index host; SearXNG stays where it runs.
- R5 (U1, U2). The index keeps a title and a short excerpt of each page, not its text; the best pages are fetched at query time.
- R6 (U4). The index covers the 500,000 best-ranked English and German sites and every site the owner or an agent adds, within one page budget for all sites (plans/2026-12-17-page-budget).
- R7 (U5). The crawler has its own name, obeys robots.txt, limits its requests per site, and connects over IPv4 only.
- R8 (U6). Crawling, parsing and indexing run within a limit of CPU and memory; work on the GPU yields to interactive use.
- R9 (U1, U2). The ranking of sites starts from a list of hosts downloaded once; no other service is needed to run the index.
- R10. The new components are written in Rust.

## 6. System design

![Components on the SearXNG host and on the index host](images/1-03-system.svg)

## 7. Core types

```rust
struct Query { text: String, languages: Vec<Language>, limit: u16 }
struct SearchResult { url: Url, title: String, excerpt: String, score: f32 }
struct Site { host: Host, rank: f32, description: String, vector: Vec<u8>, source: SiteSource }
enum SiteSource { Seed, Added, Discovered }
enum Language { English, German }
```
