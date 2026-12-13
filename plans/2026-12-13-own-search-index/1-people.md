# gwundernas, an own search index: for people

## 1. Problem

Every search of the owner and of the agents depends on the large search engines, which often rate-limit them. An own index answers part of the searches without them.

## 2. User stories

- U1. The owner searches in a browser at the existing SearXNG address and sees results of the own index beside those of the other engines.
- U2. An agent searches over the existing MCP tools and receives results of the own index beside the others, within 5 seconds.
- U3. When the large engines refuse a search, the owner and the agents still receive the results of the own index.
- U4. The owner or an agent adds a site, and its pages become searchable.
- U5. A site owner who sees the crawler in the logs finds out who runs it, and can exclude it with robots.txt.
- U6. The owner uses the language models on the index host while the index is built, without noticeable delay.

## 3. Product surface

- SearXNG: one more engine, named `own`, in the result list and in the engine settings.
- MCP: unchanged tools; results of `own` are among the results.
- A public page that describes the crawler and gives a contact.
- A command on the index host to add a site and to show the state of crawl and index.

## 4. Flows

```mermaid
sequenceDiagram
    participant U as Owner or agent
    participant S as SearXNG
    participant Q as Query service
    participant E as Other engines
    U->>S: query
    par
        S->>Q: query
        Q->>Q: index, site layer, optional rewrite and rerank
        Q-->>S: ranked results
    and
        S->>E: query
        E-->>S: results, or a refusal
    end
    S-->>U: merged results
```

```mermaid
flowchart LR
    seed[Seed list, one download] --> frontier
    add[Site added by owner or agent] --> frontier
    frontier[Frontier] --> crawler[Crawler]
    web[(Web)] --> crawler
    crawler --> parse[Parse, language filter]
    parse --> index[Keyword index]
    parse --> links[Link graph] --> frontier
    parse --> describe[Describe and embed sites] --> sites[Site layer]
```

## 5. Principles and rules

- R1 (U1, U2, U3). The own index is one more engine of SearXNG; the existing engines stay and are asked on every search, as today.
- R2 (U2). The query service answers within 5 seconds; without a loaded model it answers from the keyword index alone.
- R3 (U2, U6). Only models that stay loaded on the index host take part in a query.
- R4 (U1, U2). Everything new runs on one host, the index host; SearXNG stays where it runs.
- R5 (U1, U2). The index keeps a title and a short excerpt of each page, not its text; the best pages are fetched at query time.
- R6 (U4). The index covers the 500,000 best-ranked English and German sites, a few hundred pages each, and every site the owner or an agent adds.
- R7 (U5). The crawler has its own name, obeys robots.txt, limits its requests per site, and crawls without a proxy.
- R8 (U6). Crawling, parsing and indexing run within a limit of CPU and memory; work on the GPU yields to interactive use.
- R9 (U1, U2). The ranking of sites starts from a list of hosts downloaded once; no other service is needed to run the index.
- R10. The new components are written in Rust.

## 6. System design

```mermaid
flowchart TB
    subgraph front[SearXNG host]
        searxng[SearXNG] --- mcp[MCP server]
    end
    subgraph host[Index host]
        query[Query service]
        index[(Keyword index)]
        sites[(Site layer)]
        crawler[Crawler] --> builder[Parser and indexer] --> index
        builder --> describer[Site describer] --> sites
        query --> index
        query --> sites
        query --> models[Language models: rewrite, embed, rerank]
        describer --> models
        query --> fetch[Live fetch]
    end
    searxng --> query
    searxng --> others[Other engines]
    crawler --> web[(Web)]
    fetch --> web
```

## 7. Core types

```rust
struct Query { text: String, languages: Vec<Language>, limit: u16 }
struct SearchResult { url: Url, title: String, excerpt: String, score: f32 }
struct Site { host: Host, rank: f32, description: String, vector: Vec<u8>, source: SiteSource }
enum SiteSource { Seed, Added, Discovered }
enum Language { English, German }
```
