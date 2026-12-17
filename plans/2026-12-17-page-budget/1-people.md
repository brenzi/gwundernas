# Page budget by rank and links: for people

## 1. Problem

Each site may keep 200 URLs, taken in the order its links appear, kept forever, and counted also when they are skipped. Menus fill the 200 places first, so the pages that answer searches, such as a documentation page that many other sites cite, are never fetched; small sites and large ones get the same 200.

## 2. User stories

- U1. When the owner searches for a topic that a well-known site documents, the page of that site that other sites link to is among the results.
- U2. When the crawl has run for one recrawl period, its pages are spread over the sites by their rank: more pages of the best-ranked sites, fewer of the others, within what the crawler fetches in that period.
- U3. When a site marks a page noindex or a page disappears, another page of that site takes its place.

## 5. Principles and rules

- R1 (U2). One page budget is set for all sites together: the pages the crawler can fetch in one recrawl period. Each site receives a share that grows with its rank and with the number of other sites linking to it.
- R2 (U1). Within a site, its home page comes first, then the pages linked from the most other sites, then the shallowest pages; the pages listed in its sitemaps are candidates too.
- R3 (U1, U3). A site's pages in the index are the first pages of R2's order, up to its share; a page that falls behind is removed from the index, and a page that moves ahead is fetched.
- R4 (U3). Pages that were skipped, such as noindex pages, pages in other languages and pages that are gone, take no place in a site's share.
- R5 (U1). A link from another site counts once per linking site.

## 6. System design

```mermaid
flowchart LR
  ranks[(host ranks)] --> share[share of the page budget per site]
  page[fetched page] --> same[links within the site]
  page --> other[links to other sites]
  other --> referrers[(linking sites per URL)]
  same --> candidates[(candidate URLs per site)]
  referrers --> candidates
  candidates --> order[order: home page, most linking sites, shallowest]
  share --> admitted[first pages of the order, up to the share]
  order --> admitted
  admitted --> fetch[fetched and indexed]
  order --> evicted[pages behind the share: removed from the index]
```

## 7. Core types

```rust
struct CrawlConfig { page_budget: u64, … }
```
