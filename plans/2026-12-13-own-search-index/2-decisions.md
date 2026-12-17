# gwundernas, an own search index: decisions

All decisions were made in conversation on 2026-12-13.

## Purpose and users

- D1 (R1). The own index serves the owner in a browser and the agents over MCP.
- D2 (R2). A search of an agent answers within 5 seconds; slower than today is accepted.
- D21 (R2). In the browser, SearXNG waits for gwundernas at most 2 seconds; language-model steps run only for agents over MCP and for an opt-in shortcut.
- D3 (R1). The own index is added to SearXNG beside all existing engines; SearXNG stays on its host.
- D4 (R1, Q2). The existing engines are asked on every search, as today.

## Hosts and resources

- D5 (R4). Crawler, index, query service and model work run on one host, the index host.
- D6 (R5). The index has a fixed budget of disk on the index host.
- D7 (R8). The work uses the index host's idle CPU; the language models stay usable.

## Content

- D8 (R6). English and German pages only, for now.
- D9 (R6, Q5). The 500,000 best-ranked sites, plus sites the owner or an agent adds, within one page budget for all sites (plans/2026-12-17-page-budget, D1).
- D10 (R9). A one-time download of Common Crawl's host ranks seeds the ranking; no other use of a third party to run the index.
- D11 (Q3). Fast recrawling of news and data sites is decided after the index runs.

## Crawler

- D12 (R7, Q4). A named bot with a public contact page, crawling over IPv4 only.

## Implementation

- D13 (R10). Rust is the core language.
- D14 (R10, Q1). An own pipeline is built on the tantivy library; no existing engine is adopted.
- D15 (R10, Q6). The code and the plan are in a new public repository of the owner; the agents work in a fork of it.
- D16 (Q8). The first version ranks by keywords and link graph; the site layer is added as a second step and compared on the owner's searches.
- D17 (R8, Q9). The index and the build work start with a fixed limit of memory, changed after measurement.
- D18 (R7, Q7). The project and its repository are named gwundernas; the bot is named after it.
- D19 (R7, Q7). The bot's contact page is decided after a working first version; until then the bot's user agent names the public repository.
- D20. A working first version comes before every refinement.
