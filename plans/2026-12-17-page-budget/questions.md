# Page budget by rank and links: questions

## Q1. Links between sites in the share of a site (D1)

D1 divides the budget by rank and by the number of other sites linking to a site. Every crawled site has a rank from Common Crawl's host ranks, which are computed from links between sites over Common Crawl's whole web graph; the own crawl sees a small part of that graph. Sites without a rank are crawled only when the owner adds them or a ranked site redirects to them.

- A. Share by rank alone in this change; links between sites enter the share when sites outside the host ranks are crawled. Same result for every site crawled today, less code.
- B. Share by rank and by the own count of linking sites now. Shares change little, as the own count covers a small part of what the rank already measures.

Recommendation: A.

## Q3. Fetches spent on skipped pages (D3)

Skipped pages take no place (D3), so a site keeps fetching through noindex pages, pages in other languages and pages with a canonical URL elsewhere until its share holds indexable pages. Each skipped URL is fetched once, as Skipped is final; on a site where one page in ten of its order is indexable, that is about ten fetches per indexed page, once.

- A. As specified; `page_budget` is calibrated from indexed pages per second rather than requests per second, and `rate(gwundernas_page_requests_total) / rate(gwundernas_pages_indexed_total)` is watched in the first period.
- B. Skipped pages free places only up to the share again, so a site's fetches stay below twice its share.

Recommendation: A, and B if the ratio stays above about 1.5.

## Q4. What counts as another site (R5)

A referrer is counted per host. Hosts of one organisation, such as www., docs. and blog., link to each other's menus on every page, and each adds one referrer to those menu pages.

- A. Per host, as specified. Pages that many independent sites cite rank far ahead of one sibling's menu; on small sites without links from elsewhere, menu pages linked by a sibling come first.
- B. Per registrable domain, by the public suffix list: a new dependency, and addresses and hosts with ports kept as they are.

Recommendation: A in this change, and B if the first period shows sibling menus ahead of cited pages on the owner's searches.

## Q2. Sitemaps (D2)

D2 makes the URLs of a site's sitemaps candidates. Order (R2) ranks candidates by the number of linking sites and then by depth; a sitemap gives neither, so its URLs would rank with the links of the home page. A sitemap can list hundreds of thousands of URLs and has to be fetched within the site's request interval.

- A. Sitemaps in a later change, after the order by linking sites is measured on the owner's searches. This change fetches no sitemaps.
- B. Sitemaps in this change: robots.txt `Sitemap:` lines and `/sitemap.xml`, gzip and sitemap indexes, URLs as candidates at depth 1, up to the candidate limit.

Recommendation: A.
