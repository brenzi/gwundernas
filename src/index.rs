use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use serde::Serialize;
use tantivy::collector::TopDocs;
use tantivy::query::{Query, QueryParser};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STORED, STRING, Schema, TextFieldIndexing, TextOptions, Value,
};
use tantivy::tokenizer::{
    AsciiFoldingFilter, Language as StemLanguage, LowerCaser, RemoveLongFilter, SimpleTokenizer,
    Stemmer, TextAnalyzer,
};
use tantivy::{DocAddress, Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term};
use tokio::sync::mpsc;

use crate::page::Language;

pub const PAGE_SIZE: usize = 10;
pub const MAX_PAGE: usize = 50;
const CANDIDATES_PER_PAGE: usize = 50;
const MAX_CANDIDATES: usize = 5_000;
const PER_HOST: usize = 2;
const TITLE_BOOST: f32 = 3.0;

#[derive(Debug, Clone, PartialEq)]
pub struct Document {
    pub url: String,
    pub host: String,
    pub title: String,
    pub excerpt: String,
    pub text: String,
    pub language: Language,
    pub rank: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum IndexOp {
    Put(Document),
    Delete(String),
    DeleteHost(String),
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SearchResult {
    pub url: String,
    pub title: String,
    pub content: String,
    pub score: f32,
}

#[derive(Clone, Copy)]
struct Fields {
    url: Field,
    host: Field,
    title: Field,
    excerpt: Field,
    title_en: Field,
    title_de: Field,
    body_en: Field,
    body_de: Field,
    rank: Field,
}

pub struct SearchIndex {
    index: Index,
    reader: IndexReader,
    fields: Fields,
}

fn schema() -> (Schema, Fields) {
    let mut builder = Schema::builder();
    let analyzed = |tokenizer: &str, record: IndexRecordOption| {
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer(tokenizer)
                .set_index_option(record),
        )
    };
    let fields = Fields {
        url: builder.add_text_field("url", STRING | STORED),
        host: builder.add_text_field("host", STRING | STORED),
        title: builder.add_text_field("title", STORED),
        excerpt: builder.add_text_field("excerpt", STORED),
        title_en: builder.add_text_field(
            "title_en",
            analyzed("en_stem", IndexRecordOption::WithFreqsAndPositions),
        ),
        title_de: builder.add_text_field(
            "title_de",
            analyzed("de_stem", IndexRecordOption::WithFreqsAndPositions),
        ),
        body_en: builder
            .add_text_field("body_en", analyzed("en_stem", IndexRecordOption::WithFreqs)),
        body_de: builder
            .add_text_field("body_de", analyzed("de_stem", IndexRecordOption::WithFreqs)),
        rank: builder.add_f64_field("rank", FAST),
    };
    (builder.build(), fields)
}

fn analyzer(language: StemLanguage) -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(40))
        .filter(LowerCaser)
        .filter(Stemmer::new(language))
        .filter(AsciiFoldingFilter)
        .build()
}

impl SearchIndex {
    pub fn open(path: &Path) -> anyhow::Result<SearchIndex> {
        std::fs::create_dir_all(path)?;
        let (schema, fields) = schema();
        let directory = tantivy::directory::MmapDirectory::open(path)?;
        Self::with_index(Index::open_or_create(directory, schema)?, fields)
    }

    pub fn in_memory() -> anyhow::Result<SearchIndex> {
        let (schema, fields) = schema();
        Self::with_index(Index::create_in_ram(schema), fields)
    }

    fn with_index(index: Index, fields: Fields) -> anyhow::Result<SearchIndex> {
        index
            .tokenizers()
            .register("en_stem", analyzer(StemLanguage::English));
        index
            .tokenizers()
            .register("de_stem", analyzer(StemLanguage::German));
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        Ok(SearchIndex {
            index,
            reader,
            fields,
        })
    }

    pub fn writer(&self, memory_mb: usize) -> anyhow::Result<IndexWriter> {
        Ok(self.index.writer(memory_mb.max(16) * 1_000_000)?)
    }

    pub fn put(&self, writer: &IndexWriter, document: &Document) -> anyhow::Result<()> {
        let f = self.fields;
        writer.delete_term(Term::from_field_text(f.url, &document.url));
        let (title_field, body_field) = match document.language {
            Language::English => (f.title_en, f.body_en),
            Language::German => (f.title_de, f.body_de),
        };
        let mut stored = TantivyDocument::default();
        stored.add_text(f.url, &document.url);
        stored.add_text(f.host, &document.host);
        stored.add_text(f.title, &document.title);
        stored.add_text(f.excerpt, &document.excerpt);
        stored.add_text(title_field, &document.title);
        stored.add_text(body_field, &document.text);
        stored.add_f64(f.rank, f64::from(document.rank));
        writer.add_document(stored)?;
        Ok(())
    }

    pub fn apply(&self, writer: &IndexWriter, op: &IndexOp) -> anyhow::Result<()> {
        match op {
            IndexOp::Put(document) => self.put(writer, document),
            IndexOp::Delete(url) => {
                writer.delete_term(Term::from_field_text(self.fields.url, url));
                Ok(())
            }
            IndexOp::DeleteHost(host) => {
                writer.delete_term(Term::from_field_text(self.fields.host, host));
                Ok(())
            }
        }
    }

    pub fn commit(&self, writer: &mut IndexWriter) -> anyhow::Result<()> {
        writer.commit()?;
        self.reader.reload()?;
        Ok(())
    }

    pub fn documents(&self) -> u64 {
        self.reader.searcher().num_docs()
    }

    fn query(&self, text: &str, language: Option<Language>, conjunction: bool) -> Box<dyn Query> {
        let f = self.fields;
        let (titles, bodies): (Vec<Field>, Vec<Field>) = match language {
            Some(Language::English) => (vec![f.title_en], vec![f.body_en]),
            Some(Language::German) => (vec![f.title_de], vec![f.body_de]),
            None => (vec![f.title_en, f.title_de], vec![f.body_en, f.body_de]),
        };
        let mut parser = QueryParser::for_index(&self.index, [titles.clone(), bodies].concat());
        for title in titles {
            parser.set_field_boost(title, TITLE_BOOST);
        }
        if conjunction {
            parser.set_conjunction_by_default();
        }
        parser.parse_query_lenient(text).0
    }

    pub fn search(
        &self,
        text: &str,
        language: Option<Language>,
        page: usize,
    ) -> anyhow::Result<Vec<SearchResult>> {
        let page = page.max(1);
        if page > MAX_PAGE {
            return Ok(Vec::new());
        }
        Ok(self
            .top(text, language, page * PAGE_SIZE)?
            .into_iter()
            .skip((page - 1) * PAGE_SIZE)
            .collect())
    }

    pub fn top(
        &self,
        text: &str,
        language: Option<Language>,
        wanted: usize,
    ) -> anyhow::Result<Vec<SearchResult>> {
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let searcher = self.reader.searcher();
        let conjunction = self.query(text, language, true);
        let query = if searcher.search(&conjunction, &tantivy::collector::Count)? > 0 {
            conjunction
        } else {
            self.query(text, language, false)
        };
        let f = self.fields;
        let mut per_host: HashMap<String, usize> = HashMap::new();
        let mut results = Vec::new();
        let mut examined = 0;
        let mut limit = (wanted / PAGE_SIZE).max(1) * CANDIDATES_PER_PAGE;
        loop {
            let hits = searcher.search(&query, &self.ranked(limit))?;
            let exhausted = hits.len() < limit;
            for (score, address) in hits.into_iter().skip(examined) {
                examined += 1;
                let document: TantivyDocument = searcher.doc(address)?;
                let field = |field: Field| {
                    document
                        .get_first(field)
                        .and_then(|value| value.as_str())
                        .unwrap_or_default()
                        .to_string()
                };
                let seen = per_host.entry(field(f.host)).or_default();
                *seen += 1;
                if *seen <= PER_HOST {
                    results.push(SearchResult {
                        url: field(f.url),
                        title: field(f.title),
                        content: field(f.excerpt),
                        score,
                    });
                }
            }
            if results.len() >= wanted || exhausted || limit >= MAX_CANDIDATES {
                break;
            }
            limit = (limit * 4).min(MAX_CANDIDATES);
        }
        results.truncate(wanted);
        Ok(results)
    }

    fn ranked(
        &self,
        limit: usize,
    ) -> impl tantivy::collector::Collector<Fruit = Vec<(f32, DocAddress)>> {
        TopDocs::with_limit(limit).tweak_score(|segment: &tantivy::SegmentReader| {
            let rank = segment
                .fast_fields()
                .f64("rank")
                .expect("rank is a fast field")
                .first_or_default_col(0.0);
            move |doc: tantivy::DocId, score: tantivy::Score| {
                score * (1.0 + rank.get_val(doc) as f32)
            }
        })
    }
}

pub async fn run_indexer(
    index: std::sync::Arc<SearchIndex>,
    mut writer: IndexWriter,
    mut operations: mpsc::Receiver<IndexOp>,
    commit_every: Duration,
) -> anyhow::Result<()> {
    let mut ticker = tokio::time::interval(commit_every);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut dirty = false;
    loop {
        tokio::select! {
            received = operations.recv() => match received {
                Some(op) => {
                    index.apply(&writer, &op)?;
                    dirty = true;
                }
                None => break,
            },
            _ = ticker.tick() => if dirty {
                tokio::task::block_in_place(|| index.commit(&mut writer))?;
                dirty = false;
            },
        }
    }
    if dirty {
        tokio::task::block_in_place(|| index.commit(&mut writer))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(url: &str, title: &str, text: &str, language: Language, rank: f32) -> Document {
        Document {
            url: url.into(),
            host: url::Url::parse(url).unwrap().host_str().unwrap().into(),
            title: title.into(),
            excerpt: format!("excerpt of {title}"),
            text: text.into(),
            language,
            rank,
        }
    }

    fn index_with(documents: &[Document]) -> SearchIndex {
        let index = SearchIndex::in_memory().unwrap();
        let mut writer = index.writer(16).unwrap();
        for document in documents {
            index.put(&writer, document).unwrap();
        }
        index.commit(&mut writer).unwrap();
        index
    }

    fn urls(results: &[SearchResult]) -> Vec<&str> {
        results.iter().map(|r| r.url.as_str()).collect()
    }

    #[test]
    fn finds_english_and_german_stems() {
        let index = index_with(&[
            document(
                "https://a.org/run",
                "Running shoes",
                "We are running every day",
                Language::English,
                0.2,
            ),
            document(
                "https://b.de/haus",
                "Häuser in Zürich",
                "Die schönen Häuser der Stadt",
                Language::German,
                0.2,
            ),
        ]);
        assert_eq!(
            urls(&index.search("runs", None, 1).unwrap()),
            ["https://a.org/run"]
        );
        assert_eq!(
            urls(&index.search("Häuser", Some(Language::German), 1).unwrap()),
            ["https://b.de/haus"]
        );
        assert_eq!(
            urls(&index.search("zurich", None, 1).unwrap()),
            ["https://b.de/haus"]
        );
        assert!(
            index
                .search("Häuser", Some(Language::English), 1)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn stores_title_and_excerpt_but_not_body() {
        let index = index_with(&[document(
            "https://a.org/x",
            "Title",
            "secret body words",
            Language::English,
            0.1,
        )]);
        let result = &index.search("secret", None, 1).unwrap()[0];
        assert_eq!(result.title, "Title");
        assert_eq!(result.content, "excerpt of Title");
        let searcher = index.reader.searcher();
        let stored: TantivyDocument = searcher.doc(DocAddress::new(0, 0)).unwrap();
        assert!(stored.get_first(index.fields.body_en).is_none());
    }

    #[test]
    fn higher_rank_first_at_equal_text() {
        let index = index_with(&[
            document(
                "https://low.org/",
                "Alpine weather",
                "alpine weather report",
                Language::English,
                0.1,
            ),
            document(
                "https://high.org/",
                "Alpine weather",
                "alpine weather report",
                Language::English,
                0.9,
            ),
        ]);
        assert_eq!(
            urls(&index.search("alpine weather", None, 1).unwrap()),
            ["https://high.org/", "https://low.org/"]
        );
    }

    #[test]
    fn at_most_two_results_per_host() {
        let documents: Vec<Document> = (0..4)
            .map(|i| {
                document(
                    &format!("https://one.org/{i}"),
                    "Glacier",
                    "glacier",
                    Language::English,
                    0.5,
                )
            })
            .chain([document(
                "https://two.org/",
                "Glacier",
                "glacier",
                Language::English,
                0.1,
            )])
            .collect();
        let results = index_with(&documents).search("glacier", None, 1).unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(
            results
                .iter()
                .filter(|r| r.url.starts_with("https://one.org/"))
                .count(),
            2
        );
    }

    #[test]
    fn recrawl_replaces_document() {
        let index = SearchIndex::in_memory().unwrap();
        let mut writer = index.writer(16).unwrap();
        index
            .put(
                &writer,
                &document(
                    "https://a.org/p",
                    "Old",
                    "old words",
                    Language::English,
                    0.1,
                ),
            )
            .unwrap();
        index.commit(&mut writer).unwrap();
        index
            .put(
                &writer,
                &document(
                    "https://a.org/p",
                    "New",
                    "new words",
                    Language::English,
                    0.1,
                ),
            )
            .unwrap();
        index.commit(&mut writer).unwrap();
        assert_eq!(index.documents(), 1);
        assert!(index.search("old", None, 1).unwrap().is_empty());
        assert_eq!(index.search("new", None, 1).unwrap()[0].title, "New");
    }

    #[test]
    fn fills_pages_although_one_host_dominates() {
        let documents: Vec<Document> = (0..60)
            .map(|i| {
                document(
                    &format!("https://big.org/{i}"),
                    "Moraine",
                    "moraine",
                    Language::English,
                    0.9,
                )
            })
            .chain((0..10).map(|i| {
                document(
                    &format!("https://h{i}.org/"),
                    "Moraine",
                    "moraine",
                    Language::English,
                    0.1,
                )
            }))
            .collect();
        let index = index_with(&documents);
        let first = index.search("moraine", None, 1).unwrap();
        let second = index.search("moraine", None, 2).unwrap();
        assert_eq!(first.len(), PAGE_SIZE);
        assert_eq!(second.len(), 2);
    }

    #[test]
    fn delete_removes_a_page() {
        let index = SearchIndex::in_memory().unwrap();
        let mut writer = index.writer(16).unwrap();
        let page = document(
            "https://a.org/p",
            "Gone",
            "gone words",
            Language::English,
            0.1,
        );
        index.apply(&writer, &IndexOp::Put(page)).unwrap();
        index.commit(&mut writer).unwrap();
        index
            .apply(&writer, &IndexOp::Delete("https://a.org/p".into()))
            .unwrap();
        index.commit(&mut writer).unwrap();
        assert_eq!(index.documents(), 0);
        let pages = [
            document("https://a.org/1", "One", "one", Language::English, 0.1),
            document("https://a.org/2", "Two", "two", Language::English, 0.1),
            document("https://b.org/", "Three", "three", Language::English, 0.1),
        ];
        for page in pages {
            index.apply(&writer, &IndexOp::Put(page)).unwrap();
        }
        index
            .apply(&writer, &IndexOp::DeleteHost("a.org".into()))
            .unwrap();
        index.commit(&mut writer).unwrap();
        assert_eq!(index.documents(), 1);
    }

    #[test]
    fn clamps_the_page_number() {
        let index = index_with(&[document(
            "https://a.org/",
            "Lake",
            "lake",
            Language::English,
            0.1,
        )]);
        assert_eq!(index.search("lake", None, 0).unwrap().len(), 1);
        assert!(index.search("lake", None, usize::MAX).unwrap().is_empty());
        assert!(index.search("lake", None, MAX_PAGE + 1).unwrap().is_empty());
    }

    #[test]
    fn falls_back_to_any_term() {
        let index = index_with(&[document(
            "https://a.org/",
            "Lake",
            "lake shore",
            Language::English,
            0.1,
        )]);
        assert_eq!(
            urls(&index.search("lake volcano", None, 1).unwrap()),
            ["https://a.org/"]
        );
    }

    #[test]
    fn pages_through_results() {
        let documents: Vec<Document> = (0..30)
            .map(|i| {
                document(
                    &format!("https://h{i}.org/"),
                    "River",
                    "river",
                    Language::English,
                    0.1,
                )
            })
            .collect();
        let index = index_with(&documents);
        let first = index.search("river", None, 1).unwrap();
        let second = index.search("river", None, 2).unwrap();
        assert_eq!(first.len(), PAGE_SIZE);
        assert_eq!(second.len(), PAGE_SIZE);
        assert!(first.iter().all(|r| !second.contains(r)));
    }
}
