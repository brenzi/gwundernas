use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::Context;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{Connection, OptionalExtension, params};

pub const ADDED_RANK: f32 = 0.5;
pub const FAILURES_BEFORE_EXCLUSION: u32 = 3;

const FIRST_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS hosts (
       host TEXT PRIMARY KEY,
       rank REAL NOT NULL,
       source TEXT NOT NULL,
       state TEXT NOT NULL,
       failures INTEGER NOT NULL DEFAULT 0,
       next_fetch INTEGER NOT NULL DEFAULT 0
     );
     CREATE INDEX IF NOT EXISTS hosts_rank ON hosts (rank DESC);
     CREATE TABLE IF NOT EXISTS robots (
       host TEXT PRIMARY KEY,
       text TEXT NOT NULL,
       fetched INTEGER NOT NULL
     );
     CREATE TABLE IF NOT EXISTS urls (
       url TEXT PRIMARY KEY,
       host TEXT NOT NULL,
       depth INTEGER NOT NULL,
       state TEXT NOT NULL,
       status INTEGER,
       next_fetch INTEGER NOT NULL DEFAULT 0
     );
     CREATE INDEX IF NOT EXISTS urls_due ON urls (host, state, depth);
     CREATE TABLE IF NOT EXISTS host_links (
       source TEXT NOT NULL,
       target TEXT NOT NULL,
       count INTEGER NOT NULL,
       PRIMARY KEY (source, target)
     );";

const SECOND_SCHEMA: &str = "ALTER TABLE urls ADD COLUMN referrers INTEGER NOT NULL DEFAULT 0;
     CREATE TABLE url_referrers (
       url TEXT NOT NULL,
       source TEXT NOT NULL,
       PRIMARY KEY (url, source)
     ) WITHOUT ROWID;
     DROP INDEX urls_due;
     CREATE INDEX urls_order ON urls (host, depth > 0, referrers DESC, depth, state = 'queued', url);
     DELETE FROM urls WHERE depth = 0 AND state = 'failed' AND next_fetch = 9223372036854775807;
     PRAGMA user_version = 1;";

const QUEUE: &str = "INSERT INTO urls (url, host, depth, state, referrers)
     VALUES (?1, ?2, ?3, 'queued', (SELECT count(*) FROM url_referrers WHERE url = ?1))
     ON CONFLICT (url) DO UPDATE SET
       depth = min(depth, excluded.depth),
       referrers = excluded.referrers
     WHERE excluded.depth < depth OR excluded.referrers != referrers";

macro_rules! url_order {
    () => {
        "depth > 0, referrers DESC, depth, state = 'queued', url"
    };
}

macro_rules! urls_in_order {
    () => {
        concat!(
            "SELECT url, depth, state, next_fetch, referrers FROM urls
             WHERE host = ?1 AND state != 'skipped'
             ORDER BY ",
            url_order!()
        )
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostState {
    Pending,
    Active,
    Excluded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlState {
    Queued,
    Fetched,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Seed,
    Added,
    Discovered,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HostRow {
    pub state: HostState,
    pub rank: f32,
    pub next_fetch: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CachedRobots {
    pub text: String,
    pub fetched: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueUrl {
    pub url: String,
    pub depth: u32,
}

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct Counts {
    pub hosts: HashMap<String, i64>,
    pub urls: HashMap<String, i64>,
}

pub struct Store {
    connection: Mutex<Connection>,
    reader: Mutex<Connection>,
    counter: Mutex<Connection>,
}

macro_rules! sql_text_enum {
    ($type:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        impl $type {
            pub fn as_str(self) -> &'static str {
                match self {
                    $($type::$variant => $text),+
                }
            }
        }

        impl ToSql for $type {
            fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
                Ok(ToSqlOutput::from(self.as_str()))
            }
        }

        impl FromSql for $type {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                match value.as_str()? {
                    $($text => Ok($type::$variant),)+
                    other => Err(FromSqlError::Other(format!("unknown {} {other}", stringify!($type)).into())),
                }
            }
        }
    };
}

sql_text_enum!(HostState { Pending => "pending", Active => "active", Excluded => "excluded" });
sql_text_enum!(UrlState { Queued => "queued", Fetched => "fetched", Failed => "failed", Skipped => "skipped" });
sql_text_enum!(Source { Seed => "seed", Added => "added", Discovered => "discovered" });

fn read_only(path: &Path) -> anyhow::Result<Connection> {
    let connection = Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(std::time::Duration::from_secs(10))?;
    Ok(connection)
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Store> {
        let mut connection =
            Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.busy_timeout(std::time::Duration::from_secs(10))?;
        let transaction =
            connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let version: i64 =
            transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == 0 {
            transaction.execute_batch(FIRST_SCHEMA)?;
            transaction.execute_batch(SECOND_SCHEMA)?;
        }
        transaction.commit()?;
        Ok(Store {
            connection: Mutex::new(connection),
            reader: Mutex::new(read_only(path)?),
            counter: Mutex::new(read_only(path)?),
        })
    }

    fn with<T>(&self, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>) -> anyhow::Result<T> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("state database lock poisoned"))?;
        Ok(f(&mut connection)?)
    }

    fn read<T>(
        connection: &Mutex<Connection>,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> anyhow::Result<T> {
        let connection = connection
            .lock()
            .map_err(|_| anyhow::anyhow!("state database reader lock poisoned"))?;
        Ok(f(&connection)?)
    }

    pub fn insert_hosts(&self, hosts: &[(String, f32)], source: Source) -> anyhow::Result<usize> {
        self.with(|c| {
            let transaction = c.transaction()?;
            let mut inserted = 0;
            {
                let mut insert = transaction.prepare_cached(
                    "INSERT OR IGNORE INTO hosts (host, rank, source, state) VALUES (?1, ?2, ?3, 'pending')",
                )?;
                for (host, rank) in hosts {
                    inserted += insert.execute(params![host, rank, source])?;
                }
            }
            transaction.commit()?;
            Ok(inserted)
        })
    }

    pub fn add_hosts(&self, hosts: &[String]) -> anyhow::Result<()> {
        self.with(|c| {
            let transaction = c.transaction()?;
            {
                let mut forget_excluded = transaction.prepare_cached(
                    "DELETE FROM urls WHERE host = ?1
                     AND EXISTS (SELECT 1 FROM hosts WHERE host = ?1 AND state = 'excluded')",
                )?;
                let mut upsert = transaction.prepare_cached(
                    "INSERT INTO hosts (host, rank, source, state) VALUES (?1, ?2, 'added', 'pending')
                     ON CONFLICT (host) DO UPDATE SET
                       source = 'added',
                       rank = max(rank, ?2),
                       state = CASE WHEN state = 'excluded' THEN 'pending' ELSE state END,
                       failures = 0,
                       next_fetch = 0",
                )?;
                for host in hosts {
                    forget_excluded.execute(params![host])?;
                    upsert.execute(params![host, ADDED_RANK])?;
                }
            }
            transaction.commit()
        })
    }

    pub fn due_hosts(&self, now: i64, limit: usize) -> anyhow::Result<Vec<String>> {
        self.with(|c| {
            let mut select = c.prepare_cached(
                "SELECT host FROM hosts
                 WHERE state IN ('pending', 'active') AND next_fetch <= ?1
                 ORDER BY rank DESC LIMIT ?2",
            )?;
            let rows = select.query_map(params![now, limit as i64], |row| row.get(0))?;
            rows.collect()
        })
    }

    pub fn earliest_due(&self) -> anyhow::Result<Option<i64>> {
        self.with(|c| {
            c.query_row(
                "SELECT min(next_fetch) FROM hosts WHERE state IN ('pending', 'active')",
                [],
                |row| row.get(0),
            )
        })
    }

    pub fn host(&self, host: &str) -> anyhow::Result<Option<HostRow>> {
        self.with(|c| {
            c.query_row(
                "SELECT state, rank, next_fetch FROM hosts WHERE host = ?1",
                params![host],
                |row| {
                    Ok(HostRow {
                        state: row.get(0)?,
                        rank: row.get(1)?,
                        next_fetch: row.get(2)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn robots(&self, host: &str) -> anyhow::Result<Option<CachedRobots>> {
        Store::read(&self.reader, |c| {
            c.query_row(
                "SELECT text, fetched FROM robots WHERE host = ?1",
                params![host],
                |row| {
                    Ok(CachedRobots {
                        text: row.get(0)?,
                        fetched: row.get(1)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn set_robots(&self, host: &str, text: &str, now: i64) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "INSERT INTO robots (host, text, fetched) VALUES (?1, ?2, ?3)
                 ON CONFLICT (host) DO UPDATE SET text = ?2, fetched = ?3",
                params![host, text, now],
            )
            .map(drop)
        })
    }

    pub fn set_host_state(&self, host: &str, state: HostState) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET state = ?2 WHERE host = ?1",
                params![host, state],
            )
            .map(drop)
        })
    }

    pub fn record_host_failure(&self, host: &str) -> anyhow::Result<HostState> {
        self.with(|c| {
            c.query_row(
                "UPDATE hosts SET
                   failures = failures + 1,
                   state = CASE WHEN failures + 1 >= ?2 THEN 'excluded' ELSE state END
                 WHERE host = ?1
                 RETURNING state",
                params![host, FAILURES_BEFORE_EXCLUSION],
                |row| row.get(0),
            )
        })
    }

    pub fn clear_host_failures(&self, host: &str) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET failures = 0 WHERE host = ?1 AND failures > 0",
                params![host],
            )
            .map(drop)
        })
    }

    pub fn ranks(&self) -> anyhow::Result<Vec<f32>> {
        Store::read(&self.reader, |c| {
            let mut select = c.prepare("SELECT rank FROM hosts WHERE state != 'excluded'")?;
            let rows = select.query_map([], |row| row.get(0))?;
            rows.collect()
        })
    }

    pub fn has_root(&self, host: &str) -> anyhow::Result<bool> {
        self.with(|c| {
            c.query_row(
                "SELECT EXISTS (SELECT 1 FROM urls WHERE host = ?1 AND depth = 0)",
                params![host],
                |row| row.get(0),
            )
        })
    }

    pub fn evict(&self, host: &str, share: u32) -> anyhow::Result<Vec<String>> {
        self.with(|c| {
            let mut update = c.prepare_cached(concat!(
                "UPDATE urls SET state = 'queued', status = NULL, next_fetch = 0
                 WHERE url IN (SELECT url FROM (",
                urls_in_order!(),
                " LIMIT -1 OFFSET ?2))
                 AND state IN ('fetched', 'failed')
                 RETURNING url"
            ))?;
            let rows = update.query_map(params![host, share], |row| row.get(0))?;
            rows.collect()
        })
    }

    pub fn due_urls(
        &self,
        host: &str,
        now: i64,
        share: u32,
        limit: u32,
    ) -> anyhow::Result<Vec<DueUrl>> {
        self.with(|c| {
            let mut select = c.prepare_cached(concat!(
                "SELECT url, depth FROM (",
                urls_in_order!(),
                " LIMIT ?3)
                 WHERE next_fetch <= ?2
                 ORDER BY ",
                url_order!(),
                " LIMIT ?4"
            ))?;
            let rows = select.query_map(params![host, now, share, limit], |row| {
                Ok(DueUrl {
                    url: row.get(0)?,
                    depth: row.get(1)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn prune(&self, host: &str, kept: u32) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                concat!(
                    "DELETE FROM urls
                     WHERE url IN (SELECT url FROM (",
                    urls_in_order!(),
                    " LIMIT -1 OFFSET ?2))
                     AND state = 'queued'"
                ),
                params![host, kept],
            )
            .map(drop)
        })
    }

    pub fn queue_urls(&self, host: &str, urls: &[String], depth: u32) -> anyhow::Result<()> {
        self.with(|c| {
            let transaction = c.transaction()?;
            {
                let mut queue = transaction.prepare_cached(QUEUE)?;
                for url in urls {
                    queue.execute(params![url, host, depth])?;
                }
            }
            transaction.commit()
        })
    }

    pub fn move_url(&self, host: &str, from: &str, to: &str, depth: u32) -> anyhow::Result<()> {
        self.with(|c| {
            let transaction = c.transaction()?;
            transaction.execute(
                "INSERT OR IGNORE INTO url_referrers (url, source)
                 SELECT ?2, source FROM url_referrers WHERE url = ?1",
                params![from, to],
            )?;
            transaction.execute(QUEUE, params![to, host, depth])?;
            transaction.commit()
        })
    }

    pub fn add_referrers(
        &self,
        source: &str,
        hosts_by_url: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        if hosts_by_url.is_empty() {
            return Ok(());
        }
        self.with(|c| {
            let transaction = c.transaction()?;
            {
                let mut refer = transaction.prepare_cached(
                    "INSERT OR IGNORE INTO url_referrers (url, source)
                     SELECT ?1, ?2 WHERE EXISTS
                       (SELECT 1 FROM hosts WHERE host = ?3 AND state = 'active')",
                )?;
                let mut queue = transaction.prepare_cached(QUEUE)?;
                for (url, host) in hosts_by_url {
                    if refer.execute(params![url, source, host])? > 0 {
                        queue.execute(params![url, host, 1])?;
                    }
                }
            }
            transaction.commit()
        })
    }

    pub fn requeue_url(
        &self,
        url: &str,
        host: &str,
        depth: u32,
        next_fetch: i64,
    ) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "INSERT INTO urls (url, host, depth, state, next_fetch) VALUES (?1, ?2, ?3, 'queued', ?4)
                 ON CONFLICT (url) DO UPDATE SET
                   state = CASE WHEN state IN ('fetched', 'failed') THEN state ELSE 'queued' END,
                   next_fetch = ?4",
                params![url, host, depth, next_fetch],
            )
            .map(drop)
        })
    }

    pub fn forget_url(&self, url: &str) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute("DELETE FROM urls WHERE url = ?1", params![url])
                .map(drop)
        })
    }

    pub fn set_url_state(
        &self,
        url: &str,
        state: UrlState,
        status: Option<u16>,
        next_fetch: i64,
    ) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE urls SET state = ?2, status = ?3, next_fetch = ?4 WHERE url = ?1",
                params![url, state, status, next_fetch],
            )
            .map(drop)
        })
    }

    pub fn schedule_host(
        &self,
        host: &str,
        earliest: i64,
        idle: i64,
        share: u32,
    ) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                concat!(
                    "UPDATE hosts SET next_fetch = max(?2, coalesce(
                       (SELECT min(next_fetch) FROM (",
                    urls_in_order!(),
                    " LIMIT ?4)),
                       ?3))
                     WHERE host = ?1"
                ),
                params![host, earliest, idle, share],
            )
            .map(drop)
        })
    }

    pub fn postpone_host(&self, host: &str, next_fetch: i64) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET next_fetch = ?2 WHERE host = ?1",
                params![host, next_fetch],
            )
            .map(drop)
        })
    }

    pub fn add_host_links(
        &self,
        source: &str,
        targets: &HashMap<String, u32>,
    ) -> anyhow::Result<()> {
        if targets.is_empty() {
            return Ok(());
        }
        self.with(|c| {
            let transaction = c.transaction()?;
            {
                let mut upsert = transaction.prepare_cached(
                    "INSERT INTO host_links (source, target, count) VALUES (?1, ?2, ?3)
                     ON CONFLICT (source, target) DO UPDATE SET count = count + ?3",
                )?;
                for (target, count) in targets {
                    upsert.execute(params![source, target, count])?;
                }
            }
            transaction.commit()
        })
    }

    pub fn counts(&self) -> anyhow::Result<Counts> {
        Store::read(&self.counter, |c| {
            let group = |sql: &str| -> rusqlite::Result<HashMap<String, i64>> {
                let mut select = c.prepare(sql)?;
                let rows = select.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
                rows.collect()
            };
            Ok(Counts {
                hosts: group("SELECT state, count(*) FROM hosts GROUP BY state")?,
                urls: group("SELECT state, count(*) FROM urls GROUP BY state")?,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("state.sqlite")).unwrap();
        (dir, store)
    }

    #[test]
    fn excluded_after_consecutive_failures_only() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        assert_eq!(
            store.record_host_failure("a.org").unwrap(),
            HostState::Pending
        );
        assert_eq!(
            store.record_host_failure("a.org").unwrap(),
            HostState::Pending
        );
        store.clear_host_failures("a.org").unwrap();
        assert_eq!(
            store.record_host_failure("a.org").unwrap(),
            HostState::Pending
        );
        assert_eq!(
            store.record_host_failure("a.org").unwrap(),
            HostState::Pending
        );
        assert_eq!(
            store.record_host_failure("a.org").unwrap(),
            HostState::Excluded
        );
    }

    #[test]
    fn adding_an_excluded_host_starts_it_over() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        store
            .queue_urls("a.org", &["https://a.org/".into()], 0)
            .unwrap();
        store
            .set_url_state("https://a.org/", UrlState::Skipped, Some(503), 99)
            .unwrap();
        store.set_host_state("a.org", HostState::Excluded).unwrap();
        store.add_hosts(&["a.org".into()]).unwrap();
        let row = store.host("a.org").unwrap().unwrap();
        assert_eq!(
            (row.state, row.rank, row.next_fetch),
            (HostState::Pending, ADDED_RANK, 0)
        );
        assert!(store.counts().unwrap().urls.is_empty());
    }

    #[test]
    fn host_without_due_urls_waits_until_recrawl() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        store
            .queue_urls("a.org", &["https://a.org/".into()], 0)
            .unwrap();
        store
            .set_url_state("https://a.org/", UrlState::Skipped, Some(200), 100)
            .unwrap();
        store.schedule_host("a.org", 10, 5000, 10).unwrap();
        assert_eq!(store.host("a.org").unwrap().unwrap().next_fetch, 5000);
        store
            .queue_urls("a.org", &["https://a.org/b".into()], 1)
            .unwrap();
        store.schedule_host("a.org", 10, 5000, 10).unwrap();
        assert_eq!(store.host("a.org").unwrap().unwrap().next_fetch, 10);
    }

    fn site(store: &Store, paths: &[(&str, u32)]) {
        store
            .insert_hosts(
                &[
                    ("a.org".into(), 0.3),
                    ("b.org".into(), 0.3),
                    ("c.org".into(), 0.3),
                ],
                Source::Seed,
            )
            .unwrap();
        store.set_host_state("a.org", HostState::Active).unwrap();
        for (path, depth) in paths {
            store
                .queue_urls("a.org", &[format!("https://a.org/{path}")], *depth)
                .unwrap();
        }
    }

    fn refer(store: &Store, source: &str, path: &str) {
        let url = format!("https://a.org/{path}");
        store
            .add_referrers(source, &HashMap::from([(url, "a.org".to_string())]))
            .unwrap();
    }

    fn due(store: &Store, pages: u32) -> Vec<String> {
        store
            .due_urls("a.org", 0, pages, 10)
            .unwrap()
            .into_iter()
            .map(|due| due.url.trim_start_matches("https://a.org/").to_string())
            .collect()
    }

    #[test]
    fn orders_root_then_referrers_then_depth() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("z", 1), ("deep", 3), ("b", 1)]);
        refer(&store, "b.org", "deep");
        assert_eq!(due(&store, 10), ["", "deep", "b", "z"]);
        assert_eq!(due(&store, 2), ["", "deep"]);
    }

    #[test]
    fn skipped_urls_take_no_place() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1), ("b", 1), ("c", 1)]);
        store
            .set_url_state("https://a.org/a", UrlState::Skipped, Some(200), 0)
            .unwrap();
        assert_eq!(due(&store, 3), ["", "b", "c"]);
    }

    #[test]
    fn counts_each_linking_host_once() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1), ("b", 1)]);
        refer(&store, "b.org", "b");
        refer(&store, "b.org", "b");
        assert_eq!(due(&store, 2), ["", "b"]);
        refer(&store, "b.org", "a");
        refer(&store, "c.org", "a");
        assert_eq!(due(&store, 2), ["", "a"]);
        store
            .add_referrers(
                "b.org",
                &HashMap::from([("https://d.org/".to_string(), "d.org".to_string())]),
            )
            .unwrap();
        assert_eq!(store.counts().unwrap().urls.get("queued"), Some(&3));
    }

    #[test]
    fn records_referrers_of_active_hosts_only() {
        let (_dir, store) = store();
        site(&store, &[("", 0)]);
        store.set_host_state("a.org", HostState::Pending).unwrap();
        refer(&store, "b.org", "a");
        assert_eq!(due(&store, 10), [""]);
        store.set_host_state("a.org", HostState::Active).unwrap();
        refer(&store, "b.org", "a");
        assert_eq!(due(&store, 10), ["", "a"]);
    }

    #[test]
    fn queueing_a_url_again_lowers_its_depth() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("b", 2), ("deep", 3)]);
        store
            .queue_urls("a.org", &["https://a.org/deep".into()], 1)
            .unwrap();
        assert_eq!(due(&store, 10), ["", "deep", "b"]);
    }

    #[test]
    fn a_requeued_page_keeps_its_place() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1), ("b", 1)]);
        store
            .set_url_state("https://a.org/b", UrlState::Fetched, Some(200), 99)
            .unwrap();
        store
            .requeue_url("https://a.org/b", "a.org", 1, 50)
            .unwrap();
        assert!(store.evict("a.org", 2).unwrap().is_empty());
        assert_eq!(due(&store, 2), [""]);
    }

    #[test]
    fn a_moved_url_keeps_its_referrers() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1), ("old", 2)]);
        refer(&store, "b.org", "old");
        store
            .move_url("a.org", "https://a.org/old", "https://a.org/new", 2)
            .unwrap();
        store
            .set_url_state("https://a.org/old", UrlState::Skipped, Some(301), 0)
            .unwrap();
        assert_eq!(due(&store, 2), ["", "new"]);
    }

    #[test]
    fn evicts_fetched_urls_behind_the_share() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1), ("b", 1), ("c", 1)]);
        for path in ["", "a", "b"] {
            store
                .set_url_state(
                    &format!("https://a.org/{path}"),
                    UrlState::Fetched,
                    Some(200),
                    99,
                )
                .unwrap();
        }
        assert!(store.evict("a.org", 3).unwrap().is_empty());
        refer(&store, "b.org", "c");
        assert_eq!(store.evict("a.org", 3).unwrap(), ["https://a.org/b"]);
        assert_eq!(due(&store, 3), ["c"]);
        assert_eq!(due(&store, 4), ["c", "b"]);
    }

    #[test]
    fn keeps_candidates_up_to_four_shares() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1), ("b", 1), ("c", 1), ("d", 1)]);
        store
            .set_url_state("https://a.org/d", UrlState::Fetched, Some(200), 99)
            .unwrap();
        store.prune("a.org", 2).unwrap();
        let urls = store.counts().unwrap().urls;
        assert_eq!(
            (urls.get("queued"), urls.get("fetched")),
            (Some(&1), Some(&1))
        );
        assert_eq!(due(&store, 10), [""]);
    }

    #[test]
    fn schedules_by_admitted_urls_only() {
        let (_dir, store) = store();
        site(&store, &[("", 0), ("a", 1)]);
        store
            .set_url_state("https://a.org/", UrlState::Fetched, Some(200), 1_000)
            .unwrap();
        store.schedule_host("a.org", 10, 5_000, 1).unwrap();
        assert_eq!(store.host("a.org").unwrap().unwrap().next_fetch, 1_000);
        store.schedule_host("a.org", 10, 5_000, 2).unwrap();
        assert_eq!(store.host("a.org").unwrap().unwrap().next_fetch, 10);
    }

    #[test]
    fn migrates_the_first_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite");
        let first = Connection::open(&path).unwrap();
        first.execute_batch(FIRST_SCHEMA).unwrap();
        first
            .execute_batch(
                "INSERT INTO urls (url, host, depth, state) VALUES ('https://a.org/', 'a.org', 0, 'fetched');
                 INSERT INTO urls (url, host, depth, state, next_fetch)
                   VALUES ('https://b.org/', 'b.org', 0, 'failed', 9223372036854775807);",
            )
            .unwrap();
        drop(first);
        let store = Store::open(&path).unwrap();
        assert!(!store.has_root("b.org").unwrap());
        assert!(store.has_root("a.org").unwrap());
        let (version, referrers, indexes): (i64, i64, String) = store
            .with(|c| {
                c.query_row(
                    "SELECT (SELECT user_version FROM pragma_user_version),
                            (SELECT referrers FROM urls),
                            (SELECT group_concat(name) FROM sqlite_master WHERE type = 'index' AND tbl_name = 'urls')",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
            })
            .unwrap();
        assert_eq!((version, referrers), (1, 0));
        assert!(indexes.contains("urls_order") && !indexes.contains("urls_due"));
        drop(store);
        Store::open(&path).unwrap();
    }

    #[test]
    fn requeue_makes_a_failed_url_due() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        store
            .queue_urls("a.org", &["http://a.org/".into()], 0)
            .unwrap();
        store
            .set_url_state("http://a.org/", UrlState::Failed, None, 1_000)
            .unwrap();
        store.requeue_url("http://a.org/", "a.org", 0, 7).unwrap();
        assert_eq!(
            store.due_urls("a.org", 7, 10, 10).unwrap(),
            [DueUrl {
                url: "http://a.org/".into(),
                depth: 0
            }]
        );
    }
}
