use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::Context;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{Connection, OptionalExtension, params};

pub const ADDED_RANK: f32 = 0.5;
pub const FAILURES_BEFORE_EXCLUSION: u32 = 3;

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
        let connection =
            Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.busy_timeout(std::time::Duration::from_secs(10))?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS hosts (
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
             );",
        )?;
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

    pub fn has_urls(&self, host: &str) -> anyhow::Result<bool> {
        self.with(|c| {
            c.query_row(
                "SELECT EXISTS (SELECT 1 FROM urls WHERE host = ?1)",
                params![host],
                |row| row.get(0),
            )
        })
    }

    pub fn due_urls(&self, host: &str, now: i64, limit: u32) -> anyhow::Result<Vec<DueUrl>> {
        self.with(|c| {
            let mut select = c.prepare_cached(
                "SELECT url, depth FROM urls
                 WHERE host = ?1 AND state IN ('queued', 'fetched', 'failed') AND next_fetch <= ?2
                 ORDER BY depth, url LIMIT ?3",
            )?;
            let rows = select.query_map(params![host, now, limit], |row| {
                Ok(DueUrl {
                    url: row.get(0)?,
                    depth: row.get(1)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn queue_urls(
        &self,
        host: &str,
        urls: &[String],
        depth: u32,
        pages_per_host: u32,
    ) -> anyhow::Result<usize> {
        self.with(|c| {
            let transaction = c.transaction()?;
            let known: u32 = transaction.query_row(
                "SELECT count(*) FROM urls WHERE host = ?1",
                params![host],
                |row| row.get(0),
            )?;
            let mut room = pages_per_host.saturating_sub(known);
            let mut queued = 0;
            {
                let mut insert = transaction.prepare_cached(
                    "INSERT OR IGNORE INTO urls (url, host, depth, state) VALUES (?1, ?2, ?3, 'queued')",
                )?;
                for url in urls {
                    if room == 0 {
                        break;
                    }
                    let inserted = insert.execute(params![url, host, depth])?;
                    room -= inserted as u32;
                    queued += inserted;
                }
            }
            transaction.commit()?;
            Ok(queued)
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
                 ON CONFLICT (url) DO UPDATE SET state = 'queued', next_fetch = ?4",
                params![url, host, depth, next_fetch],
            )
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

    pub fn schedule_host(&self, host: &str, earliest: i64, idle: i64) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET next_fetch = max(?2, coalesce(
                   (SELECT min(next_fetch) FROM urls
                    WHERE host = ?1 AND state IN ('queued', 'fetched', 'failed')),
                   ?3))
                 WHERE host = ?1",
                params![host, earliest, idle],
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
            .queue_urls("a.org", &["https://a.org/".into()], 0, 10)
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
        assert!(!store.has_urls("a.org").unwrap());
    }

    #[test]
    fn host_without_due_urls_waits_until_recrawl() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        store
            .queue_urls("a.org", &["https://a.org/".into()], 0, 10)
            .unwrap();
        store
            .set_url_state("https://a.org/", UrlState::Skipped, Some(200), 100)
            .unwrap();
        store.schedule_host("a.org", 10, 5000).unwrap();
        assert_eq!(store.host("a.org").unwrap().unwrap().next_fetch, 5000);
        store
            .queue_urls("a.org", &["https://a.org/b".into()], 1, 10)
            .unwrap();
        store.schedule_host("a.org", 10, 5000).unwrap();
        assert_eq!(store.host("a.org").unwrap().unwrap().next_fetch, 10);
    }

    #[test]
    fn page_budget_counts_every_url() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        store
            .queue_urls("a.org", &["https://a.org/".into()], 0, 3)
            .unwrap();
        store
            .set_url_state("https://a.org/", UrlState::Skipped, Some(200), 0)
            .unwrap();
        let urls: Vec<String> = (0..5).map(|i| format!("https://a.org/{i}")).collect();
        assert_eq!(store.queue_urls("a.org", &urls, 1, 3).unwrap(), 2);
    }

    #[test]
    fn requeue_revives_a_failed_url() {
        let (_dir, store) = store();
        store
            .insert_hosts(&[("a.org".into(), 0.3)], Source::Seed)
            .unwrap();
        store
            .queue_urls("a.org", &["http://a.org/".into()], 0, 3)
            .unwrap();
        store
            .set_url_state("http://a.org/", UrlState::Failed, None, 1_000)
            .unwrap();
        store.requeue_url("http://a.org/", "a.org", 0, 7).unwrap();
        assert_eq!(
            store.due_urls("a.org", 7, 10).unwrap(),
            [DueUrl {
                url: "http://a.org/".into(),
                depth: 0
            }]
        );
    }
}
