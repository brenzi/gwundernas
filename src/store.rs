use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::Context;
use rusqlite::{Connection, OptionalExtension, params};

use crate::page::Language;

pub const ADDED_RANK: f32 = 0.5;
const ROOT_FAILURES_BEFORE_EXCLUSION: u32 = 3;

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

#[derive(Debug, Clone)]
pub struct HostRow {
    pub state: HostState,
    pub rank: f32,
    pub robots: Option<String>,
    pub robots_fetched: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueUrl {
    pub url: String,
    pub depth: u32,
}

#[derive(Debug, Default, serde::Serialize)]
pub struct Counts {
    pub hosts: HashMap<String, i64>,
    pub urls: HashMap<String, i64>,
}

pub struct Store {
    connection: Mutex<Connection>,
}

impl HostState {
    fn as_str(self) -> &'static str {
        match self {
            HostState::Pending => "pending",
            HostState::Active => "active",
            HostState::Excluded => "excluded",
        }
    }

    fn parse(text: &str) -> rusqlite::Result<HostState> {
        match text {
            "pending" => Ok(HostState::Pending),
            "active" => Ok(HostState::Active),
            "excluded" => Ok(HostState::Excluded),
            other => Err(rusqlite::Error::InvalidColumnType(
                0,
                format!("host state {other}"),
                rusqlite::types::Type::Text,
            )),
        }
    }
}

impl UrlState {
    fn as_str(self) -> &'static str {
        match self {
            UrlState::Queued => "queued",
            UrlState::Fetched => "fetched",
            UrlState::Failed => "failed",
            UrlState::Skipped => "skipped",
        }
    }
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
               language TEXT,
               pages INTEGER NOT NULL DEFAULT 0,
               failures INTEGER NOT NULL DEFAULT 0,
               robots TEXT,
               robots_fetched INTEGER,
               next_fetch INTEGER NOT NULL DEFAULT 0
             );
             CREATE INDEX IF NOT EXISTS hosts_rank ON hosts (rank DESC);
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
        })
    }

    fn with<T>(&self, f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>) -> anyhow::Result<T> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("state database lock poisoned"))?;
        Ok(f(&mut connection)?)
    }

    pub fn seed_hosts(&self, hosts: &[(String, f32)]) -> anyhow::Result<usize> {
        self.with(|c| {
            let transaction = c.transaction()?;
            let mut inserted = 0;
            {
                let mut insert = transaction.prepare(
                    "INSERT OR IGNORE INTO hosts (host, rank, source, state) VALUES (?1, ?2, 'seed', 'pending')",
                )?;
                for (host, rank) in hosts {
                    inserted += insert.execute(params![host, rank])?;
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
                let mut upsert = transaction.prepare(
                    "INSERT INTO hosts (host, rank, source, state) VALUES (?1, ?2, 'added', 'pending')
                     ON CONFLICT (host) DO UPDATE SET
                       source = 'added',
                       rank = max(rank, ?2),
                       state = CASE WHEN state = 'excluded' THEN 'pending' ELSE state END,
                       failures = 0,
                       next_fetch = 0",
                )?;
                for host in hosts {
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

    pub fn host(&self, host: &str) -> anyhow::Result<Option<HostRow>> {
        self.with(|c| {
            c.query_row(
                "SELECT state, rank, robots, robots_fetched FROM hosts WHERE host = ?1",
                params![host],
                |row| {
                    Ok(HostRow {
                        state: HostState::parse(&row.get::<_, String>(0)?)?,
                        rank: row.get(1)?,
                        robots: row.get(2)?,
                        robots_fetched: row.get(3)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn set_robots(&self, host: &str, robots: &str, now: i64) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET robots = ?2, robots_fetched = ?3 WHERE host = ?1",
                params![host, robots, now],
            )
            .map(drop)
        })
    }

    pub fn set_host_state(
        &self,
        host: &str,
        state: HostState,
        language: Option<Language>,
    ) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET state = ?2, language = coalesce(?3, language) WHERE host = ?1",
                params![host, state.as_str(), language.map(Language::code)],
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
                params![host, ROOT_FAILURES_BEFORE_EXCLUSION],
                |row| HostState::parse(&row.get::<_, String>(0)?),
            )
        })
    }

    pub fn count_indexed_page(&self, host: &str) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET pages = pages + 1 WHERE host = ?1",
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
                 WHERE host = ?1 AND state IN ('queued', 'fetched') AND next_fetch <= ?2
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
                "SELECT count(*) FROM urls WHERE host = ?1 AND state IN ('queued', 'fetched')",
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
                params![url, state.as_str(), status, next_fetch],
            )
            .map(drop)
        })
    }

    pub fn finish_session(&self, host: &str, earliest: i64) -> anyhow::Result<()> {
        self.with(|c| {
            c.execute(
                "UPDATE hosts SET next_fetch = max(?2, coalesce(
                   (SELECT min(next_fetch) FROM urls WHERE host = ?1 AND state IN ('queued', 'fetched')),
                   ?2))
                 WHERE host = ?1",
                params![host, earliest],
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
        self.with(|c| {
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
