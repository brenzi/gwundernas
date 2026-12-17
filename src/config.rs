use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub data_dir: PathBuf,
    pub listen: String,
    pub metrics_listen: Option<String>,
    pub contact_url: String,
    pub api_token_file: Option<PathBuf>,
    pub crawl: CrawlConfig,
    pub index: IndexConfig,
    pub rerank: RerankConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RerankConfig {
    pub url: Option<url::Url>,
    pub model: String,
    pub api_key_file: Option<PathBuf>,
    pub candidates: usize,
    pub passage_chars: usize,
    pub fetch_timeout_ms: u64,
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CrawlConfig {
    pub workers: usize,
    pub host_delay_secs: f32,
    pub session_pages: u32,
    pub page_budget: u64,
    pub max_depth: u32,
    pub max_page_bytes: usize,
    pub timeout_secs: u64,
    pub recrawl_days: u32,
    pub schemes: Vec<Scheme>,
    pub allow_private_addresses: bool,
    pub address_family: AddressFamily,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AddressFamily {
    Any,
    Ipv4,
    Ipv6,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scheme {
    Https,
    Http,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexConfig {
    pub writer_memory_mb: usize,
    pub commit_secs: u64,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            data_dir: PathBuf::from("data"),
            listen: "127.0.0.1:8090".into(),
            metrics_listen: None,
            contact_url: "https://github.com/brenzi/gwundernas".into(),
            api_token_file: None,
            crawl: CrawlConfig::default(),
            index: IndexConfig::default(),
            rerank: RerankConfig::default(),
        }
    }
}

impl Default for RerankConfig {
    fn default() -> Self {
        RerankConfig {
            url: None,
            model: "rerank".into(),
            api_key_file: None,
            candidates: 20,
            passage_chars: 1200,
            fetch_timeout_ms: 2500,
            deadline_ms: 4500,
        }
    }
}

impl Default for CrawlConfig {
    fn default() -> Self {
        CrawlConfig {
            workers: 256,
            host_delay_secs: 5.0,
            session_pages: 10,
            page_budget: 100_000_000,
            max_depth: 5,
            max_page_bytes: 2_000_000,
            timeout_secs: 20,
            recrawl_days: 30,
            schemes: vec![Scheme::Https, Scheme::Http],
            allow_private_addresses: false,
            address_family: AddressFamily::Any,
        }
    }
}

impl Default for IndexConfig {
    fn default() -> Self {
        IndexConfig {
            writer_memory_mb: 512,
            commit_secs: 60,
        }
    }
}

impl Config {
    pub fn load(path: Option<&Path>) -> anyhow::Result<Config> {
        let Some(path) = path else {
            return Ok(Config::default());
        };
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
    }

    pub fn api_token(&self) -> anyhow::Result<Option<String>> {
        read_secret(self.api_token_file.as_deref())
    }

    pub fn rerank_key(&self) -> anyhow::Result<Option<String>> {
        read_secret(self.rerank.api_key_file.as_deref())
    }

    pub fn user_agent(&self) -> String {
        format!(
            "gwundernas/{} (+{})",
            env!("CARGO_PKG_VERSION"),
            self.contact_url
        )
    }

    pub fn state_path(&self) -> PathBuf {
        self.data_dir.join("state.sqlite")
    }

    pub fn index_path(&self) -> PathBuf {
        self.data_dir.join("index")
    }
}

impl Scheme {
    pub fn as_str(self) -> &'static str {
        match self {
            Scheme::Https => "https",
            Scheme::Http => "http",
        }
    }
}

fn read_secret(path: Option<&Path>) -> anyhow::Result<Option<String>> {
    path.map(|path| {
        let secret =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let secret = secret.trim();
        anyhow::ensure!(!secret.is_empty(), "{} is empty", path.display());
        Ok(secret.to_string())
    })
    .transpose()
}

impl CrawlConfig {
    pub fn host_delay(&self) -> Duration {
        Duration::from_secs_f32(self.host_delay_secs)
    }

    pub fn recrawl_secs(&self) -> i64 {
        i64::from(self.recrawl_days) * 86_400
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_configuration_parses() {
        let config: Config = toml::from_str(include_str!("../gwundernas.example.toml")).unwrap();
        assert_eq!(config.listen, "0.0.0.0:8090");
        assert_eq!(config.crawl.page_budget, 100_000_000);
        assert_eq!(config.crawl.address_family, AddressFamily::Ipv4);
    }

    #[test]
    fn empty_configuration_uses_defaults() {
        let config: Config = toml::from_str("").unwrap();
        assert_eq!(config.crawl.workers, 256);
        assert_eq!(config.crawl.schemes, [Scheme::Https, Scheme::Http]);
        assert!(config.user_agent().starts_with("gwundernas/"));
    }
}
