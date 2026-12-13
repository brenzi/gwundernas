pub mod api;
pub mod config;
pub mod crawl;
pub mod deep;
pub mod index;
pub mod metrics;
pub mod page;
pub mod seed;
pub mod store;

pub fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

pub fn normalize_hosts(inputs: &[String]) -> anyhow::Result<Vec<String>> {
    inputs
        .iter()
        .map(|input| {
            let input = input.trim();
            let url = if input.contains("://") {
                url::Url::parse(input)
            } else {
                url::Url::parse(&format!("http://{input}/"))
            }
            .map_err(|error| anyhow::anyhow!("{input}: {error}"))?;
            page::host_key(&url).ok_or_else(|| anyhow::anyhow!("{input}: no host"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn normalizes_hosts_and_urls() {
        let hosts = super::normalize_hosts(&[
            "Example.org".into(),
            "https://docs.example.org/a/b".into(),
            "127.0.0.1:8080".into(),
        ])
        .unwrap();
        assert_eq!(hosts, ["example.org", "docs.example.org", "127.0.0.1:8080"]);
        assert!(super::normalize_hosts(&["http://".into()]).is_err());
    }
}
