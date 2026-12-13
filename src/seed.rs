use std::io::{BufRead, BufReader, Read, Write};

use anyhow::Context;
use flate2::read::MultiGzDecoder;
use flate2::write::MultiGzDecoder as MultiGzWriter;

pub fn rank(position: u64) -> f32 {
    1.0 / (1.0 + (position.max(1) as f32).log10())
}

pub fn parse_line(line: &str) -> Option<(String, f32)> {
    if line.starts_with('#') {
        return None;
    }
    let mut fields = line.split('\t');
    let position: u64 = fields.next()?.trim().parse().ok()?;
    let reversed = fields.nth(3)?.trim();
    let labels: Vec<&str> = reversed.split('.').rev().collect();
    if labels
        .iter()
        .all(|label| label.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some((labels.join(".").to_ascii_lowercase(), rank(position)))
}

pub fn read(reader: impl Read, gzipped: bool, top: usize) -> anyhow::Result<Vec<(String, f32)>> {
    let reader: Box<dyn Read> = if gzipped {
        Box::new(MultiGzDecoder::new(reader))
    } else {
        Box::new(reader)
    };
    let mut hosts = Vec::new();
    for line in BufReader::new(reader).lines() {
        if hosts.len() >= top {
            break;
        }
        hosts.extend(parse_line(&line?));
    }
    Ok(hosts)
}

struct LineSink {
    pending: Vec<u8>,
    hosts: Vec<(String, f32)>,
    top: usize,
}

impl Write for LineSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.pending.extend_from_slice(bytes);
        while self.hosts.len() < self.top {
            let Some(end) = self.pending.iter().position(|&b| b == b'\n') else {
                break;
            };
            let line: Vec<u8> = self.pending.drain(..=end).collect();
            self.hosts
                .extend(parse_line(String::from_utf8_lossy(&line).trim_end()));
        }
        if self.hosts.len() >= self.top {
            self.pending.clear();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub async fn download(
    client: &reqwest::Client,
    url: &str,
    top: usize,
) -> anyhow::Result<Vec<(String, f32)>> {
    let mut response = client
        .get(url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .with_context(|| format!("requesting {url}"))?;
    let mut decoder = MultiGzWriter::new(LineSink {
        pending: Vec::new(),
        hosts: Vec::new(),
        top,
    });
    while decoder.get_ref().hosts.len() < top {
        let Some(chunk) = response.chunk().await? else {
            decoder.try_finish()?;
            break;
        };
        decoder.write_all(&chunk)?;
    }
    let sink = decoder.get_mut();
    if sink.hosts.len() < top {
        let rest = String::from_utf8_lossy(&sink.pending).into_owned();
        sink.hosts.extend(parse_line(rest.trim_end()));
    }
    let mut hosts = std::mem::take(&mut sink.hosts);
    hosts.truncate(top);
    Ok(hosts)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "#harmonicc_pos\t#harmonicc_val\t#pr_pos\t#pr_val\t#host_rev\n\
        1\t3.7E7\t5\t0.004\tcom.facebook.www\n\
        2\t3.6E7\t4\t0.006\tcom.googleapis.fonts\n\
        3\t3.5E7\t2\t0.008\t4.3.2.1\n\
        4\t3.4E7\t6\t0.004\tch.example\n";

    #[test]
    fn restores_hosts_skips_header_and_addresses() {
        let hosts = read(SAMPLE.as_bytes(), false, 10).unwrap();
        let names: Vec<&str> = hosts.iter().map(|(h, _)| h.as_str()).collect();
        assert_eq!(
            names,
            ["www.facebook.com", "fonts.googleapis.com", "example.ch"]
        );
        assert!(hosts.windows(2).all(|w| w[0].1 > w[1].1));
        assert_eq!(hosts[0].1, 1.0);
    }

    #[test]
    fn stops_at_top() {
        assert_eq!(read(SAMPLE.as_bytes(), false, 2).unwrap().len(), 2);
    }

    #[test]
    fn reads_gzip() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(SAMPLE.as_bytes()).unwrap();
        let compressed = encoder.finish().unwrap();
        assert_eq!(read(compressed.as_slice(), true, 10).unwrap().len(), 3);
        let mut decoder = MultiGzWriter::new(LineSink {
            pending: Vec::new(),
            hosts: Vec::new(),
            top: 2,
        });
        for chunk in compressed.chunks(7) {
            decoder.write_all(chunk).unwrap();
        }
        assert_eq!(decoder.get_ref().hosts.len(), 2);
    }

    #[test]
    fn rank_decreases_with_position() {
        assert!(rank(1) > rank(10) && rank(10) > rank(1_000_000));
        assert!((rank(10) - 0.5).abs() < 1e-6);
    }
}
