use std::io::{Read, Write};

use anyhow::Context;
use flate2::write::MultiGzDecoder;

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

pub struct Hosts {
    pending: Vec<u8>,
    hosts: Vec<(String, f32)>,
    top: usize,
}

enum Sink {
    Gzip(Box<MultiGzDecoder<Hosts>>),
    Plain(Hosts),
}

impl Hosts {
    fn new(top: usize) -> Hosts {
        Hosts {
            pending: Vec::new(),
            hosts: Vec::new(),
            top,
        }
    }

    fn done(&self) -> bool {
        self.hosts.len() >= self.top
    }

    fn finish(mut self) -> Vec<(String, f32)> {
        if !self.done() {
            let rest = String::from_utf8_lossy(&self.pending).into_owned();
            self.hosts.extend(parse_line(rest.trim_end()));
        }
        self.hosts.truncate(self.top);
        self.hosts
    }
}

impl Write for Hosts {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.pending.extend_from_slice(bytes);
        let mut start = 0;
        while !self.done() {
            let Some(end) = self.pending[start..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let line = String::from_utf8_lossy(&self.pending[start..start + end]).into_owned();
            self.hosts.extend(parse_line(line.trim_end()));
            start += end + 1;
        }
        self.pending.drain(..start);
        if self.done() {
            self.pending.clear();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Sink {
    fn new(gzipped: bool, top: usize) -> Sink {
        if gzipped {
            Sink::Gzip(Box::new(MultiGzDecoder::new(Hosts::new(top))))
        } else {
            Sink::Plain(Hosts::new(top))
        }
    }

    fn feed(&mut self, bytes: &[u8]) -> std::io::Result<bool> {
        match self {
            Sink::Gzip(decoder) => {
                decoder.write_all(bytes)?;
                Ok(decoder.get_ref().done())
            }
            Sink::Plain(hosts) => {
                hosts.write_all(bytes)?;
                Ok(hosts.done())
            }
        }
    }

    fn finish(self, complete: bool) -> std::io::Result<Vec<(String, f32)>> {
        Ok(match self {
            Sink::Gzip(mut decoder) => {
                if complete {
                    decoder.try_finish()?;
                }
                let hosts = std::mem::replace(decoder.get_mut(), Hosts::new(0));
                hosts.finish()
            }
            Sink::Plain(hosts) => hosts.finish(),
        })
    }
}

pub fn read(
    mut reader: impl Read,
    gzipped: bool,
    top: usize,
) -> anyhow::Result<Vec<(String, f32)>> {
    let mut sink = Sink::new(gzipped, top);
    let mut buffer = vec![0; 1 << 16];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            return Ok(sink.finish(true)?);
        }
        if sink.feed(&buffer[..read])? {
            return Ok(sink.finish(false)?);
        }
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
    let mut sink = Sink::new(url.ends_with(".gz"), top);
    loop {
        let Some(chunk) = response.chunk().await? else {
            return Ok(sink.finish(true)?);
        };
        if sink.feed(&chunk)? {
            return Ok(sink.finish(false)?);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "#harmonicc_pos\t#harmonicc_val\t#pr_pos\t#pr_val\t#host_rev\n\
        1\t3.7E7\t5\t0.004\tcom.facebook.www\n\
        2\t3.6E7\t4\t0.006\tcom.googleapis.fonts\n\
        3\t3.5E7\t2\t0.008\t4.3.2.1\n\
        4\t3.4E7\t6\t0.004\tch.example";

    fn gzip(text: &str) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap()
    }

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
        assert_eq!(read(gzip(SAMPLE).as_slice(), true, 2).unwrap().len(), 2);
    }

    #[test]
    fn reads_gzip_in_small_pieces() {
        let compressed = gzip(SAMPLE);
        assert_eq!(read(compressed.as_slice(), true, 10).unwrap().len(), 3);
        let mut sink = Sink::new(true, 10);
        for chunk in compressed.chunks(7) {
            sink.feed(chunk).unwrap();
        }
        assert_eq!(sink.finish(true).unwrap().len(), 3);
    }

    #[test]
    fn rank_decreases_with_position() {
        assert!(rank(1) > rank(10) && rank(10) > rank(1_000_000));
        assert!((rank(10) - 0.5).abs() < 1e-6);
    }
}
