use scraper::{ElementRef, Html, Node, Selector};
use url::Url;

const EXCERPT_CHARS: usize = 300;
const LANGUAGE_SAMPLE_CHARS: usize = 3000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    English,
    German,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Parsed {
    pub title: String,
    pub description: String,
    pub text: String,
    pub links: Vec<Url>,
    pub canonical: Option<Url>,
    pub alternates: Vec<(Language, Url)>,
    pub noindex: bool,
    pub nofollow: bool,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Directives {
    noindex: bool,
    nofollow: bool,
}

impl Language {
    pub fn code(self) -> &'static str {
        match self {
            Language::English => "en",
            Language::German => "de",
        }
    }

    pub fn from_code(code: &str) -> Option<Language> {
        let primary = code.split(['-', '_']).next()?.to_ascii_lowercase();
        match primary.as_str() {
            "en" => Some(Language::English),
            "de" => Some(Language::German),
            _ => None,
        }
    }

    pub fn detect(text: &str) -> Option<Language> {
        let sample: String = text.chars().take(LANGUAGE_SAMPLE_CHARS).collect();
        match whatlang::detect(&sample)?.lang() {
            whatlang::Lang::Eng => Some(Language::English),
            whatlang::Lang::Deu => Some(Language::German),
            _ => None,
        }
    }
}

impl Parsed {
    pub fn excerpt(&self) -> String {
        let source = if self.description.is_empty() {
            &self.text
        } else {
            &self.description
        };
        source.chars().take(EXCERPT_CHARS).collect()
    }

    pub fn language(&self) -> Option<Language> {
        Language::detect(&format!("{} {}", self.title, self.text))
    }
}

pub fn parse(html: &str, base: &Url, robots_headers: &[String]) -> Parsed {
    let document = Html::parse_document(html);
    let directives = Directives::read(&meta_content(&document, "robots")).and(
        robots_headers
            .iter()
            .map(|header| Directives::read(header))
            .fold(Directives::default(), Directives::and),
    );
    Parsed {
        title: collapse(&first_text(&document, "title")),
        description: collapse(&meta_content(&document, "description")),
        text: body_text(&document),
        links: if directives.nofollow {
            Vec::new()
        } else {
            links(&document, base)
        },
        canonical: select(&document, r#"link[rel~="canonical"][href]"#)
            .next()
            .and_then(|link| link.value().attr("href"))
            .and_then(|href| normalize(base, href)),
        alternates: select(&document, r#"link[rel~="alternate"][hreflang][href]"#)
            .filter_map(|link| {
                let language = Language::from_code(link.value().attr("hreflang")?)?;
                Some((language, normalize(base, link.value().attr("href")?)?))
            })
            .collect(),
        noindex: directives.noindex,
        nofollow: directives.nofollow,
    }
}

pub fn decode(body: &[u8], content_type: Option<&str>) -> String {
    let declared = content_type
        .and_then(charset)
        .or_else(|| {
            let head = String::from_utf8_lossy(&body[..body.len().min(2048)]).to_ascii_lowercase();
            head.split("<meta")
                .skip(1)
                .find_map(|meta| charset(meta.split('>').next()?))
        })
        .and_then(|label| encoding_rs::Encoding::for_label(label.as_bytes()))
        .unwrap_or(encoding_rs::UTF_8);
    declared.decode(body).0.into_owned()
}

fn charset(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    let value = lower.split("charset=").nth(1)?;
    let value = value.trim_start_matches(['"', '\'', ' ']);
    let end = value
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
        .unwrap_or(value.len());
    (end > 0).then(|| value[..end].to_string())
}

impl Directives {
    fn read(text: &str) -> Directives {
        const VALUED: [&str; 4] = [
            "max-snippet",
            "max-image-preview",
            "max-video-preview",
            "unavailable_after",
        ];
        let mut directives = Directives::default();
        let mut ours = true;
        for token in text.split(',') {
            let token = token.trim().to_ascii_lowercase();
            let directive = match token.split_once(':') {
                Some((name, _)) if VALUED.contains(&name.trim()) => token.as_str(),
                Some((agent, directive)) => {
                    ours = agent.trim() == "gwundernas";
                    directive.trim()
                }
                None => token.as_str(),
            };
            if !ours {
                continue;
            }
            match directive {
                "noindex" => directives.noindex = true,
                "nofollow" => directives.nofollow = true,
                "none" => {
                    directives = Directives {
                        noindex: true,
                        nofollow: true,
                    }
                }
                _ => {}
            }
        }
        directives
    }

    fn and(self, other: Directives) -> Directives {
        Directives {
            noindex: self.noindex || other.noindex,
            nofollow: self.nofollow || other.nofollow,
        }
    }
}

pub fn normalize(base: &Url, href: &str) -> Option<Url> {
    let mut url = base.join(href.trim()).ok()?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return None;
    }
    url.set_fragment(None);
    Some(url)
}

pub fn host_key(url: &Url) -> Option<String> {
    let host = url.host_str()?.to_ascii_lowercase();
    Some(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    })
}

fn select<'a>(document: &'a Html, selector: &str) -> impl Iterator<Item = ElementRef<'a>> {
    let selector = Selector::parse(selector).expect("static selector");
    document.select(&selector).collect::<Vec<_>>().into_iter()
}

fn first_text(document: &Html, selector: &str) -> String {
    select(document, selector)
        .next()
        .map(|element| element.text().collect())
        .unwrap_or_default()
}

fn meta_content(document: &Html, name: &str) -> String {
    select(document, "meta[name][content]")
        .find(|meta| {
            meta.value()
                .attr("name")
                .is_some_and(|value| value.eq_ignore_ascii_case(name))
        })
        .and_then(|meta| meta.value().attr("content"))
        .unwrap_or_default()
        .to_string()
}

fn links(document: &Html, base: &Url) -> Vec<Url> {
    select(document, "a[href]")
        .filter(|anchor| {
            !anchor.value().attr("rel").is_some_and(|rel| {
                rel.split_ascii_whitespace()
                    .any(|r| r.eq_ignore_ascii_case("nofollow"))
            })
        })
        .filter_map(|anchor| normalize(base, anchor.value().attr("href")?))
        .collect()
}

fn body_text(document: &Html) -> String {
    let Some(body) = select(document, "body").next() else {
        return String::new();
    };
    let words: Vec<&str> = body
        .descendants()
        .filter_map(|node| match node.value() {
            Node::Text(text) if !inside_hidden(node) => Some(&**text),
            _ => None,
        })
        .flat_map(str::split_whitespace)
        .collect();
    words.join(" ")
}

fn inside_hidden(node: ego_tree::NodeRef<'_, Node>) -> bool {
    node.ancestors().any(|ancestor| {
        ancestor.value().as_element().is_some_and(|element| {
            matches!(
                element.name(),
                "script" | "style" | "noscript" | "template" | "svg"
            )
        })
    })
}

fn collapse(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> Url {
        Url::parse("https://example.org/docs/page").unwrap()
    }

    #[test]
    fn reads_title_description_text_and_links() {
        let parsed = parse(
            r#"<html><head><title> The  Title </title>
               <meta name="Description" content="A short description.">
               <link rel="canonical" href="/docs/page#top"></head>
               <body><h1>Heading</h1><p>Some <b>bold</b> words.</p>
               <script>var hidden = 1;</script><style>.x{}</style>
               <a href="other">relative</a> <a href="https://elsewhere.net/x#frag">abs</a>
               <a href="mailto:a@b.c">mail</a> <a href="/skip" rel="nofollow">skip</a></body></html>"#,
            &base(),
            &[],
        );
        assert_eq!(parsed.title, "The Title");
        assert_eq!(parsed.description, "A short description.");
        assert_eq!(
            parsed.text,
            "Heading Some bold words. relative abs mail skip"
        );
        assert_eq!(
            parsed.links,
            vec![
                Url::parse("https://example.org/docs/other").unwrap(),
                Url::parse("https://elsewhere.net/x").unwrap(),
            ]
        );
        assert_eq!(parsed.canonical, Some(base()));
        assert!(!parsed.noindex);
        assert_eq!(parsed.excerpt(), "A short description.");
    }

    #[test]
    fn honours_meta_robots() {
        let parsed = parse(
            r#"<html><head><meta name="robots" content="noindex, nofollow"></head>
               <body><a href="/a">a</a></body></html>"#,
            &base(),
            &[],
        );
        assert!(parsed.noindex);
        assert!(parsed.nofollow);
        assert!(parsed.links.is_empty());
    }

    #[test]
    fn reads_directives_exactly_and_from_the_header() {
        let page = r#"<html><head><meta name="robots" content="index, follow, max-image-preview:none"></head>
               <body><a href="/a">a</a></body></html>"#;
        let parsed = parse(page, &base(), &[]);
        assert!(!parsed.noindex && !parsed.nofollow);
        let parsed = parse(page, &base(), &["otherbot: noindex, nofollow".into()]);
        assert!(!parsed.noindex && !parsed.nofollow);
        let parsed = parse(
            page,
            &base(),
            &["otherbot: noindex".into(), "gwundernas: noindex".into()],
        );
        assert!(parsed.noindex && !parsed.nofollow);
        let parsed = parse(page, &base(), &["none".into()]);
        assert!(parsed.noindex && parsed.nofollow && parsed.links.is_empty());
    }

    #[test]
    fn reads_language_alternates() {
        let parsed = parse(
            r#"<html><head><link rel="alternate" hreflang="de-CH" href="/de/">
               <link rel="alternate" hreflang="fr" href="/fr/"></head><body></body></html>"#,
            &base(),
            &[],
        );
        assert_eq!(
            parsed.alternates,
            [(
                Language::German,
                Url::parse("https://example.org/de/").unwrap()
            )]
        );
    }

    #[test]
    fn decodes_the_declared_charset() {
        let latin1 = b"<html><body>Gr\xfc\xdfe</body></html>";
        assert_eq!(
            decode(latin1, Some("text/html; charset=ISO-8859-1")),
            "<html><body>Grüße</body></html>"
        );
        let meta =
            b"<html><head><meta charset=\"windows-1252\"></head><body>M\xfcnchen</body></html>";
        assert!(decode(meta, Some("text/html")).contains("München"));
        assert_eq!(decode("Zürich".as_bytes(), None), "Zürich");
    }

    #[test]
    fn excerpt_falls_back_to_text() {
        let parsed = parse(
            "<html><body><p>Only body text here.</p></body></html>",
            &base(),
            &[],
        );
        assert_eq!(parsed.excerpt(), "Only body text here.");
    }

    #[test]
    fn detects_english_and_german_only() {
        assert_eq!(
            Language::detect(
                "The quick brown fox jumps over the lazy dog while the farmer watches from the field."
            ),
            Some(Language::English)
        );
        assert_eq!(
            Language::detect(
                "Der schnelle braune Fuchs springt über den faulen Hund, während der Bauer vom Feld aus zuschaut."
            ),
            Some(Language::German)
        );
        assert_eq!(
            Language::detect(
                "Le renard brun rapide saute par-dessus le chien paresseux pendant que le fermier regarde."
            ),
            None
        );
    }

    #[test]
    fn host_key_keeps_port() {
        assert_eq!(
            host_key(&Url::parse("http://127.0.0.1:8080/a").unwrap()).as_deref(),
            Some("127.0.0.1:8080")
        );
        assert_eq!(
            host_key(&Url::parse("https://Example.org/").unwrap()).as_deref(),
            Some("example.org")
        );
    }
}
