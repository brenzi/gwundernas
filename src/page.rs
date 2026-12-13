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
    pub noindex: bool,
    pub nofollow: bool,
}

impl Language {
    pub fn code(self) -> &'static str {
        match self {
            Language::English => "en",
            Language::German => "de",
        }
    }

    pub fn from_code(code: &str) -> Option<Language> {
        match code {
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

pub fn parse(html: &str, base: &Url) -> Parsed {
    let document = Html::parse_document(html);
    let robots = meta_content(&document, "robots").to_ascii_lowercase();
    let nofollow = robots.contains("nofollow") || robots.contains("none");
    Parsed {
        title: collapse(&first_text(&document, "title")),
        description: collapse(&meta_content(&document, "description")),
        text: body_text(&document),
        links: if nofollow {
            Vec::new()
        } else {
            links(&document, base)
        },
        canonical: select(&document, r#"link[rel~="canonical"][href]"#)
            .next()
            .and_then(|link| link.value().attr("href"))
            .and_then(|href| normalize(base, href)),
        noindex: robots.contains("noindex") || robots.contains("none"),
        nofollow,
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
        );
        assert!(parsed.noindex);
        assert!(parsed.nofollow);
        assert!(parsed.links.is_empty());
    }

    #[test]
    fn excerpt_falls_back_to_text() {
        let parsed = parse(
            "<html><body><p>Only body text here.</p></body></html>",
            &base(),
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
