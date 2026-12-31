use crate::{Link, Note};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;

#[derive(Deserialize)]
struct Canvas<'a> {
    #[serde(default, borrow)]
    nodes: Vec<Card<'a>>,
}

#[derive(Deserialize)]
struct Card<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    file: Option<&'a RawValue>,
    text: Option<&'a RawValue>,
    background: Option<&'a RawValue>,
    url: Option<&'a RawValue>,
    subpath: Option<String>,
}

/// Reject incomplete canvases rather than publishing only their first edges.
pub fn canvas(body: &str) -> Option<Note> {
    let cards: Canvas<'_> = serde_json::from_str(body).ok()?;
    let mut note = Note::default();
    let mut prev = 0;
    let mut line = 1;
    for c in cards.nodes {
        let raw = match c.kind.as_ref() {
            "text" => c.text?,
            "file" => c.file?,
            "link" => c.url?,
            "group" => {
                if let Some(background) = c.background {
                    background
                } else {
                    continue;
                }
            }
            _ => continue,
        }
        .get();
        let value: String = serde_json::from_str(raw).ok()?;
        if value.is_empty() {
            continue;
        }
        let start = (raw.as_ptr() as usize).checked_sub(body.as_ptr() as usize)? + 1;
        line += body
            .get(prev..start)?
            .bytes()
            .filter(|b| *b == b'\n')
            .count() as u32;
        prev = start;
        if c.kind == "text" {
            // Escaped surrogate pairs consume twelve source bytes for one scalar.
            let (mut src, mut decoded) = (1, 0);
            for mut link in super::links::scan(&value, super::header_len(&value)) {
                while decoded < link.offset as usize {
                    if raw.as_bytes().get(src) == Some(&b'\\') {
                        if raw.as_bytes().get(src + 1) == Some(&b'u') {
                            let width = value.get(decoded..)?.chars().next()?.len_utf8();
                            src += if width == 4 { 12 } else { 6 };
                            decoded += width;
                        } else {
                            src += 2;
                            decoded += 1;
                        }
                    } else {
                        src += 1;
                        decoded += 1;
                    }
                }
                link.offset = (start + src - 1).try_into().ok()?;
                link.line = line;
                note.links.push(link);
            }
        } else {
            let file = c.kind != "link";
            let (target, fragment) = if file {
                let name = if value.starts_with('/') {
                    value
                } else {
                    format!("/{value}")
                };
                let sub = c.subpath.as_deref().unwrap_or_default();
                (name, sub.strip_prefix('#').unwrap_or(sub).to_owned())
            } else {
                let (name, frag) = value.split_once('#').unwrap_or((&value, ""));
                (name.to_owned(), frag.to_owned())
            };
            note.links.push(Link {
                target,
                fragment,
                offset: start.try_into().ok()?,
                line,
                wiki: file,
                embed: file,
            });
        }
    }
    Some(note)
}
