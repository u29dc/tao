//! Resolve against the inventory only. A link can never initiate filesystem or network I/O.
use crate::{Hit, Link, Note};
use std::borrow::Cow;
use std::collections::HashMap;
use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfc_quick};

pub fn slug(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut dash = false;
    for c in text.chars() {
        if c.is_alphanumeric() {
            if dash {
                out.push('-');
            }
            dash = false;
            out.push(c.to_lowercase().next().unwrap_or(c));
        } else {
            dash = !out.is_empty();
        }
    }
    out
}

// Decode once, after separating literal query/fragment delimiters. A '+' is a filename byte.
fn decode(s: &str, lossy: bool) -> Option<Cow<'_, str>> {
    let Some(start) = s.find('%') else {
        return Some(Cow::Borrowed(s));
    };
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(&bytes[..start]);
    let mut i = start;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if let Some(pair) = bytes.get(i + 1..i + 3)
                && let (Some(a), Some(b)) = (
                    (pair[0] as char).to_digit(16),
                    (pair[1] as char).to_digit(16),
                )
            {
                out.push((16 * a + b) as u8);
                i += 3;
                continue;
            }
            if !lossy {
                return None;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    match String::from_utf8(out) {
        Ok(s) => Some(Cow::Owned(s)),
        Err(e) if lossy => Some(Cow::Owned(
            String::from_utf8_lossy(e.as_bytes()).into_owned(),
        )),
        Err(_) => None,
    }
}

fn anchor(fragment: &str) -> String {
    let decoded = decode(fragment, true).unwrap_or_default();
    let s = decoded.trim();
    let s = s.strip_prefix('#').map_or(s, str::trim);
    if s.starts_with('^') {
        s.to_ascii_lowercase()
    } else {
        slug(s)
    }
}

fn canonical(s: &str) -> Cow<'_, str> {
    let s = if s.contains('\\') {
        Cow::Owned(s.replace('\\', "/"))
    } else {
        Cow::Borrowed(s)
    };
    if s.is_ascii() || is_nfc_quick(s.chars()) == IsNormalized::Yes {
        s
    } else {
        Cow::Owned(s.nfc().collect())
    }
}

fn external(s: &str) -> bool {
    s.starts_with("//")
        || s.starts_with(r"\\")
        || s.split_once(':').is_some_and(|(scheme, _)| {
            !scheme.is_empty()
                && scheme
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.'))
        })
}

fn stem(s: &str) -> &str {
    match s.get(s.len().saturating_sub(3)..) {
        Some(end) if end.eq_ignore_ascii_case(".md") => &s[..s.len() - 3],
        _ => s,
    }
}

fn leaf(s: &str) -> &str {
    s.rsplit('/').next().unwrap_or(s)
}

// 'dir' is a canonical directory prefix with its final slash. Reject escaping the vault.
fn join(dir: &str, tail: &str) -> Option<String> {
    let mut path = String::with_capacity(dir.len() + tail.len());
    path.push_str(dir.trim_end_matches('/'));
    for part in tail.split('/') {
        match part {
            "" | "." => (),
            ".." if path.is_empty() => return None,
            ".." => path.truncate(path.rfind('/').unwrap_or(0)),
            _ => {
                if !path.is_empty() {
                    path.push('/');
                }
                path.push_str(part);
            }
        }
    }
    Some(path)
}

struct Document {
    path: Box<str>,
    start: usize,
    depth: usize,
    anchors: Vec<String>,
}

impl Document {
    fn dir(&self) -> &str {
        &self.path[..self.start]
    }

    fn distance(&self, other: &Self) -> usize {
        let common = self
            .dir()
            .bytes()
            .zip(other.dir().bytes())
            .take_while(|(a, b)| a == b)
            .filter(|(c, _)| *c == b'/')
            .count();
        self.depth + other.depth - 2 * common
    }
}

#[derive(Default)]
struct Matches {
    to: Option<u32>,
    count: u32,
    best: usize,
}

impl Matches {
    fn add(&mut self, src: Option<&Document>, docs: &[Document], id: u32) {
        let distance = src.map_or(0, |s| s.distance(&docs[id as usize]));
        if self.count == 0 || distance < self.best {
            self.best = distance;
            self.to = Some(id);
        } else if distance == self.best {
            self.to = None; // Equal nearest candidates are ambiguous, never a guessed edge.
        }
        self.count += 1;
    }

    fn one(id: u32) -> Self {
        Self {
            to: Some(id),
            count: 1,
            best: 0,
        }
    }
}

// The overwhelming majority of keys have a single id. Only collisions allocate a vector.
struct Bucket {
    first: u32,
    more: Vec<u32>,
}

impl Bucket {
    fn ids(&self) -> impl Iterator<Item = u32> + '_ {
        std::iter::once(self.first).chain(self.more.iter().copied())
    }
    fn frequent(&self) -> bool {
        self.more.len() >= 8
    }
}

type Table = HashMap<Box<str>, Bucket>;

fn insert(table: &mut Table, key: &str, id: u32) {
    if let Some(b) = table.get_mut(key) {
        // Documents are inserted in sequence. Repeated aliases on the same note count once.
        if b.more.last().copied().unwrap_or(b.first) != id {
            b.more.push(id);
        }
    } else {
        table.insert(
            key.into(),
            Bucket {
                first: id,
                more: Vec::new(),
            },
        );
    }
}

pub struct Resolver {
    docs: Vec<Document>,
    basenames: Table,
    aliases: Table,
    frequent_paths: Table,
}

impl Resolver {
    pub fn new(paths: &[String], notes: &[Note]) -> Self {
        let mut docs = Vec::with_capacity(paths.len());
        let mut basenames = Table::with_capacity(paths.len());
        let mut aliases = Table::with_capacity(notes.iter().map(|n| n.aliases.len()).sum());
        for (i, raw) in paths.iter().enumerate() {
            let path = canonical(raw.trim()).into_owned().into_boxed_str();
            let key = stem(&path);
            let name = leaf(key);
            insert(&mut basenames, name, i as u32);
            let start = key.len() - name.len();
            let depth = key.bytes().filter(|c| *c == b'/').count();
            let mut anchors = Vec::new();
            if let Some(note) = notes.get(i) {
                for alias in &note.aliases {
                    let name = canonical(alias.trim());
                    if !name.is_empty() {
                        insert(&mut aliases, &name, i as u32);
                    }
                }
                anchors.clone_from(&note.anchors);
                anchors.sort_unstable();
            }
            docs.push(Document {
                path,
                start,
                depth,
                anchors,
            });
        }
        // Only common names like INDEX.md need a second map keyed by full path.
        let mut frequent_paths = Table::new();
        for b in basenames.values().filter(|b| b.frequent()) {
            for id in b.ids() {
                insert(&mut frequent_paths, stem(&docs[id as usize].path), id);
            }
        }
        Self {
            docs,
            basenames,
            aliases,
            frequent_paths,
        }
    }

    fn nearest(&self, src: Option<&Document>, b: &Bucket) -> Matches {
        if b.more.is_empty() {
            return Matches::one(b.first);
        }
        let mut found = Matches::default();
        for id in b.ids() {
            found.add(src, &self.docs, id);
        }
        found
    }

    fn exact(&self, path: &str, wiki: bool, src: Option<&Document>, found: &mut Matches) {
        let key = stem(path);
        let Some(mut b) = self.basenames.get(leaf(key)) else {
            return;
        };
        if b.frequent() {
            let Some(group) = self.frequent_paths.get(key) else {
                return;
            };
            b = group;
        }
        for id in b.ids() {
            let candidate = &self.docs[id as usize].path;
            if (if wiki { stem(candidate) } else { candidate }) == (if wiki { key } else { path }) {
                found.add(src, &self.docs, id);
            }
        }
    }

    fn find(&self, src: Option<&Document>, key: &str, wiki: bool) -> Matches {
        let mut found = Matches::default();
        if matches!(key, "" | "." | "..") || key.contains(['\0', '\n', '\r']) {
            return found;
        }
        let dir = src.map_or("", Document::dir);
        if let Some(root) = key.strip_prefix('/') {
            if !root.starts_with('/')
                && let Some(p) = join("", root)
            {
                self.exact(&p, wiki, src, &mut found);
            }
            return found;
        }
        if wiki && !key.contains('/') {
            if let Some(b) = self.basenames.get(stem(key)) {
                if b.frequent() && src.is_some() {
                    self.exact(&format!("{dir}{key}"), true, src, &mut found);
                    if found.count > 0 {
                        found.count = 1 + b.more.len() as u32;
                        return found;
                    }
                }
                return self.nearest(src, b);
            }
        } else if !wiki || key.starts_with("./") || key.starts_with("../") {
            if let Some(p) = join(dir, key) {
                self.exact(&p, wiki, src, &mut found);
            }
            return found;
        } else {
            // Qualified wiki links can start at any whole ancestor of the source.
            let target = stem(key);
            let b = self.basenames.get(leaf(target));
            if key.split('/').any(|part| matches!(part, "" | "." | ".."))
                || b.is_some_and(Bucket::frequent)
            {
                let mut parent = dir;
                loop {
                    if let Some(p) = join(parent, key) {
                        self.exact(&p, true, src, &mut found);
                    }
                    if parent.is_empty() {
                        break;
                    }
                    let next = parent[..parent.len() - 1].rfind('/').map_or(0, |i| i + 1);
                    parent = &parent[..next];
                }
            } else if let Some(b) = b {
                for id in b.ids() {
                    if let Some(prefix) = stem(&self.docs[id as usize].path).strip_suffix(target)
                        && (prefix.is_empty() || prefix.ends_with('/'))
                        && dir.starts_with(prefix)
                    {
                        found.add(src, &self.docs, id);
                    }
                }
            }
        }
        if found.count == 0
            && !key.contains("/../")
            && let Some(b) = self.aliases.get(key)
        {
            return self.nearest(src, b);
        }
        found
    }

    pub fn resolve(&self, from: u32, link: &Link) -> Hit {
        let raw = link.target.trim();
        let src = self.docs.get(from as usize);
        if external(raw) {
            return Hit {
                to: None,
                status: "external".into(),
                candidates: 0,
            };
        }
        let found = if raw.is_empty() {
            if src.is_some() {
                Matches::one(from)
            } else {
                Matches::default()
            }
        } else if link.wiki {
            self.find(src, &canonical(raw), true)
        } else {
            let path = raw.split_once('?').map_or(raw, |(s, _)| s);
            decode(path, false)
                .map_or_else(Matches::default, |s| self.find(src, &canonical(&s), false))
        };
        let status = match found.to {
            None if found.count > 0 => "ambiguous",
            None if link.line == 0 => "pdf_reference",
            None => "unresolved",
            Some(id) => {
                let doc = &self.docs[id as usize];
                if !link.fragment.is_empty() && stem(&doc.path).len() != doc.path.len() {
                    let key = anchor(&link.fragment);
                    if key.is_empty() || doc.anchors.binary_search(&key).is_err() {
                        "bad_anchor"
                    } else {
                        "resolved"
                    }
                } else {
                    "resolved"
                }
            }
        };
        Hit {
            to: found.to,
            status: status.into(),
            candidates: found.count,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup(paths: &[&str], notes: &[Note]) -> Resolver {
        Resolver::new(
            &paths.iter().copied().map(String::from).collect::<Vec<_>>(),
            notes,
        )
    }

    fn link(target: &str, wiki: bool) -> Link {
        Link {
            target: target.into(),
            line: 1,
            wiki,
            ..Link::default()
        }
    }

    #[test]
    fn names_use_nearest_directory_and_report_ties() {
        let r = setup(
            &[
                "a/b/from.md",
                "a/b/Look.md",
                "Look.md",
                "a/bis/Look.md",
                "a/b/other/f.md",
                "a/b/nest/f.md",
                "a/b/other/f.pdf",
                "a/x.md",
                "x.md",
            ],
            &[],
        );
        for (token, expected, count) in [
            ("Look", 1, 3),
            ("Look.MD", 1, 3),
            ("/Look", 2, 1),
            ("./Look", 1, 1),
            ("../x", 7, 1),
            ("../../x", 8, 1),
            ("b/nest/f", 5, 1),
            (r"other\f.pdf", 6, 1),
        ] {
            let h = r.resolve(0, &link(token, true));
            assert_eq!((h.to, h.candidates), (Some(expected), count), "{token}");
        }
        let h = r.resolve(0, &link("f", true));
        assert_eq!(
            (h.to, h.status.as_str(), h.candidates),
            (None, "ambiguous", 2)
        );
        for missing in ["look", "b/Look", "other/f"] {
            assert_eq!(r.resolve(0, &link(missing, false)).status, "unresolved");
        }
    }

    #[test]
    fn common_basenames_use_exact_prefixes_only() {
        let r = setup(
            &[
                "a/b/source.md",
                "a/b/index.md",
                "a/index.md",
                "index.md",
                "c/index.md",
                "d/index.md",
                "e/index.md",
                "f/index.md",
                "g/index.md",
                "h/index.md",
                "i/index.md",
                "a/b/c/index.md",
                "a/bis/c/index.md",
            ],
            &[],
        );
        for (token, expected, count) in [
            ("index", 1, 12),
            ("c/index", 11, 2),
            ("/c/index", 4, 1),
            ("a/index", 2, 1),
        ] {
            let h = r.resolve(0, &link(token, true));
            assert_eq!((h.to, h.candidates), (Some(expected), count), "{token}");
        }
        assert_eq!(r.resolve(0, &link("c/index.md", false)).to, Some(11));
    }

    #[test]
    fn markdown_decodes_once_and_preserves_encoded_literals() {
        let r = setup(
            &[
                "a/source.md",
                "a/paper #2.pdf",
                "a/paper %232.pdf",
                "é.md",
                "a/T?x.md",
                "a/a+b.md",
                "a/plain",
                "a/plain.md",
            ],
            &[],
        );
        for (token, expected) in [
            ("./paper%20%232.pdf?download=1", 1),
            ("paper%20%25232.pdf", 2),
            ("../e%CC%81.md", 3),
            ("T%3Fx.md", 4),
            ("a+b.md", 5),
            ("plain", 6),
            ("plain.md", 7),
        ] {
            assert_eq!(
                r.resolve(0, &link(token, false)).to,
                Some(expected),
                "{token}"
            );
        }
        assert_eq!(r.resolve(0, &link("plain", true)).status, "ambiguous");
        assert_eq!(r.resolve(0, &link("plain.md", true)).status, "ambiguous");
        assert_eq!(r.resolve(0, &link("e\u{301}", true)).to, Some(3));
    }

    #[test]
    fn external_traversal_and_invalid_targets_do_not_create_edges() {
        let r = setup(&["a/source.md", "target.md"], &[]);
        for token in [
            "//host/app",
            r"\\server\share",
            "mailto:x@y",
            "file:///target.md",
            "https://site.invalid",
        ] {
            assert_eq!(r.resolve(0, &link(token, false)).status, "external");
        }
        for token in [
            "/../target.md",
            "../../target.md",
            "%2e%2e/%2E%2E/target.md",
            "%00target.md",
            "%ff",
            "target.md%",
            "a\r",
        ] {
            assert_eq!(
                r.resolve(0, &link(token, false)).status,
                "unresolved",
                "{token}"
            );
        }
        assert_eq!(
            r.resolve(
                0,
                &Link {
                    line: 0,
                    ..link("remote", false)
                }
            )
            .status,
            "pdf_reference"
        );
    }

    #[test]
    fn aliases_are_nfc_case_sensitive_deduplicated_and_lower_priority() {
        let notes = [
            Note::default(),
            Note {
                aliases: vec![
                    "Cafe\u{301} 図".into(),
                    "Café 図".into(),
                    "name".into(),
                    "Shared".into(),
                ],
                ..Note::default()
            },
            Note {
                aliases: vec!["Shared".into()],
                ..Note::default()
            },
        ];
        let r = setup(&["from.md", "a/other.md", "b/name.md"], &notes);
        let h = r.resolve(0, &link("Café 図", true));
        assert_eq!((h.to, h.candidates), (Some(1), 1));
        assert_eq!(r.resolve(0, &link("name", true)).to, Some(2));
        assert_eq!(r.resolve(0, &link("Shared", true)).status, "ambiguous");
        assert_eq!(r.resolve(0, &link("Café 図", false)).to, None);
        assert_eq!(r.resolve(0, &link("café 図", true)).to, None);
    }

    #[test]
    fn anchor_issues_keep_the_edge() {
        let notes = [Note {
            anchors: vec!["a-title".into(), "^block".into()],
            ..Note::default()
        }];
        let r = setup(&["from.md", "scan.pdf"], &notes);
        for (target, fragment, id, status) in [
            ("", "%23A%20Title", 0, "resolved"),
            ("from", "^BlOcK", 0, "resolved"),
            ("from", "missing", 0, "bad_anchor"),
            ("scan.pdf", "page=4", 1, "resolved"),
        ] {
            let h = r.resolve(
                0,
                &Link {
                    fragment: fragment.into(),
                    ..link(target, true)
                },
            );
            assert_eq!((h.to, h.status.as_str()), (Some(id), status));
        }
    }
}
