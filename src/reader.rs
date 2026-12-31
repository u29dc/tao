//! Snapshot queries and revision-safe live reads. Never read a caller's path
//! directly. Resolve it to one physical inventory row, then reject symlinks.
use crate::{
    Pdf, Result, Stamp, arg, bad, check, flag,
    index::{self, Snapshot},
    number,
    pages::Pages,
    pdf, scan, store,
};
use serde_json::{Value, json};
use std::{collections::HashMap, fmt::Write, io::Read, path::Path};
use unicode_normalization::UnicodeNormalization;

/// Preserve exact spelling when present. Reject a normalized tie rather
/// than switching silently to a different file on a different filesystem.
pub fn find_id(paths: &[String], key: &str) -> Result<usize> {
    if let Ok(i) = paths.binary_search_by(|x| x.as_str().cmp(key)) {
        return Ok(i);
    }
    check(!key.is_ascii())?;
    let key = key.nfc().collect::<String>();
    let mut hits = paths
        .iter()
        .enumerate()
        .filter(|(_, p)| !p.is_ascii() && p.nfc().eq(key.chars()));
    let id = hits.next().ok_or_else(bad)?.0;
    check(hits.next().is_none())?;
    Ok(id)
}

pub fn in_scope(path: &str, scope: &str) -> bool {
    scope.is_empty()
        || path.strip_prefix(scope).is_some_and(|suffix| {
            suffix.is_empty() || scope.ends_with('/') || suffix.starts_with('/')
        })
}

pub fn extension_matches(path: &str, ext: &str) -> bool {
    if ext.is_empty() {
        return true;
    }
    let Some(i) = path.len().checked_sub(ext.len() + 1) else {
        return false;
    };
    path.as_bytes()[i] == b'.' && path[i + 1..].eq_ignore_ascii_case(ext)
}

pub fn plain(path: &str) -> bool {
    ["md", "base", "txt", "canvas"]
        .iter()
        .any(|ext| index::is(path, ext))
}

pub fn coverage(doc: &Pdf) -> (usize, usize) {
    let (mut attempted, mut remaining) = (0, 0);
    for (i, part) in doc.text.split_terminator('\x0c').enumerate() {
        match doc.ocr.get(i) {
            Some(layer) if part.trim().is_empty() || !layer.trim().is_empty() => attempted += 1,
            None if part.trim().is_empty() => remaining += 1,
            _ => {}
        }
    }
    (attempted, remaining)
}

fn window(out: &mut Value, text: &str, offset: usize, size: usize) -> Result<()> {
    check(size >= 4 && text.is_char_boundary(offset))?;
    let end = text.floor_char_boundary(text.len().min(offset.saturating_add(size)));
    out["content"] = Value::from(&text[offset..end]);
    out["offset"] = offset.into();
    out["next_offset"] = end.into();
    out["truncated"] = (end < text.len()).into();
    Ok(())
}

fn revision(stamp: Stamp) -> String {
    let mut out = String::with_capacity(64);
    for part in stamp.0 {
        let _ = write!(out, "{:016x}", part.swap_bytes());
    }
    out
}

fn read_pdf(
    s: &Snapshot,
    args: &[String],
    id: usize,
    file: &Path,
    current: bool,
    out: &mut Value,
) -> Result<String> {
    let h = &s.store.head;
    let page = number(args, "--page", 1, 1_000_000)?;
    let explicit = arg(args, "--pages").is_some();
    let ocr = flag(args, "--ocr");
    check(page > 0 && h.pdf_pages <= 512 && h.ocr_pages <= 512)?;
    let prior = if current && h.pdf_pages > 0 && (page == 1 || (ocr && page <= h.ocr_pages)) {
        Pages::open(&s.store)?.get(id)?
    } else {
        None
    };
    let pages = if !explicit && page == 1 && prior.is_some() {
        h.pdf_pages
    } else {
        number(
            args,
            "--pages",
            if h.pdf_pages == 0 {
                32
            } else {
                h.pdf_pages.min(256)
            },
            256,
        )?
    };
    check(pages > 0)?;
    out["page"] = page.into();
    if ocr {
        check(!explicit || pages == 1)?;
        out["ocr_unverified"] = true.into();
        if page <= h.ocr_pages
            && let Some(layer) = prior
                .and_then(|pdf| pdf.ocr.into_iter().nth(page - 1))
                .filter(|x| !x.is_empty())
        {
            if h.mode == "quick" {
                out["quick_ocr"] = true.into();
            }
            return Ok(layer);
        }
        return pdf::ocr_page(file, page);
    }
    let saved = prior.filter(|_| page == 1 && pages == h.pdf_pages);
    out["cached"] = saved.is_some().into();
    let doc = match saved {
        Some(doc) => doc,
        None => pdf::read(file, page, pages)?,
    };
    let (attempted, remaining) = coverage(&doc);
    out["pages_requested"] = pages.into();
    out["more_pages_or_bytes"] = doc.truncated.into();
    out["needs_ocr"] = doc.text.trim().is_empty().into();
    out["ocr_pages_attempted"] = attempted.into();
    out["ocr_pages_remaining"] = remaining.into();
    out["links"] = doc.links.into();
    Ok(doc.text)
}

fn read(s: &Snapshot, args: &[String]) -> Result<Value> {
    let id = find_id(&s.paths, arg(args, "--path").ok_or_else(bad)?)?;
    let path = &s.paths[id];
    let root = Path::new(&s.store.head.root);
    let file = root.join(path);
    let offset = number(args, "--offset", 0, 64 << 20)?;
    let max_bytes = number(args, "--max-bytes", 65536, 4 << 20)?;
    // Always open with no-follow, even when serving OCR or text from cache.
    let guard = store::reader(&file)?;
    let before = scan::revision(guard.metadata()?)?;
    check(scan::stamp(&file)? == before)?;
    let current = s.stamps.get(id) == Some(&before);
    let revision = revision(before);
    if let Some(wanted) = arg(args, "--revision") {
        check(wanted == revision)?;
    } else {
        check(current || offset == 0)?;
    }
    let mut out = json!({"path":path,"revision":revision,"index_current":current});
    let text = if index::is(path, "pdf") {
        Some(read_pdf(s, args, id, &file, current, &mut out)?)
    } else {
        check(arg(args, "--page").is_none() && arg(args, "--pages").is_none())?;
        if flag(args, "--ocr") {
            check(
                ["jpg", "jpeg", "png", "heic", "tif", "tiff", "webp"]
                    .iter()
                    .any(|ext| index::is(path, ext)),
            )?;
            out["ocr_unverified"] = true.into();
            out["image"] = true.into();
            Some(pdf::image(&file)?)
        } else if plain(path) {
            let bytes = before.0[0];
            check(bytes <= 64 << 20)?;
            let mut text = String::with_capacity(bytes as usize);
            (&guard).take(bytes + 1).read_to_string(&mut text)?;
            check(text.len() as u64 == bytes)?;
            Some(text)
        } else {
            out["inventory_only"] = true.into();
            out["size"] = before.0[0].into();
            None
        }
    };
    if let Some(text) = text {
        window(&mut out, &text, offset, max_bytes)?;
    }
    check(scan::stamp(&file)? == before && scan::revision(guard.metadata()?)? == before)?;
    Ok(out)
}

struct Page<'a> {
    scope: &'a str,
    state: &'a str,
    needle: String,
    limit: usize,
    offset: usize,
    total: usize,
    items: Vec<Value>,
}

impl Page<'_> {
    fn push(&mut self, make: impl FnOnce() -> Value) {
        if self.total >= self.offset && self.items.len() < self.limit {
            self.items.push(make());
        }
        self.total += 1;
    }

    fn matches(&self, s: &str) -> bool {
        self.needle.is_empty() || s.to_lowercase().contains(&self.needle)
    }

    // Only emit the requested window. Iterate through the remainder for
    // an exact total even when --limit 0 asks for counts only.
    fn records(&mut self, s: &Snapshot, task: bool) -> Result<()> {
        let prefix = if task { "x\t" } else { "h\t" };
        let meta = s.metadata()?;
        check(meta.len() == s.paths.len())?;
        for (path, entries) in s.paths.iter().zip(meta) {
            if entries.is_empty() || !in_scope(path, self.scope) {
                continue;
            }
            let by_path = self.matches(path);
            for row in entries.lines().filter_map(|r| r.strip_prefix(prefix)) {
                let mut fields = row.splitn(3, '\t');
                let line = fields
                    .next()
                    .ok_or_else(bad)?
                    .parse::<u32>()
                    .map_err(|_| bad())?;
                check(line > 0)?;
                let field = fields.next().ok_or_else(bad)?;
                let text = fields.next().ok_or_else(bad)?;
                if !by_path && !self.matches(text) {
                    continue;
                }
                if task {
                    check(matches!(field, "open" | "done" | "cancelled"))?;
                    if self.state == "all" || self.state == field {
                        self.push(|| json!({"path":path,"line":line,"state":field,"text":text}));
                    }
                } else {
                    let level = field.parse::<u8>().map_err(|_| bad())?;
                    check((1..=6).contains(&level))?;
                    self.push(|| json!({"path":path,"line":line,"level":level,"text":text}));
                }
            }
        }
        Ok(())
    }

    fn aggregates(&mut self, s: &Snapshot, kind: &str) -> Result<()> {
        // Each token contributes at most once per file, including inline tags
        // that repeat a YAML tag. Document IDs arrive in ascending order.
        let mut counts = HashMap::<String, (usize, usize)>::new();
        let mut add = |i: usize, token: &str| {
            if let Some((total, last)) = counts.get_mut(token) {
                if *last != i {
                    *total += 1;
                    *last = i;
                }
            } else if self.matches(token) {
                counts.insert(token.to_owned(), (1, i));
            }
        };
        let properties = kind == "properties";
        if kind == "aliases" {
            let rows: Vec<index::Symbols<serde::de::IgnoredAny>> =
                serde_json::from_slice(&s.store.read(store::SYMBOLS)?)?;
            check(rows.len() == s.paths.len())?;
            for (i, (aliases, _, _)) in rows.into_iter().enumerate() {
                if in_scope(&s.paths[i], self.scope) {
                    let names = s
                        .edits
                        .get(&(i as u32))
                        .map_or(&aliases, |e| &e.note.aliases);
                    for name in names {
                        add(i, name);
                    }
                }
            }
        } else {
            let prefix = if properties { "p\t" } else { "t\t" };
            let meta = s.metadata()?;
            check(meta.len() == s.paths.len())?;
            for (i, entries) in meta.iter().enumerate() {
                if !entries.is_empty() && in_scope(&s.paths[i], self.scope) {
                    for name in entries.lines().filter_map(|r| r.strip_prefix(prefix)) {
                        add(i, name);
                    }
                }
            }
        }
        let mut counts: Vec<_> = counts.into_iter().collect();
        counts.sort_unstable_by(|(a, (na, _)), (b, (nb, _))| {
            if properties {
                a.cmp(b)
            } else {
                nb.cmp(na).then_with(|| a.cmp(b))
            }
        });
        for (token, (total, _)) in counts {
            self.push(|| {
                if properties {
                    json!({"key":token,"total":total})
                } else {
                    json!({"token":token,"total":total})
                }
            });
        }
        Ok(())
    }
}

pub fn run(s: &Snapshot, args: &[String]) -> Result<Value> {
    check(!flag(args, "--no-pii") && !flag(args, "--include-pii"))?;
    let cmd = args.first().ok_or_else(bad)?.as_str();
    let sub = args.get(1).map(String::as_str).unwrap_or("");
    let kind = match (cmd, sub) {
        ("query", _) => arg(args, "--from").ok_or_else(bad)?,
        ("doc", "read") => return read(s, args),
        ("base", "list") => "bases",
        ("files", "list") => "files",
        ("doc", "list") => "docs",
        ("task", "list") => "tasks",
        ("meta", "tags" | "properties" | "aliases" | "headings") => sub,
        _ => return Err(bad()),
    };
    let limit = number(args, "--limit", 100, 10_000)?;
    let offset = number(args, "--offset", 0, 100_000_000)?;
    let state = arg(args, "--state").unwrap_or("all");
    check(matches!(state, "all" | "open" | "done"))?;
    let scope = arg(args, "--scope").unwrap_or("");
    let needle = arg(args, "--query").unwrap_or("").to_lowercase();
    let mut page = Page {
        scope,
        state,
        needle,
        limit,
        offset,
        total: 0,
        items: Vec::new(),
    };
    match kind {
        "docs" | "files" | "bases" => {
            check(arg(args, "--query").is_none())?;
            let ext = match kind {
                "docs" => "md",
                "bases" => "base",
                _ => {
                    let x = arg(args, "--ext").unwrap_or("");
                    x.strip_prefix('.').unwrap_or(x)
                }
            };
            for path in &s.paths {
                if in_scope(path, scope) && extension_matches(path, ext) {
                    page.push(|| json!({"path":path}));
                }
            }
            return Ok(json!({"total":page.total,"items":page.items}));
        }
        "task" | "tasks" => page.records(s, true)?,
        "headings" => page.records(s, false)?,
        "meta:aliases" | "aliases" => page.aggregates(s, "aliases")?,
        "meta:tags" | "tags" => page.aggregates(s, "tags")?,
        "meta:properties" | "properties" => page.aggregates(s, "properties")?,
        _ => return Err(bad()),
    }
    Ok(json!({"items":page.items,"total":page.total,"limit":limit,"offset":offset}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unicode_and_scope() {
        let paths = ["A.md".into(), "Cafe\u{301}.md".into()];
        assert_eq!(find_id(&paths, "Café.md").unwrap(), 1);
        assert!(find_id(&paths, "missing").is_err());
        assert!(find_id(&["A\u{30a}.md".into(), "Å.md".into()], "Å.md").is_err());
        assert!(in_scope("notes/hello.md", "notes"));
        assert!(!in_scope("notes-old/hello.md", "notes"));
        assert!(in_scope("notes/hello.md", "notes/"));
        assert!(extension_matches("archive.TAR.gz", "tar.gz"));
        assert!(!extension_matches("résumémd", "md"));
    }
    #[test]
    fn byte_windows_and_revision() {
        let mut v = json!({});
        let source = "a🍎bétá";
        window(&mut v, source, 0, 4).unwrap();
        assert_eq!(v["content"], "a");
        assert_eq!(v["next_offset"], 1);
        window(&mut v, source, 1, 4).unwrap();
        assert_eq!(v["content"], "🍎");
        assert!(window(&mut v, source, 2, 6).is_err());
        assert!(window(&mut v, source, 0, 3).is_err());
        assert!(window(&mut v, source, source.len() + 1, 4).is_err());
        let rev = revision(Stamp([257, 1, 0, u64::MAX]));
        assert_eq!(
            rev,
            "010100000000000001000000000000000000000000000000ffffffffffffffff"
        );
    }
    #[test]
    fn ocr_coverage_skips_alignment_placeholders() {
        let mut doc = Pdf {
            text: "native\x0c\x0cnative\x0c \x0c".into(),
            ocr: vec![String::new(), "scan".into()],
            ..Default::default()
        };
        assert_eq!(coverage(&doc), (1, 1));
        doc.ocr.extend(["stamp".into(), "".into()]);
        assert_eq!(coverage(&doc), (3, 0));
        assert_eq!(coverage(&Pdf::default()), (0, 0));
    }
}
