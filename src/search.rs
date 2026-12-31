//! Query the immutable term index, remove superseded hits, then rank the
//! pending Markdown replacements alongside the surviving documents. Scope
//! and extension always apply before pagination, including to context paths.
use crate::{
    Pdf, Result, arg, bad, check, flag,
    index::{self, Snapshot},
    number,
    pages::Pages,
    reader, scan, store, terms,
};
use serde_json::{Value, json};
use std::path::Path;

fn allowed(path: &str, scope: &str, ext: &str) -> bool {
    reader::in_scope(path, scope) && reader::extension_matches(path, ext)
}

pub fn ranked(
    s: &Snapshot,
    dictionary: &mut Option<Vec<u8>>,
    query: &str,
    scope: &str,
    ext: &str,
    limit: usize,
) -> Result<Vec<usize>> {
    check(!query.is_empty())?;
    // A CLI request needs just the blocks intersecting its query. A second
    // request in serve amortises full decoding for the rest of that session.
    let once = dictionary.is_none();
    if once {
        *dictionary = Some(s.store.read(store::TERMS)?);
    }
    let buf = dictionary.as_mut().ok_or_else(bad)?;
    let selected;
    let raw = if terms::sharded(buf) && once {
        selected = terms::select(buf, Some(query))?;
        &selected
    } else {
        if terms::sharded(buf) {
            *buf = terms::unpack(buf)?;
        }
        &*buf
    };
    check(terms::documents(raw)? == s.paths.len())?;
    let mut hits = if scope.is_empty() && ext.is_empty() && s.edits.is_empty() {
        terms::search(raw, query, limit)?
    } else {
        terms::filtered(raw, query, limit, &|i| {
            !s.edits.contains_key(&i) && allowed(&s.paths[i as usize], scope, ext)
        })?
    };
    if !s.edits.is_empty() {
        for (&id, edit) in &s.edits {
            let path = s.paths.get(id as usize).ok_or_else(bad)?;
            if allowed(path, scope, ext)
                && let Some(score) = terms::score(path, &edit.body, query)
            {
                hits.push((id, score));
            }
        }
        hits.sort_unstable_by_key(|&(id, score)| (std::cmp::Reverse(score), id));
    }
    Ok(hits
        .into_iter()
        .take(limit)
        .map(|(id, _)| id as usize)
        .collect())
}

// OCR is per physical page. A supplementary recognition layer follows the
// native layer on that page. Never let OCR-internal form feeds renumber it.
fn layers(doc: Pdf) -> String {
    if doc.ocr.is_empty() {
        return doc.text;
    }
    let mut out = String::with_capacity(doc.text.len());
    for (i, native) in doc.text.split('\x0c').enumerate() {
        if i > 0 {
            out.push('\x0c');
        }
        if let Some(ocr) = doc.ocr.get(i) {
            if native.trim().is_empty() {
                out.push_str(&ocr.replace('\x0c', "\n"));
            } else {
                out.push_str(native);
                if !ocr.trim().is_empty() {
                    out.push('\n');
                    out.push_str(&ocr.replace('\x0c', "\n"));
                }
            }
        } else {
            out.push_str(native);
        }
    }
    out
}

fn preview(s: &Snapshot, id: usize, query: &str, pdf: Option<Pdf>, out: &mut Value) -> Result<()> {
    let root = Path::new(&s.store.head.root);
    let path = &s.paths[id];
    if scan::revision(store::reader(&root.join(path))?.metadata()?)? != s.stamps[id] {
        out["index_current"] = false.into();
        return Ok(());
    }
    let is_pdf = pdf.is_some();
    let text = if let Some(doc) = pdf {
        layers(doc)
    } else if reader::plain(path) {
        index::body(root, path, s.stamps[id])?
    } else {
        return Ok(());
    };
    if let Some(hit) = terms::preview_at(&text, query)? {
        let from = text.floor_char_boundary(hit.saturating_sub(80));
        let to = text.floor_char_boundary((hit + 160).min(text.len()));
        let (loc, sep) = if is_pdf { ("page", 12) } else { ("line", 10) };
        out[loc] = (text.as_bytes()[..hit].iter().filter(|&&b| b == sep).count() + 1).into();
        out["snippet"] = Value::from(&text[from..to]);
    }
    Ok(())
}

pub fn run(s: &Snapshot, dictionary: &mut Option<Vec<u8>>, args: &[String]) -> Result<Value> {
    let position = args
        .get(1)
        .filter(|a| !a.starts_with("--"))
        .map(String::as_str);
    let named = arg(args, "--query");
    let exact = arg(args, "--path");
    let q = position.or(named).unwrap_or("");
    let snippets = flag(args, "--snippets");
    let context = flag(args, "--context");
    check(!flag(args, "--no-pii") || (!snippets && !flag(args, "--include-pii")))?;
    let kind = arg(args, "--kind").unwrap_or("all");
    let scope = arg(args, "--scope").unwrap_or("");
    let supplied = arg(args, "--ext");
    let mut ext = supplied.unwrap_or("");
    ext = ext.strip_prefix('.').unwrap_or(ext);
    if kind == "docs" {
        check(supplied.is_none() || ext.eq_ignore_ascii_case("md"))?;
        ext = "md";
    }
    let offset = number(args, "--offset", 0, 100_000_000)?;
    let limit = number(args, "--limit", 100, 10_000)?;
    let depth = number(args, "--depth", 1, 16)?;
    let ids = if let Some(path) = exact {
        let id = reader::find_id(&s.paths, path)?;
        if allowed(&s.paths[id], scope, ext) {
            vec![id]
        } else {
            vec![]
        }
    } else {
        ranked(s, dictionary, q, scope, ext, offset + limit + 1)?
    };
    let graph = (context && ids.len() > offset && limit > 0)
        .then(|| s.graph())
        .transpose()?;
    let mut pages = None;
    let mut items = vec![];
    let truncated = ids.len() > offset + limit;
    for id in ids.into_iter().skip(offset).take(limit) {
        let path = &s.paths[id];
        let mut out = json!({"path":path});
        let mut pdf = None;
        if index::is(path, "pdf") && (snippets || s.store.head.ocr_pages > 0) {
            if pages.is_none() {
                pages = Some(Pages::open(&s.store)?);
            }
            let pages = pages.as_mut().ok_or_else(bad)?;
            let recognized = if snippets {
                pdf = pages.get(id)?;
                pdf.as_ref().is_some_and(|doc| !doc.ocr.is_empty())
            } else {
                pages.has_ocr(id)?
            };
            if recognized {
                out["ocr_unverified"] = true.into();
                if s.store.head.mode == "quick" {
                    out["quick_ocr"] = true.into();
                }
            }
        }
        if snippets && preview(s, id, q, pdf, &mut out).is_err() {
            out["preview_unavailable"] = true.into();
        }
        if let Some(g) = &graph {
            let mut nearby = vec![];
            for (neighbor, _, _) in g.walk(id, "all", depth, 13)? {
                let p = &s.paths[neighbor];
                if neighbor != id && allowed(p, scope, ext) {
                    nearby.push(p);
                }
            }
            out["context"] = json!(nearby);
        }
        items.push(out);
    }
    Ok(json!({"items":items,"truncated":truncated}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aligned_ocr_and_original_offsets() {
        let doc = Pdf {
            text: "42\x0c\x0c".into(),
            ocr: vec!["Lighthouse".into(), "İstanbul\x0cCloud".into()],
            ..Pdf::default()
        };
        let text = layers(doc);
        assert_eq!(text, "42\nLighthouse\x0cİstanbul\nCloud\x0c");
        assert_eq!(terms::preview_at(&text, "light*").unwrap(), Some(3));
        assert_eq!(
            terms::preview_at(&text, "missing OR cloud").unwrap(),
            text.find("Cloud")
        );
        assert_eq!(
            terms::preview_at("🍏\nCafé report", "re*").unwrap(),
            Some(11)
        );
        assert_eq!(terms::preview_at("🍏\nCafé report", "re").unwrap(), None);
        assert_eq!(
            terms::preview_at("or\nOrange", "grape OR orange").unwrap(),
            Some(3)
        );
    }
    #[test]
    fn scope_and_extension_boundaries() {
        assert!(allowed("n/next.MD", "n", "md"));
        assert!(allowed("n/next.MD", "n/", "mD"));
        assert!(!allowed("n2/next.MD", "n", "md"));
        assert!(!allowed("n/xyzmd", "n", "md"));
        assert!(allowed("n/next.MD.zip", "n", "md.zip"));
    }
}
