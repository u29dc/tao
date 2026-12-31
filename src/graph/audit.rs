//! Report complete-graph properties first. Filter paths only after traversal
//! so links crossing an audit boundary still count.
use super::{
    Graph,
    query::{Page, Window},
};
use crate::{
    Result, arg, bad, check, flag,
    index::{self, Snapshot},
    pages::Pages,
    reader,
};
use serde_json::{Value, json};

const KINDS: [&str; 7] = [
    "missing",
    "ambiguous",
    "bad_anchor",
    "pdf_reference",
    "needs_ocr",
    "partial_pdf",
    "unreadable",
];

pub(super) fn link_issue(status: &str) -> bool {
    matches!(status, "unresolved" | "ambiguous" | "bad_anchor")
}

struct Audit<'a> {
    w: Window<'a>,
    only: &'a str,
}

impl Audit<'_> {
    fn accepts(&self, id: usize) -> bool {
        self.w.includes(id)
            && (self.only == "all" || index::is(&self.w.paths[id], "md") == (self.only == "notes"))
    }

    fn nodes(&self, g: &Graph, kind: &str, from: Option<&str>) -> Result<Value> {
        let mut page = Page::default();
        let mut seen = Vec::new();
        if kind == "unreachable" {
            let seed = self.w.id(from.ok_or_else(bad)?)?;
            seen.resize(g.len(), false);
            for (id, _, _) in g.walk(seed, "outgoing", g.len(), g.len())? {
                seen[id] = true;
            }
        }
        for (id, path) in self.w.paths.iter().enumerate() {
            let incoming = g.incoming[id].iter().any(|&v| v as usize != id);
            let outgoing = g.out[id].iter().any(|&v| v as usize != id);
            let matches = match kind {
                "unreachable" => !seen[id],
                "deadends" => incoming && !outgoing,
                "no_incoming" | "inbound-scope" => !incoming,
                "floating" | "orphans" => !incoming && !outgoing,
                _ => return Err(bad()),
            };
            if matches && self.accepts(id) && page.take(&self.w) {
                page.items.push(json!({"path":path}));
            }
        }
        Ok(page.value())
    }

    fn components(&self, g: &Graph, kind: &str) -> Result<Value> {
        let groups = g.groups(kind == "scc")?;
        let largest = groups.iter().map(Vec::len).max().unwrap_or(0);
        let main = groups.iter().position(|g| g.len() == largest);
        let health = kind == "health";
        let (mut components, mut detached) = (Page::default(), Page::default());
        let (mut files, mut notes) = (0, 0);
        for (i, grp) in groups.iter().enumerate() {
            let mut sample = Vec::new();
            let is_main = Some(i) == main;
            let size = grp.len();
            let start = files;
            for &id in grp {
                if !self.accepts(id) {
                    continue;
                }
                let p = &self.w.paths[id];
                files += 1;
                notes += usize::from(index::is(p, "md"));
                if sample.len() < if health { 1 } else { 10 } {
                    sample.push(p);
                }
                if !is_main && (health || kind == "disconnected") && detached.take(&self.w) {
                    detached.items.push(json!({"path":p,"component_size":size}));
                }
            }
            if files != start && components.take(&self.w) {
                let row = if health {
                    json!({"size":size,"sample":sample,"matched":files-start,"main":is_main})
                } else {
                    json!({"size":size,"sample":sample})
                };
                components.items.push(row);
            }
        }
        if kind == "disconnected" {
            return Ok(detached.value());
        }
        if !health {
            return Ok(components.value());
        }
        let mut out = json!({
            "scope":self.w.scope,"only":self.only,"offset":self.w.offset,"limit":self.w.limit,
            "files":files,"notes":notes,"attachments":files-notes,"largest_component":largest
        });
        out["components"] = components.value();
        out["disconnected"] = detached.value();
        Ok(out)
    }

    fn cuts(&self, g: &Graph, kind: &str) -> Result<Value> {
        let cuts = g.cuts()?;
        let mut page = Page::default();
        if kind == "bridges" {
            for (a, b) in cuts.bridges {
                if (self.w.includes(a) || self.w.includes(b)) && page.take(&self.w) {
                    page.items
                        .push(json!({"from":self.w.paths[a],"to":self.w.paths[b]}));
                }
            }
        } else {
            for (id, is_point) in cuts.points.into_iter().enumerate() {
                if is_point && self.w.includes(id) && page.take(&self.w) {
                    page.items.push(json!({"path":self.w.paths[id]}));
                }
            }
        }
        Ok(page.value())
    }

    fn pdfs(&self, s: &Snapshot, kind: &str) -> Result<Value> {
        let mut pages = Pages::open(&s.store)?;
        let mut page = Page::default();
        for (id, p) in self.w.paths.iter().enumerate() {
            if !index::is(p, "pdf") || !self.accepts(id) {
                continue;
            }
            let (reason, n, scanned) = if let Some(doc) = pages.get(id)? {
                let (attempted, remaining) = reader::coverage(&doc);
                let reason = if kind == "ocr_partial" {
                    if remaining == 0 {
                        continue;
                    }
                    "remaining_pages"
                } else {
                    if !doc.text.trim().is_empty() || doc.ocr.iter().any(|x| !x.trim().is_empty()) {
                        continue;
                    }
                    if attempted == 0 {
                        "no_native_text"
                    } else {
                        "no_text_detected"
                    }
                };
                (
                    reason,
                    doc.text.bytes().filter(|&b| b == 12).count(),
                    attempted,
                )
            } else {
                if kind == "ocr_partial" {
                    continue;
                }
                (
                    if s.store.head.pdf_pages == 0 {
                        "not_indexed"
                    } else {
                        "unreadable"
                    },
                    0,
                    0,
                )
            };
            if page.take(&self.w) {
                page.items.push(json!({"path":p,"status":reason,"pages_in_window":n,"ocr_pages_attempted":scanned}));
            }
        }
        Ok(page.value())
    }

    // File issues precede link issues. Keep occurrences (including duplicates)
    // in source order and allocate the JSON rows only within requested windows.
    fn issues(&self, s: &Snapshot, g: &Graph, kind: &str, out: &mut Value) -> Result<()> {
        let all = matches!(kind, "health" | "issues" | "");
        let mut pages: [Page; 7] = Default::default();
        let emit = |status: &str, pages: &mut [Page; 7]| -> Result<Option<usize>> {
            let key = if status == "unresolved" {
                "missing"
            } else {
                status
            };
            if !all && kind != key && !(kind == "unresolved" && link_issue(status)) {
                return Ok(None);
            }
            let slot = if kind == "health" {
                KINDS.iter().position(|&k| k == key).ok_or_else(bad)?
            } else {
                0
            };
            let page = &mut pages[slot];
            Ok(page.take(&self.w).then_some(slot))
        };
        if all || KINDS[4..].contains(&kind) {
            let h = &s.store.head;
            let mut failed = h.pdf_issues.clone();
            failed.extend(h.unreadable.iter().copied().map(|id| (id, 1)));
            failed.sort_unstable();
            for (id, bits) in failed {
                let id = id as usize;
                let path = self.w.paths.get(id).ok_or_else(bad)?;
                check((1..=7).contains(&bits))?;
                if !self.accepts(id) || s.edits.contains_key(&(id as u32)) {
                    continue;
                }
                for (mask, status) in [(1, "unreadable"), (2, "needs_ocr"), (4, "partial_pdf")] {
                    if bits & mask != 0
                        && let Some(slot) = emit(status, &mut pages)?
                    {
                        pages[slot].items.push(json!({"path":path,"status":status}));
                    }
                }
            }
        }
        if all || kind == "unresolved" || KINDS[..4].contains(&kind) {
            for (id, (links, hits, _)) in g.proof(s)?.iter().enumerate() {
                if !self.accepts(id) {
                    continue;
                }
                for (l, h) in links.iter().zip(hits) {
                    if index::issue(h)
                        && let Some(slot) = emit(&h.status, &mut pages)?
                    {
                        pages[slot].items.push(self.w.evidence(id, l, h)?);
                    }
                }
            }
        }
        if kind == "health" {
            for (key, page) in KINDS.into_iter().zip(pages) {
                out[key] = page.value();
            }
        } else {
            *out = std::mem::take(&mut pages[0]).value();
        }
        Ok(())
    }
}

pub(super) fn run(s: &Snapshot, g: &Graph, args: &[String], w: Window<'_>) -> Result<Value> {
    let kind = match arg(args, "--kind").unwrap_or("") {
        "broken-anchors" => "bad_anchor",
        x => x,
    };
    let from = arg(args, "--from");
    check(from.is_none() || matches!(kind, "unreachable" | "health"))?;
    let all = flag(args, "--include-non-md");
    let only = arg(args, "--only");
    check(
        only.is_none()
            || (!all
                && !matches!(
                    kind,
                    "bridges" | "articulation" | "missing_text" | "ocr_partial"
                )),
    )?;
    let notes = matches!(
        kind,
        "orphans" | "deadends" | "inbound-scope" | "no_incoming"
    );
    let only = only.unwrap_or(if notes && !all { "notes" } else { "all" });
    check(matches!(only, "notes" | "all" | "attachments"))?;
    let audit = Audit { w, only };
    match kind {
        "health" => {
            let mut out = audit.components(g, kind)?;
            for key in ["floating", "no_incoming", "deadends"] {
                out[key] = audit.nodes(g, key, None)?;
            }
            audit.issues(s, g, kind, &mut out)?;
            if let Some(root) = from {
                out["from"] = root.into();
                out["unreachable"] = audit.nodes(g, "unreachable", from)?;
            }
            Ok(out)
        }
        "scc" | "components" | "disconnected" => audit.components(g, kind),
        "unreachable" | "orphans" | "floating" | "deadends" | "inbound-scope" | "no_incoming" => {
            audit.nodes(g, kind, from)
        }
        "articulation" | "bridges" => audit.cuts(g, kind),
        "missing_text" | "ocr_partial" => audit.pdfs(s, kind),
        "" | "issues" | "unresolved" | "missing" | "bad_anchor" | "ambiguous" | "pdf_reference"
        | "needs_ocr" | "partial_pdf" | "unreadable" => {
            let mut out = Value::Null;
            audit.issues(s, g, kind, &mut out)?;
            Ok(out)
        }
        _ => Err(bad()),
    }
}
