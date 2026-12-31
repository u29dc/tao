use crate::{
    Hit, Link, Note, Pdf, Result, Stamp, arg, bad, check, flag,
    graph::{self, Graph},
    number,
    pages::{self, Pages},
    parse, pdf,
    resolve::Resolver,
    scan,
    store::{self, Frame, Header, Store},
    terms,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::Path,
    thread,
    time::Instant,
};

const MAX_EDIT: usize = 32;
const MAX_BODY: u64 = 64 << 20;

#[derive(Serialize, Deserialize)]
pub struct Change {
    pub stamp: Stamp,
    pub body: String,
    pub note: Note,
    pub hits: Vec<Hit>,
    pub out: Vec<u32>,
    base_counts: (usize, usize),
}
pub type Edits = BTreeMap<u32, Change>;
pub struct Snapshot {
    pub store: Store,
    pub paths: Vec<String>,
    pub stamps: Vec<Stamp>,
    pub edits: Edits,
}
pub fn is(path: &str, ext: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, x)| x.eq_ignore_ascii_case(ext))
}
pub fn control(root: &Path) -> Result<Option<Stamp>> {
    match scan::stamp(&root.join(".taoignore")) {
        Ok(s) => Ok(Some(s)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}
pub fn body(root: &Path, path: &str, expected: Stamp) -> Result<String> {
    let abs = root.join(path);
    let file = store::reader(&abs)?;
    let opened = file.metadata()?;
    let len = opened.len();
    check(scan::revision(opened)? == expected)?;
    check(len <= MAX_BODY && len == expected.0[0])?;
    let mut buf = String::with_capacity(len as usize);
    (&file).take(MAX_BODY + 1).read_to_string(&mut buf)?;
    check(scan::revision(file.metadata()?)? == expected)?;
    check(buf.len() as u64 == len && scan::stamp(&abs)? == expected)?;
    Ok(buf)
}
fn read_note(root: &Path, path: &str, stamp: Stamp) -> Result<(String, Note)> {
    let text = body(root, path, stamp)?;
    let note = if is(path, "canvas") {
        parse::canvas(&text).ok_or_else(bad)?
    } else {
        parse::parse(path, &text)
    };
    Ok((text, note))
}
pub fn issue(h: &Hit) -> bool {
    !matches!(&*h.status, "resolved" | "external")
}
fn resolve(resolver: &Resolver, id: u32, note: &Note) -> (Vec<Hit>, Vec<u32>) {
    let hits: Vec<_> = note
        .links
        .iter()
        .map(|link| resolver.resolve(id, link))
        .collect();
    let mut out: Vec<_> = hits.iter().filter_map(|h| h.to).collect();
    out.sort_unstable();
    out.dedup();
    (hits, out)
}
fn for_each<T: Send>(
    items: &mut [T],
    f: impl Fn(usize, &mut T) -> Result<()> + Sync,
) -> Result<()> {
    let count = items.len().div_ceil(10).max(1);
    thread::scope(|s| {
        let f = &f;
        let jobs: Vec<_> = items
            .chunks_mut(count)
            .enumerate()
            .map(|(chunk, items)| {
                s.spawn(move || {
                    for (j, item) in items.iter_mut().enumerate() {
                        f(chunk * count + j, item)?;
                    }
                    Ok::<_, std::io::Error>(())
                })
            })
            .collect();
        for j in jobs {
            j.join().map_err(|_| bad())??;
        }
        Ok(())
    })
}
pub type Symbols<T = Vec<String>> = (Vec<String>, T, (usize, usize));
pub type Evidence = (Vec<Link>, Vec<Hit>, String);
fn symbols(notes: &[Note], rows: &[(Vec<Hit>, Vec<u32>)]) -> Result<Frame> {
    let symbols: Vec<_> = notes
        .iter()
        .zip(rows)
        .map(|(n, (hits, _))| {
            (
                &n.aliases,
                &n.anchors,
                (hits.len(), hits.iter().filter(|h| issue(h)).count()),
            )
        })
        .collect();
    Frame::pack(&serde_json::to_vec(&symbols)?, 3)
}
fn evidence(notes: &[Note], rows: &[(Vec<Hit>, Vec<u32>)]) -> Result<Frame> {
    let entries = notes.iter().zip(rows).map(|(n, r)| (&n.links, &r.0, ""));
    Frame::sequence(entries, if notes.len() > 20000 { 1 } else { 5 })
}

impl Snapshot {
    pub fn open(root: &Path, path: &Path) -> Result<Self> {
        let store = Store::open(path, root)?;
        let (paths, mut stamps) = store.inventory()?;
        let mut edits = Edits::new();
        let delta = store::sibling(path, ".delta");
        if delta.try_exists()? {
            let mut buf = Vec::new();
            store::reader(&delta)?
                .take((8 << 20) + 1)
                .read_to_end(&mut buf)?;
            check(
                buf.len() > 12
                    && buf.len() <= 8 << 20
                    && &buf[..8] == b"TAODEL01"
                    && crc32fast::hash(&buf[12..]).to_le_bytes() == buf[8..12],
            )?;
            let bytes = zstd::bulk::decompress(&buf[12..], 32 << 20)?;
            let (gen_id, changes): (u128, Edits) = serde_json::from_slice(&bytes)?;
            if gen_id == store.head.generation {
                check(changes.len() <= MAX_EDIT)?;
                for (&id, e) in &changes {
                    check(
                        e.hits.len() == e.note.links.len()
                            && e.out.iter().all(|&d| (d as usize) < paths.len()),
                    )?;
                    *stamps.get_mut(id as usize).ok_or_else(bad)? = e.stamp;
                }
                edits = changes;
            }
        }
        Ok(Self {
            store,
            paths,
            stamps,
            edits,
        })
    }
    pub fn metadata(&self) -> Result<Vec<String>> {
        let mut rows: Vec<String> = serde_json::from_slice(&self.store.read(store::META)?)?;
        check(rows.len() == self.paths.len())?;
        for (&id, e) in &self.edits {
            rows[id as usize] = e.note.meta.clone();
        }
        Ok(rows)
    }
    pub fn graph(&self) -> Result<Graph> {
        Graph::read(
            &self.store.read(store::GRAPH)?,
            self.paths.len(),
            &self.edits,
        )
    }
    pub fn evidence(&self) -> Result<Vec<Evidence>> {
        let mut entries: Vec<Evidence> =
            serde_json::from_slice(&self.store.read(store::EVIDENCE)?)?;
        check(
            entries.len() == self.paths.len()
                && entries.iter().all(|(l, h, _)| {
                    l.len() == h.len()
                        && h.iter()
                            .all(|e| e.to.is_none_or(|d| (d as usize) < self.paths.len()))
                }),
        )?;
        for (&id, e) in &self.edits {
            entries[id as usize] = (e.note.links.clone(), e.hits.clone(), e.note.meta.clone());
        }
        Ok(entries)
    }
    fn patch(&mut self, root: &Path, path: &Path, changed: &[(u32, Stamp)]) -> Result<bool> {
        if self.edits.len()
            + changed
                .iter()
                .filter(|(id, _)| !self.edits.contains_key(id))
                .count()
            > MAX_EDIT
            || !changed.iter().all(|&(i, st)| {
                self.store.head.unreadable.binary_search(&i).is_err()
                    && is(&self.paths[i as usize], "md")
                    && st.0[0] > 0
                    && st.0[0] <= 512 << 10
            })
        {
            return Ok(false);
        }
        let symbols: Vec<Symbols> = serde_json::from_slice(&self.store.read(store::SYMBOLS)?)?;
        check(symbols.len() == self.paths.len())?;
        let mut updates = Vec::new();
        for &(id, stamp) in changed {
            let (body, note) = read_note(root, &self.paths[id as usize], stamp)?;
            let (aliases, anchors, base_counts) = &symbols[id as usize];
            // A changed name or anchor can invalidate any inbound reference. In
            // that case rebuild all rows, reusing only revision-matched PDF text.
            if &note.aliases != aliases || &note.anchors != anchors {
                return Ok(false);
            }
            updates.push((id, stamp, body, note, *base_counts));
        }
        let notes: Vec<_> = symbols
            .into_iter()
            .map(|(aliases, anchors, _)| Note {
                aliases,
                anchors,
                ..Default::default()
            })
            .collect();
        let resolver = Resolver::new(&self.paths, &notes);
        for (id, stamp, body, note, base_counts) in updates {
            let (hits, out) = resolve(&resolver, id, &note);
            self.edits.insert(
                id,
                Change {
                    base_counts,
                    stamp,
                    body,
                    note,
                    hits,
                    out,
                },
            );
        }
        let raw = serde_json::to_vec(&(self.store.head.generation, &self.edits))?;
        if raw.len() > 32 << 20 {
            return Ok(false);
        }
        let bytes = zstd::bulk::compress(&raw, 2)?;
        if bytes.len() + 12 > 8 << 20 {
            return Ok(false);
        }
        check(control(root)? == self.store.head.control)?;
        for &(i, expected) in changed {
            check(scan::stamp(&root.join(&self.paths[i as usize]))? == expected)?;
        }
        store::atomic(&store::sibling(path, ".delta"), |f| {
            f.write_all(b"TAODEL01")?;
            f.write_all(&crc32fast::hash(&bytes).to_le_bytes())?;
            f.write_all(&bytes)
        })?;
        Ok(true)
    }
}
/// A targeted refresh requires a caller that knows which path changed.
/// It never vouches for other files. A namespace change needs a full sweep.
pub fn refresh(root: &Path, path: &Path, relative: &str) -> Result<Value> {
    {
        let _guard = store::lock(path)?;
        let mut snapshot = Snapshot::open(root, path)?;
        if control(root)? == snapshot.store.head.control
            && let Ok(id) = snapshot
                .paths
                .binary_search_by(|p| p.as_str().cmp(relative))
            && let Ok(rev) = scan::stamp(&root.join(relative))
        {
            if rev == snapshot.stamps[id] {
                return Ok(json!({"mode":"event_unchanged"}));
            }
            if snapshot.patch(root, path, &[(id as u32, rev)])? {
                return Ok(json!({"mode":"event_delta"}));
            }
        }
    }
    build(root, path, &[])
}
fn documents(
    root: &Path,
    paths: &[String],
    stamps: &[Stamp],
    policy: &Policy,
    old: Option<&Snapshot>,
) -> Result<(Vec<Option<Pdf>>, usize)> {
    let mut pdfs = vec![None; paths.len()];
    if policy.pages == 0 {
        return Ok((pdfs, 0));
    }
    let mut prior = old.map(|s| Pages::open(&s.store)).transpose()?;
    let mut ids = Vec::new();
    let mut files = Vec::new();
    for (id, p) in paths.iter().enumerate() {
        if !is(p, "pdf") {
            continue;
        }
        if let (Some(s), Some(pages)) = (old, prior.as_mut())
            && let Ok(prev) = s.paths.binary_search(p)
            && s.stamps[prev] == stamps[id]
        {
            let cached = pages.get(prev)?;
            if !policy.retry
                || cached.as_ref().is_some_and(|d| {
                    let (attempted, remaining) = crate::reader::coverage(d);
                    let recognized = d.ocr.iter().filter(|p| !p.trim().is_empty()).count();
                    !d.truncated
                        && recognized >= attempted
                        && (remaining == 0
                            || d.ocr.len() >= policy.ocr
                            || !d
                                .text
                                .split_terminator('\x0c')
                                .take(policy.ocr)
                                .any(|p| p.trim().is_empty()))
                })
            {
                pdfs[id] = cached;
                continue;
            }
        }
        ids.push(id);
        files.push(root.join(p));
    }
    let rows = pdf::extract(&files, policy.mode == "quick", policy.pages, policy.ocr)?;
    check(rows.len() == ids.len())?;
    for (id, row) in ids.into_iter().zip(rows) {
        if !row.text.is_empty() || !row.ocr.is_empty() {
            pdfs[id] = Some(row);
        }
    }
    Ok((pdfs, files.len()))
}
struct Policy {
    pages: usize,
    ocr: usize,
    mode: String,
    local: bool,
    retry: bool,
}
impl Policy {
    fn new(args: &[String], old: Option<&Header>) -> Result<Self> {
        let mut pages = number(args, "--pdf-pages", old.map_or(0, |h| h.pdf_pages), 512)?;
        let mut ocr = number(
            args,
            "--ocr-pages",
            old.map_or(0, |h| h.ocr_pages.min(pages)),
            pages,
        )?;
        let wanted = arg(args, "--ocr-mode");
        if wanted == Some("off") {
            check(!flag(args, "--pdf-pages") && !flag(args, "--ocr-pages"))?;
            pages = 0;
            ocr = 0;
        }
        if pages == 0 && !flag(args, "--ocr-pages") {
            ocr = 0;
        }
        let local = pages > 0 && pdf::has_worker();
        let mode = wanted.unwrap_or(if ocr > 0 && old.is_some_and(|h| h.mode == "quick") {
            "quick"
        } else {
            "accurate"
        });
        check(
            ocr <= pages
                && matches!(mode, "off" | "accurate" | "quick")
                && (mode != "quick" || ocr > 0 && local),
        )?;
        Ok(Self {
            pages,
            ocr,
            local,
            mode: if pages == 0 {
                "off".into()
            } else {
                mode.into()
            },
            retry: flag(args, "--retry-failed"),
        })
    }
    fn same(&self, h: &Header) -> bool {
        self.mode == h.mode
            && self.local == h.local
            && self.pages == h.pdf_pages
            && self.ocr == h.ocr_pages
    }
}
fn report(h: &Header, bytes: u64, rebuilt: bool) -> Value {
    let failed = h.unreadable.len() + if h.pdf_pages > 0 { h.unprocessed } else { 0 };
    let issues = h.issues + failed + h.truncated + h.pdf_blank;
    json!({
        "files": h.files, "edges": h.edges, "mode": h.mode, "quick_ocr": h.mode == "quick",
        "processor": if h.local { "local" } else { "portable" },
        "snapshot": true, "rebuilt": rebuilt, "index_bytes": bytes,
        "stats": {
            "files": h.files, "files_total": h.files, "markdown": h.md, "markdown_files": h.md,
            "pdfs": h.pdfs, "pdf_page_limit": h.pdf_pages, "pdf_no_text": h.pdf_blank,
            "pdf_truncated": h.truncated, "unreadable": failed, "ocr_page_limit": h.ocr_pages,
            "ocr_indexed": h.ocr_indexed, "readable": h.readable, "truncated": h.truncated,
            "unprocessed": h.unprocessed, "edges": h.edges, "issues": issues,
            "mentions": h.mentions, "terms": h.terms, "postings": h.postings
        }
    })
}
pub fn status(s: &Snapshot) -> Result<Value> {
    let frames = s.store.sections();
    let mut v = report(
        &s.store.head,
        (16 + 12 * frames.len() + frames.iter().sum::<usize>()) as u64,
        false,
    );
    v["frames"] = json!(frames);
    v["edits"] = s.edits.len().into();
    if !s.edits.is_empty() {
        let edges = s.graph()?.edges();
        v["edges"] = edges.into();
        v["stats"]["edges"] = edges.into();
        let h = &s.store.head;
        let (mut n, mut miss) = (h.mentions, h.issues);
        for e in s.edits.values() {
            n = n.checked_sub(e.base_counts.0).ok_or_else(bad)? + e.hits.len();
            miss = miss.checked_sub(e.base_counts.1).ok_or_else(bad)?
                + e.hits.iter().filter(|h| issue(h)).count();
        }
        v["stats"]["issues"] = (miss
            + h.unreadable.len()
            + h.pdf_issues
                .iter()
                .map(|(_, b)| b.count_ones() as usize)
                .sum::<usize>())
        .into();
        v["stats"]["mentions"] = n.into();
        v["stats"]["terms"] = Value::Null;
        v["stats"]["postings"] = Value::Null;
    }
    Ok(v)
}
pub fn build(root: &Path, path: &Path, args: &[String]) -> Result<Value> {
    let start = Instant::now();
    let force = flag(args, "--force");
    if flag(args, "--dry-run") {
        let prev = path
            .try_exists()?
            .then(|| Store::open(path, root))
            .transpose()?;
        let _ = Policy::new(args, prev.as_ref().map(|s| &s.head))?;
        let (paths, _) = scan::scan(root)?;
        return Ok(json!({"files_total":paths.len(),"dry_run":true,"rebuilt":false}));
    }
    let watched = std::env::var("TAO_WATCHED").as_deref() == Ok("1");
    let _lock = store::lock(path)?;
    check(path.try_exists()? || !store::sibling(path, ".delta").try_exists()?)?;
    let stamp = control(root)?;
    let (old, (paths, stamps)) = thread::scope(|s| -> Result<_> {
        let load = s.spawn(|| {
            path.try_exists()?
                .then(|| Snapshot::open(root, path))
                .transpose()
        });
        let scan = scan::scan(root)?;
        Ok((load.join().map_err(|_| bad())??, scan))
    })?;
    let policy = Policy::new(args, old.as_ref().map(|s| &s.store.head))?;
    let mode = policy.mode.as_str();
    let scan_ms = start.elapsed().as_secs_f64() * 1000.;
    let mut old = old.filter(|s| !force && policy.same(&s.store.head));
    if watched && let Some(s) = &old {
        for (i, p) in paths.iter().enumerate() {
            if stamps[i].0[0] == 0
                && let Ok(id) = s.paths.binary_search(p)
            {
                check(s.stamps[id].0[0] == 0)?;
            }
        }
    }
    if !policy.retry
        && let Some(s) = &mut old
        && s.paths == paths
        && s.store.head.control == stamp
    {
        let changed: Vec<_> = stamps
            .iter()
            .enumerate()
            .filter_map(|(i, st)| (*st != s.stamps[i]).then_some((i as u32, *st)))
            .collect();
        let changed_any = !changed.is_empty();
        if !changed_any || s.patch(root, path, &changed)? {
            check(control(root)? == stamp)?;
            let mut report = status(s)?;
            report["rebuilt"] = changed_any.into();
            report["changed"] = changed.len().into();
            report["mode"] = if changed_any { "delta" } else { "unchanged" }.into();
            report["scan_ms"] = scan_ms.into();
            return Ok(report);
        }
    }
    let n = paths.len();
    check(n <= 2_000_000)?;
    let mut pairs = vec![(String::new(), Note::default()); n];
    let unreadable = std::sync::Mutex::new(Vec::new());
    let read = Instant::now();
    let (pdfs, extracted) = thread::scope(|scope| -> Result<_> {
        let pdf_job = scope.spawn(|| documents(root, &paths, &stamps, &policy, old.as_ref()));
        for_each(&mut pairs, |i, pair| {
            if ["md", "base", "canvas", "txt"]
                .iter()
                .any(|ext| is(&paths[i], ext))
            {
                match read_note(root, &paths[i], stamps[i]) {
                    Ok(v) => *pair = v,
                    Err(e) => {
                        if watched
                            || old.as_ref().is_some_and(|s| {
                                s.paths.binary_search(&paths[i]).is_ok_and(|id| {
                                    s.store.head.unreadable.binary_search(&(id as u32)).is_err()
                                })
                            })
                        {
                            return Err(e);
                        }
                        unreadable.lock().map_err(|_| bad())?.push(i as u32);
                    }
                }
            }
            Ok(())
        })?;
        pdf_job.join().map_err(|_| bad())?
    })?;
    let read_ms = read.elapsed().as_secs_f64() * 1000.;
    let (bodies, mut notes): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
    let mut h = Header {
        root: root.to_str().ok_or_else(bad)?.into(),
        mode: mode.into(),
        pdf_pages: policy.pages,
        ocr_pages: policy.ocr,
        local: policy.local,
        unreadable: unreadable.into_inner().map_err(|_| bad())?,
        files: n,
        control: stamp,
        ..Default::default()
    };
    h.unreadable.sort_unstable();
    for (i, p) in paths.iter().enumerate() {
        if is(p, "md") {
            h.md += 1;
        }
        if !is(p, "pdf") {
            continue;
        }
        h.pdfs += 1;
        let Some(doc) = &pdfs[i] else {
            if policy.pages > 0 {
                if watched
                    && let Some(s) = &old
                    && let Ok(prev) = s.paths.binary_search(p)
                {
                    check(
                        s.store
                            .head
                            .pdf_issues
                            .iter()
                            .any(|&(id, b)| id as usize == prev && b & 1 != 0),
                    )?;
                }
                h.pdf_issues.push((i as u32, 1));
            }
            h.unprocessed += 1;
            continue;
        };
        let blank = doc.text.trim().is_empty();
        h.pdf_blank += usize::from(blank);
        h.ocr_indexed += usize::from(doc.ocr.iter().any(|x| !x.trim().is_empty()));
        let code = 2 * u8::from(blank) + 4 * u8::from(doc.truncated);
        if code > 0 {
            h.pdf_issues.push((i as u32, code));
        }
        h.readable += usize::from(
            !doc.text.trim().is_empty() || doc.ocr.iter().any(|s| !s.trim().is_empty()),
        );
        h.truncated += usize::from(doc.truncated);
        notes[i].links = doc
            .links
            .iter()
            .map(|s| {
                let (t, f) = s.split_once('#').unwrap_or((s, ""));
                Link {
                    target: t.into(),
                    fragment: f.into(),
                    ..Default::default()
                }
            })
            .collect();
    }
    let mut frames = thread::scope(|scope| -> Result<_> {
        let compression = scope.spawn(|| pages::pack(&pdfs));
        let terms = scope.spawn(|| -> Result<_> {
            let raw = terms::build(&paths, &bodies, &pdfs);
            Ok((terms::counts(&raw)?, Frame::pack(&terms::pack(&raw)?, 1)?))
        });
        let inventory = scope.spawn(|| store::names(&paths, &stamps));

        let meta = scope.spawn(|| Frame::sequence(notes.iter().map(|n| &n.meta), 5));
        let resolver = Resolver::new(&paths, &notes);
        let mut rows = vec![(Vec::new(), Vec::new()); n];
        for_each(&mut rows, |i, r| {
            *r = resolve(&resolver, i as u32, &notes[i]);
            Ok(())
        })?;
        drop(resolver);
        let mut edges = Vec::with_capacity(n);
        for (hits, out) in &mut rows {
            h.edges += out.len();
            h.mentions += hits.len();
            h.issues += hits.iter().filter(|h| issue(h)).count();
            edges.push(std::mem::take(out));
        }
        let graph = scope.spawn(move || graph::pack(&edges));
        let symbols = symbols(&notes, &rows)?;
        let proof = evidence(&notes, &rows)?;
        let ((t, p), dictionary) = terms.join().map_err(|_| bad())??;
        h.terms = t;
        h.postings = p;
        let mut frames = vec![
            Frame::default(),
            inventory.join().map_err(|_| bad())??,
            graph.join().map_err(|_| bad())??,
            symbols,
            dictionary,
            proof,
            meta.join().map_err(|_| bad())??,
        ];
        frames.extend(compression.join().map_err(|_| bad())??);
        Ok(frames)
    })?;
    check(control(root)? == stamp)?;
    {
        let (after, now) = scan::scan(root)?;
        check(after == paths && now == stamps)?;
    }
    h.generation = store::generation(&h, &frames)?;
    frames[0] = Frame::pack(&serde_json::to_vec(&h)?, 1)?;
    store::commit(path, &frames)?;
    let delta = store::sibling(path, ".delta");
    // A previous, validated overlay carries its own generation. It can be
    // discarded after publication without making a reader observe a partial file.
    if delta.try_exists()? {
        std::fs::remove_file(delta)?;
    }
    let mut out = report(&h, path.metadata()?.len(), true);
    out["extracted"] = extracted.into();
    out["scan_ms"] = scan_ms.into();
    out["input_ms"] = read_ms.into();
    out["total_ms"] = (start.elapsed().as_secs_f64() * 1000.).into();
    Ok(out)
}
