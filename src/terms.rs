//! A sparse directory over sorted terms. Each 16-row block starts at an
//! absolute byte offset and contains (UTF-8 key, packed postings) pairs.
//! The first hit stores a document ID, later hits store positive gaps.
//! Directory probes and row decodes borrow the snapshot without copying.
use std::collections::HashMap;
use std::io::{Error, ErrorKind, Result};

mod shards;
pub use shards::{pack, select, sharded, unpack};

const BLOCK: usize = 16;
const MAGIC: &[u8; 4] = b"TRM1";
const HEADER: usize = 12;

fn invalid() -> Error {
    ErrorKind::InvalidData.into()
}

// Match Blood's simple Unicode lowercase. Full string folding changes
// token identities for dotted capital I and context-dependent Greek sigma.
fn lower(text: &str) -> String {
    if text.is_ascii() {
        return text.to_ascii_lowercase();
    }
    let mut out = String::with_capacity(text.len());
    out.extend(text.chars().map(|c| {
        if c.is_ascii() {
            c.to_ascii_lowercase()
        } else {
            c.to_lowercase().next().unwrap_or(c)
        }
    }));
    out
}

// Track the unconsumed suffix for the explicit prefix operator. Combining
// accents attach to the previous word and are never tokens on their own.
fn words(text: &str) -> impl Iterator<Item = (&str, bool)> {
    positions(text).map(|(_, token, star)| (token, star))
}

fn positions(mut text: &str) -> impl Iterator<Item = (usize, &str, bool)> {
    let len = text.len();
    std::iter::from_fn(move || {
        let mut start = None;
        for (i, c) in text.char_indices() {
            if c.is_alphanumeric() {
                start.get_or_insert(i);
            } else if let Some(begin) = start
                && !('\u{300}'..='\u{36f}').contains(&c)
            {
                let index = len - text.len() + begin;
                let token = &text[begin..i];
                text = &text[i + c.len_utf8()..];
                return Some((index, token, c == '*'));
            }
        }
        let last = std::mem::take(&mut text);
        start.map(|i| (len - last.len() + i, &last[i..], false))
    })
}

fn put(out: &mut Vec<u8>, mut n: usize) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn number(bytes: &mut &[u8]) -> Result<usize> {
    let mut n = 0;
    for shift in (0..usize::BITS).step_by(7) {
        let b = bytes.split_off_first().ok_or_else(invalid)?;
        let value = usize::from(b & 127);
        if value > usize::MAX >> shift || (shift != 0 && *b == 0) {
            return Err(invalid());
        }
        n |= value << shift;
        if *b < 128 {
            return Ok(n);
        }
    }
    Err(invalid())
}

#[derive(Default)]
struct Postings {
    last: u32,
    gap: u32,
    rank: u8,
    encoded: Vec<u8>,
}

impl Postings {
    // Hold the most recent hit inline. Repeated terms update only its rank.
    fn record(&mut self, id: u32, rank: u8) {
        if self.rank == 0 || self.last != id {
            if self.rank != 0 {
                self.flush();
            }
            self.gap = id - self.last;
            self.last = id;
            self.rank = rank;
        } else if self.rank < rank {
            self.rank = rank;
        } else if rank == 1 && self.rank < 7 {
            self.rank += 1;
        }
    }

    // Body frequencies saturate at 7. Directory matches use 8, filenames 16
    // (encoded as 0). Small gaps fit in the same byte as the rank.
    fn flush(&mut self) {
        let tag = self.rank & 15;
        match self.gap {
            0..16 => self.encoded.push(tag << 4 | self.gap as u8),
            16..2048 => {
                self.encoded.push(144 + (tag << 3) + (self.gap >> 8) as u8);
                self.encoded.push(self.gap as u8);
            }
            gap => {
                self.encoded.push(216 + tag);
                put(&mut self.encoded, gap as usize);
            }
        }
    }
}

type Dictionary = HashMap<String, Postings>;

fn ingest(dict: &mut Dictionary, id: u32, path: &str, body: &str, pdf: Option<&crate::Pdf>) {
    let mut add = |text: &str, rank| {
        if text.is_empty() {
            return;
        }
        for (word, _) in words(&lower(text)) {
            if let Some(p) = dict.get_mut(word) {
                p.record(id, rank);
            } else {
                let mut p = Postings::default();
                p.record(id, rank);
                dict.insert(word.to_owned(), p);
            }
        }
    };
    let (folder, name) = path.rsplit_once('/').unwrap_or(("", path));
    add(folder, 8);
    add(name, 16);
    if let Some(doc) = pdf {
        add(&doc.text, 1);
        for page in &doc.ocr {
            add(page, 1);
        }
    } else {
        add(body, 1);
    }
}

pub fn build(paths: &[String], bodies: &[String], pdfs: &[Option<crate::Pdf>]) -> Vec<u8> {
    let mut dict = Dictionary::with_capacity(paths.len());
    for (id, path) in paths.iter().enumerate() {
        ingest(&mut dict, id as u32, path, &bodies[id], pdfs[id].as_ref());
    }
    let mut rows: Vec<_> = dict.iter_mut().collect();
    rows.sort_unstable_by_key(|row| row.0);
    let base = HEADER + (rows.len().div_ceil(BLOCK) + 1) * 8;
    let mut out = Vec::with_capacity(base + rows.len() * 32);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(paths.len() as u32).to_le_bytes());
    out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    out.resize(base, 0);
    let mut slot = HEADER;
    for (i, (term, p)) in rows.into_iter().enumerate() {
        if i % BLOCK == 0 {
            let offset = out.len() as u64;
            out[slot..slot + 8].copy_from_slice(&offset.to_le_bytes());
            slot += 8;
        }
        p.flush();
        put(&mut out, term.len());
        out.extend_from_slice(term.as_bytes());
        put(&mut out, p.encoded.len());
        out.extend_from_slice(&p.encoded);
    }
    let end = out.len() as u64;
    out[slot..slot + 8].copy_from_slice(&end.to_le_bytes());
    out
}

fn field<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = number(bytes)?;
    if len == 0 {
        return Err(invalid());
    }
    bytes.split_off(..len).ok_or_else(invalid)
}

fn hits(mut bytes: &[u8], docs: u32, mut visit: impl FnMut(u32, u32)) -> Result<()> {
    let mut id = 0_u32;
    let mut first = true;
    while let Some(&tag) = bytes.split_off_first() {
        let (rank, gap) = match tag {
            0..144 => (tag >> 4, u32::from(tag & 15)),
            144..216 => {
                let low = *bytes.split_off_first().ok_or_else(invalid)?;
                let gap = (u32::from(tag & 7) << 8) | u32::from(low);
                if gap < 16 {
                    return Err(invalid());
                }
                ((tag - 144) >> 3, gap)
            }
            216..=224 => {
                let gap = u32::try_from(number(&mut bytes)?).map_err(|_| invalid())?;
                if gap < 2048 {
                    return Err(invalid());
                }
                (tag - 216, gap)
            }
            _ => return Err(invalid()),
        };
        if (!first && gap == 0) || gap >= docs - id {
            return Err(invalid());
        }
        first = false;
        id += gap;
        visit(id, if rank == 0 { 16 } else { u32::from(rank) });
    }
    Ok(())
}

struct Table<'a> {
    bytes: &'a [u8],
    docs: u32,
    terms: usize,
    blocks: usize,
}

impl<'a> Table<'a> {
    fn open(bytes: &'a [u8]) -> Result<Self> {
        if !bytes.starts_with(MAGIC) {
            return Err(invalid());
        }
        let table = Self::directory(bytes)?;
        if table.offset(table.blocks)? != bytes.len() {
            return Err(invalid());
        }
        Ok(table)
    }
    fn directory(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < HEADER {
            return Err(invalid());
        }
        let docs = u32::from_le_bytes(bytes[4..8].try_into().map_err(|_| invalid())?);
        let terms = u32::from_le_bytes(bytes[8..12].try_into().map_err(|_| invalid())?) as usize;
        // The inventory caps documents at one million. Never allocate
        // unbounded search scratch space from a hostile header.
        if docs > 1_000_000 {
            return Err(invalid());
        }
        let blocks = terms.div_ceil(BLOCK);
        let table = Self {
            bytes,
            docs,
            terms,
            blocks,
        };
        let start = HEADER + 8 * (blocks + 1);
        if start > bytes.len() || table.offset(0)? != start {
            return Err(invalid());
        }
        Ok(table)
    }

    fn offset(&self, block: usize) -> Result<usize> {
        let i = HEADER + block * 8;
        let word = u64::from_le_bytes(
            self.bytes
                .get(i..i + 8)
                .ok_or_else(invalid)?
                .try_into()
                .map_err(|_| invalid())?,
        );
        usize::try_from(word).map_err(|_| invalid())
    }

    fn block(&self, i: usize) -> Result<&'a [u8]> {
        let begin = self.offset(i)?;
        let end = self.offset(i + 1)?;
        if begin < HEADER + 8 * (self.blocks + 1) || begin >= end {
            return Err(invalid());
        }
        self.bytes.get(begin..end).ok_or_else(invalid)
    }

    fn lookup(&self, word: &str, prefix: bool, mut visit: impl FnMut(u32, u32)) -> Result<()> {
        let (mut lo, mut hi) = (0, self.blocks);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if field(&mut self.block(mid)?)? <= word.as_bytes() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        for i in lo.saturating_sub(1)..self.blocks {
            let mut block = self.block(i)?;
            for _ in 0..BLOCK.min(self.terms - i * BLOCK) {
                let key = field(&mut block)?;
                let entries = field(&mut block)?;
                if key < word.as_bytes() {
                    continue;
                }
                let exact = key == word.as_bytes();
                if !(exact || prefix && key.starts_with(word.as_bytes())) {
                    return Ok(());
                }
                hits(entries, self.docs, |id, rank| {
                    visit(id, if exact { rank * 2 + 4 } else { rank });
                })?;
                if !prefix {
                    return Ok(());
                }
            }
            if !block.is_empty() {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

/// Independently validate every dictionary row and hit, including offsets,
/// canonical encoding, UTF-8, document bounds and strictly increasing keys.
pub fn counts(index: &[u8]) -> Result<(usize, usize)> {
    let table = Table::open(index)?;
    let mut prev = "";
    let mut total = 0;
    for i in 0..table.blocks {
        let mut block = table.block(i)?;
        for _ in 0..BLOCK.min(table.terms - i * BLOCK) {
            let key = str::from_utf8(field(&mut block)?).map_err(|_| invalid())?;
            if key <= prev {
                return Err(invalid());
            }
            prev = key;
            hits(field(&mut block)?, table.docs, |_, _| total += 1)?;
        }
        if !block.is_empty() {
            return Err(invalid());
        }
    }
    Ok((table.terms, total))
}

// Split only standalone uppercase OR, outside quotes, before case folding.
fn alternatives(query: &str) -> Result<Vec<&str>> {
    if query.len() > u32::MAX as usize {
        return Err(ErrorKind::InvalidInput.into());
    }
    let mut parts = Vec::new();
    let mut start = 0;
    let mut quote = 0;
    let bytes = query.as_bytes();
    let mut i = 0;
    let space = |b: u8| b == b' ' || (9..=13).contains(&b);
    while i < bytes.len() {
        let c = bytes[i];
        let boundary = i == 0 || space(bytes[i - 1]);
        if c == b'\\' {
            i += 1;
        } else if quote != 0 {
            if c == quote {
                quote = 0;
            }
        } else if c == b'"' || (c == b'\'' && boundary) {
            quote = c;
        } else if c == b'O'
            && boundary
            && bytes.get(i + 1) == Some(&b'R')
            && bytes.get(i + 2).is_none_or(|&b| space(b))
        {
            if parts.len() == 63 {
                return Err(ErrorKind::InvalidInput.into());
            }
            parts.push(&query[start..i]);
            i += 1;
            start = i + 1;
        }
        i += 1;
    }
    parts.push(&query[start..]);
    Ok(parts)
}

#[derive(Clone, Copy, Default)]
struct Score {
    winner: u32,
    matched: u32,
    total: u32,
    best: u32,
}

impl Score {
    fn add(&mut self, step: u32, value: u32) {
        if self.matched < step {
            return;
        }
        if self.matched == step {
            self.matched += 1;
            self.best = 0;
        }
        if value > self.best {
            self.total = self.total.saturating_add(value - self.best);
            self.best = value;
        }
    }
}

pub fn documents(index: &[u8]) -> Result<usize> {
    Ok(Table::open(index)?.docs as usize)
}

// Preview offsets are always relative to the original UTF-8 bytes. Case
// folding can change a token's encoded length, including dotted capital I.
pub fn preview_at(text: &str, query: &str) -> Result<Option<usize>> {
    let groups = alternatives(query)?
        .into_iter()
        .map(lower)
        .collect::<Vec<_>>();
    let terms = groups.iter().flat_map(|q| words(q)).collect::<Vec<_>>();
    for (index, word, _) in positions(text) {
        let folded;
        let bytes = if word.is_ascii() {
            word.as_bytes()
        } else {
            folded = lower(word);
            folded.as_bytes()
        };
        for &(term, star) in &terms {
            if (bytes.len() == term.len() || star || term.len() >= 3)
                && bytes
                    .get(..term.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(term.as_bytes()))
            {
                return Ok(Some(index));
            }
        }
    }
    Ok(None)
}

pub fn search(index: &[u8], query: &str, limit: usize) -> Result<Vec<(u32, u32)>> {
    filtered(index, query, limit, &|_| true)
}

pub fn filtered(
    index: &[u8],
    query: &str,
    limit: usize,
    allowed: &dyn Fn(u32) -> bool,
) -> Result<Vec<(u32, u32)>> {
    let table = Table::open(index)?;
    let groups = alternatives(query)?;
    let mut scores = Vec::new();
    let mut ids = Vec::new();
    let mut winners = Vec::new();
    for group in &groups {
        let mut n = 0;
        for (term, star) in words(&lower(group)) {
            table.lookup(term, star || term.len() >= 3, |id, value| {
                if scores.is_empty() {
                    scores = vec![Score::default(); table.docs as usize];
                }
                let score = &mut scores[id as usize];
                if n == 0 && score.matched == 0 {
                    ids.push(id);
                }
                score.add(n, value);
            })?;
            n += 1;
            if ids.is_empty() {
                break;
            }
        }
        if n == 0 && groups.len() > 1 {
            return Err(ErrorKind::InvalidInput.into());
        }
        for id in ids.drain(..) {
            let s = &mut scores[id as usize];
            if s.matched == n && s.total > s.winner {
                if s.winner == 0 {
                    winners.push(id);
                }
                s.winner = s.total;
            }
            s.matched = 0;
            s.total = 0;
        }
    }
    let mut results: Vec<_> = winners
        .into_iter()
        .filter(|&id| allowed(id))
        .map(|id| (id, scores[id as usize].winner))
        .collect();
    let order = |(a, x): &(u32, u32), (b, y): &(u32, u32)| y.cmp(x).then(a.cmp(b));
    if results.len() > limit {
        results.select_nth_unstable_by(limit, order);
        results.truncate(limit);
    }
    results.sort_unstable_by(order);
    Ok(results)
}

/// Evaluate an overlay document with exactly the same rank and token rules.
pub fn score(path: &str, body: &str, query: &str) -> Option<u32> {
    let mut dict = Dictionary::new();
    ingest(&mut dict, 0, path, body, None);
    let mut best = 0;
    for group in alternatives(query).ok()? {
        let mut total = 0u32;
        let text = lower(group);
        let mut tokens = words(&text).peekable();
        tokens.peek()?;
        for (term, star) in tokens {
            let mut rank = dict.get(term).map_or(0, |p| u32::from(p.rank) * 2 + 4);
            if (star || term.len() >= 3) && rank < 16 {
                for (k, p) in &dict {
                    if k.starts_with(term) {
                        rank = rank.max(u32::from(p.rank));
                    }
                }
            }
            if rank == 0 {
                total = 0;
                break;
            }
            total = total.saturating_add(rank);
        }
        best = best.max(total);
    }
    (best > 0).then_some(best)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_intersection_prefix_or_and_overlay() {
        let names = [
            "a/Intro.md",
            "a/Apple_Pie.md",
            "ab/Apple-Tree.PDF",
            "Apple/other.txt",
        ]
        .map(str::to_owned);
        let bodies = [
            "One short apple road, apple Apple",
            "Road, cafe. CAFÉ and 東京",
            "Road fruit",
            "Road fruit",
        ]
        .map(str::to_owned);
        let index = build(&names, &bodies, &[None, None, None, None]);
        let query = |q| search(&index, q, 100).unwrap();
        assert_eq!(query("APPLE"), [(1, 36), (2, 36), (3, 20), (0, 10)]);
        assert_eq!(query("apple pie"), [(1, 72)]);
        assert_eq!(query("fruit-apple"), [(2, 42), (3, 26)]);
        assert_eq!(query("ap*"), [(1, 16), (2, 16), (3, 8), (0, 3)]);
        assert!(query("ap").is_empty());
        assert!(query("apple or fruit").is_empty());
        assert!(query("\"apple OR fruit\"").is_empty());
        assert_eq!(query("café—東京"), [(1, 12)]);
        assert_eq!(
            query("road fruit OR apple pie"),
            [(1, 72), (2, 12), (3, 12)]
        );
        assert_eq!(query("road missing OR fruit OR fruit"), [(2, 6), (3, 6)]);
        for q in ["apple OR", "OR tree", "one OR OR café", "one OR ..."] {
            assert!(search(&index, q, 8).is_err());
            assert!(score("apple", "apple", q).is_none());
        }
        for q in [
            "APPLE",
            "apple pie",
            "fruit-apple",
            "ap*",
            "ap",
            "café—東京",
            "road fruit OR apple pie",
            "road missing OR fruit OR fruit",
        ] {
            let mut overlays: Vec<_> = names
                .iter()
                .zip(&bodies)
                .enumerate()
                .filter_map(|(i, (p, b))| score(p, b, q).map(|s| (i as u32, s)))
                .collect();
            overlays.sort_by_key(|&(_, s)| std::cmp::Reverse(s));
            assert_eq!(query(q), overlays);
            for limit in 0..=4 {
                assert_eq!(
                    search(&index, q, limit).unwrap(),
                    overlays[..limit.min(overlays.len())]
                );
            }
        }
    }

    #[test]
    fn pdf_layers_case_folding_and_frequency_cap() {
        let doc = crate::Pdf {
            text: "İstanbul moon\x0cCafé cloud".to_owned(),
            ocr: vec!["İstanbul".to_owned(), "moon ".repeat(30)],
            links: vec!["unrelated".to_owned()],
            truncated: false,
        };
        let data = build(&["Folder/SCAN.PDF".into()], &["moon".into()], &[Some(doc)]);
        assert_eq!(search(&data, "istanbul moon", 1).unwrap(), [(0, 26)]);
        assert_eq!(search(&data, "café scan", 1).unwrap(), [(0, 42)]);
        assert!(search(&data, "unrelated", 1).unwrap().is_empty());
        assert_eq!(counts(&data).unwrap(), (7, 7));
    }

    #[test]
    fn crossing_blocks_and_utf8_boundaries() {
        let docs: Vec<_> = (0..97).map(|i| format!("record{i:02}")).collect();
        let index = build(
            &docs,
            &vec![String::new(); docs.len()],
            &vec![None; docs.len()],
        );
        assert_eq!(counts(&index).unwrap(), (97, 97));
        for (i, q) in docs.iter().enumerate() {
            assert_eq!(search(&index, q, 100).unwrap(), [(i as u32, 36)]);
        }
        assert_eq!(search(&index, "rec", 200).unwrap().len(), 97);
        assert_eq!(search(&index, "record0", 200).unwrap().len(), 10);
        assert_eq!(counts(&build(&[], &[], &[])).unwrap(), (0, 0));
        assert_eq!(
            words("élève* C\u{301}—東京 1").collect::<Vec<_>>(),
            [
                ("élève", true),
                ("C\u{301}", false),
                ("東京", false),
                ("1", false)
            ]
        );
    }

    #[test]
    fn gap_boundaries_all_ranks_and_invalid_encodings() {
        for gap in [
            0,
            1,
            15,
            16,
            255,
            256,
            2047,
            2048,
            16383,
            16384,
            999_999,
            u32::MAX - 1,
        ] {
            for rank in [1, 2, 3, 4, 5, 6, 7, 8, 16] {
                let mut p = Postings::default();
                p.record(gap, rank);
                p.flush();
                let mut decoded = vec![];
                hits(&p.encoded, gap + 1, |id, r| decoded.push((id, r))).unwrap();
                assert_eq!(decoded, [(gap, u32::from(rank))]);
                assert!(hits(&p.encoded, gap, |_, _| {}).is_err());
                for end in 1..p.encoded.len() {
                    assert!(hits(&p.encoded[..end], gap + 1, |_, _| {}).is_err());
                }
            }
        }
        for corrupt in [
            &[144, 15][..],
            &[216, 4],
            &[217, 128, 144, 0],
            &[225],
            &[255],
            &[16, 16],
            &[216, 255, 255, 255, 255, 127],
        ] {
            assert!(hits(corrupt, 100000, |_, _| {}).is_err());
        }
    }

    #[test]
    fn hostile_snapshot_fields() {
        let data = build(&["alpha beta".into()], &["gamma".into()], &[None]);
        for i in 0..data.len() {
            assert!(counts(&data[..i]).is_err());
            assert!(search(&data[..i], "alpha", 2).is_err());
        }
        for i in 0..HEADER + 16 {
            let mut bad = data.clone();
            bad[i] = 255;
            let _ = counts(&bad);
            let _ = search(&bad, "beta", 2);
        }
        let mut bad = data.clone();
        bad[HEADER + 16..HEADER + 26].fill(255);
        assert!(counts(&bad).is_err());
        assert!(search(&bad, "alpha", 2).is_err());
        let mut bad = data;
        *bad.last_mut().unwrap() = 255;
        assert!(counts(&bad).is_err());
        assert!(search(&bad, "gamma", 2).is_err());
    }
}
