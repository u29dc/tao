//! Byte scanner for link source locations. Syntax uses ASCII punctuation,
//! so slicing at a delimiter never splits a UTF-8 character.
use super::{closes, fence, run, space};
use crate::Link;
use std::{borrow::Cow, collections::HashMap};

type Refs = HashMap<String, String>;

pub(super) fn scan(body: &str, header: usize) -> Vec<Link> {
    if !(body.contains('[') || body.contains('<')) {
        return vec![];
    }
    let mut refs = Refs::new();
    let mut links = Vec::new();
    if body.contains("]:") {
        pass(body, header, &mut refs, &mut links, true);
    }
    pass(body, header, &mut refs, &mut links, false);
    links
}

/// Lexical context persists across physical lines, but recognition of
/// reference labels, wiki aliases and link targets stays on one line.
fn pass(body: &str, header: usize, defs: &mut Refs, out: &mut Vec<Link>, collect: bool) {
    let (mut pos, mut pending, mut list) = (0, 0, 0);
    let mut fenced = None;
    let mut ticks = Ticks::default();
    for (n, row) in body.split_inclusive('\n').enumerate() {
        let start = pos;
        pos += row.len();
        let row = row.trim_end_matches(['\r', '\n']);
        if start + row.len() <= pending {
            continue;
        }
        let yaml = start < header;
        let row = if yaml { yaml_prefix(row) } else { row };
        let d = row.as_bytes();
        let mut i = space(d, 0);
        if !yaml && pending <= start {
            let indent = i;
            while d.get(i) == Some(&b'>') {
                i = space(d, i + 1);
            }
            if i >= d.len() {
                continue;
            }
            if let Some((ch, width)) = fenced {
                if closes(&row[i..], ch, width) {
                    fenced = None;
                }
                continue;
            }
            let bullet =
                matches!(d[i], b'*' | b'-' | b'+') && matches!(d.get(i + 1), Some(b' ' | b'\t'));
            if (indent >= 4 || d[0] == b'\t') && (list == 0 || (indent >= list + 4 && !bullet)) {
                continue;
            }
            if bullet {
                list = indent + 2;
                i = space(d, i + 2);
            } else if indent == 0 {
                list = 0;
            }
            if i >= d.len() {
                continue;
            }
            if d[i..].starts_with(b"[^") && row[i..].contains("]:") {
                list = indent + 4;
            }
            fenced = fence(&row[i..]);
            if fenced.is_some() {
                continue;
            }
            if d[i] == b'[' && (collect || !defs.is_empty()) && definition(&row[i..], defs) {
                continue;
            }
        }
        i = i.max(pending.saturating_sub(start));
        let mut limit = d.len();
        let mut dest = d.len();
        let mut scanned = false;
        let mut ctx = Row {
            row,
            start,
            line: n as u32 + 1,
            defs,
            out,
        };
        while i < d.len() {
            match d[i] {
                b'\\' => i += if d[i + 1..].starts_with(b"[[") { 3 } else { 2 },
                b'`' if !yaml => {
                    let after = run(d, i);
                    i = ticks.end(body.as_bytes(), start + i, start + after, start + d.len())
                        - start;
                }
                b'<' if !yaml && d[i..].starts_with(b"<!--") => {
                    let a = start + i + 4;
                    i = body[a..].find("-->").map_or(body.len(), |j| a + j + 3) - start;
                }
                b'%' if !yaml && d.get(i + 1) == Some(&b'%') => {
                    let a = start + i + 2;
                    i = body[a..].find("%%").map_or(body.len(), |j| a + j + 2) - start;
                }
                b'<' if !collect && !yaml => {
                    if let Some(end) = auto(&d[i + 1..]) {
                        ctx.add(&row[i + 1..i + 1 + end], i, false, false);
                        i += end + 2;
                    } else {
                        i += 1;
                    }
                }
                b'[' | b'!' if !collect && (d[i] == b'[' || d.get(i + 1) == Some(&b'[')) => {
                    let a = i + usize::from(d[i] == b'!');
                    if !scanned && d.len() - a > 512 {
                        scanned = true;
                        limit = d.iter().rposition(|&b| b == b']').unwrap_or(0);
                        if ctx.defs.is_empty() {
                            dest = d.iter().rposition(|&b| b == b')').unwrap_or(0);
                        }
                    }
                    if a >= limit {
                        i = a + 1;
                    } else if d.get(a + 1) == Some(&b'[') {
                        i = ctx.wiki(a, i, d.len());
                    } else if !yaml && a < dest {
                        i = ctx.markdown(a, i, d.len());
                    } else {
                        i += 1;
                    }
                }
                _ => i += 1,
            }
        }
        if i > d.len() {
            pending = start + i;
        }
    }
}

fn yaml_prefix(s: &str) -> &str {
    if !s.contains('#') {
        return s;
    }
    let d = s.as_bytes();
    let mut quote = 0;
    let mut i = 0;
    while i < d.len() {
        let c = d[i];
        if quote != 0 {
            if c == quote {
                quote = 0;
            } else if c == b'\\' && quote == b'"' {
                i += 1;
            }
        } else if i == 0 || matches!(d[i - 1], b' ' | b'\t' | b'[' | b',') {
            if c == b'#' && (i == 0 || d[i - 1].is_ascii_whitespace()) {
                return &s[..i];
            }
            if c == b'"' || c == b'\'' {
                quote = c;
            }
        }
        i += 1;
    }
    s
}

#[derive(Default)]
pub(super) struct Ticks {
    checked: usize,
    last: Option<HashMap<usize, usize>>,
}
impl Ticks {
    // On giant malformed lines, remember failed probes by delimiter width.
    pub(super) fn end(&mut self, d: &[u8], start: usize, after: usize, end: usize) -> usize {
        let width = after - start;
        let limit = d.len().min(end.max(after + 4096));
        let long = limit - after > 4096;
        if long
            && self.checked == limit
            && self
                .last
                .as_ref()
                .and_then(|seen| seen.get(&width))
                .copied()
                .unwrap_or(0)
                < after
        {
            return after;
        }
        let mut i = after;
        while i < limit {
            match d[i] {
                b'\n' => {
                    i = space(&d[..limit], i + 1);
                    if i == limit || matches!(d[i], b'\n' | b'\r') {
                        break;
                    }
                }
                b'`' => {
                    let j = run(&d[..limit], i);
                    if j - i == width && d.get(j) != Some(&b'`') {
                        return j;
                    }
                    if long && self.checked != limit {
                        self.last.get_or_insert_default().insert(j - i, i);
                    }
                    i = j;
                }
                _ => i += 1,
            }
        }
        if long {
            self.checked = limit;
        }
        after
    }
}

fn auto(d: &[u8]) -> Option<usize> {
    if !d.first()?.is_ascii_alphabetic() {
        return None;
    }
    let mut i = 1;
    while i < d.len() && i <= 32 && d[i] != b':' {
        if !d[i].is_ascii_alphanumeric() && !matches!(d[i], b'+' | b'.' | b'-') {
            return None;
        }
        i += 1;
    }
    if i < 2 || *d.get(i)? != b':' {
        return None;
    }
    while i < d.len() && d[i] != b'>' {
        if d[i] <= 32 || d[i] == b'<' {
            return None;
        }
        i += 1;
    }
    (i < d.len()).then_some(i)
}

struct Row<'a> {
    row: &'a str,
    start: usize,
    line: u32,
    defs: &'a Refs,
    out: &'a mut Vec<Link>,
}

impl Row<'_> {
    fn add(&mut self, raw: &str, pos: usize, wiki: bool, embed: bool) {
        let (t, f) = raw.split_once('#').unwrap_or((raw, ""));
        let (t, f) = (t.trim(), f.trim());
        if t.is_empty() && f.is_empty() {
            return;
        }
        self.out.push(Link {
            target: t.to_owned(),
            fragment: f.to_owned(),
            line: self.line,
            offset: (self.start + pos) as u32,
            wiki,
            embed,
        });
    }

    fn wiki(&mut self, a: usize, offset: usize, end: usize) -> usize {
        let d = &self.row.as_bytes()[..end];
        let mut i = a + 2;
        let mut cut = None;
        let mut depth = 0;
        while i < end {
            match d[i] {
                b'|' if cut.is_none() => {
                    cut = Some(i - usize::from(i > a + 2 && d[i - 1] == b'\\'));
                }
                b'[' | b']' if cut.is_some() && d[i - 1] == b'\\' && d[i - 2] != b'\\' => {}
                b'[' => {
                    if cut.is_none() || depth == 32 || d.get(i + 1) == Some(&b'[') {
                        break;
                    }
                    depth += 1;
                }
                b']' if depth > 0 => depth -= 1,
                b']' if d.get(i + 1) == Some(&b']') => {
                    self.add(
                        &self.row[a + 2..cut.unwrap_or(i)],
                        offset,
                        true,
                        a != offset,
                    );
                    return i + 2;
                }
                _ => {}
            }
            i += 1;
        }
        a + 1
    }

    fn markdown(&mut self, a: usize, offset: usize, end: usize) -> usize {
        let d = &self.row.as_bytes()[..end];
        let Some(close) = label_end(d, a + 1) else {
            return a + 1;
        };
        let mut stop = close + 1;
        let dest = if d.get(stop) == Some(&b'(') {
            inline(&self.row[..end], stop + 1)
        } else {
            None
        };
        if let Some((part, next)) = dest {
            self.add(&part, offset, false, a != offset);
            stop = next;
        } else {
            if self.defs.is_empty() {
                return a + 1;
            }
            let mut name = &self.row[a + 1..close];
            if d.get(stop) == Some(&b'[')
                && let Some(b) = label_end(d, stop + 1)
            {
                if b > stop + 1 {
                    name = &self.row[stop + 1..b];
                }
                stop = b + 1;
            }
            let Some(raw) = self.defs.get(&ref_key(name)) else {
                return a + 1;
            };
            self.add(raw, offset, false, a != offset);
        }
        // A linked image retains two edges, outer destination then asset.
        if a == offset {
            let mut i = a + 1;
            let mut ticks = Ticks::default();
            while i + 2 < close {
                match d[i] {
                    b'\\' => i += 2,
                    b'`' => i = ticks.end(&d[..close], i, run(&d[..close], i), close),
                    b'!' if d[i + 1] == b'[' => {
                        i = if d[i + 2] == b'[' {
                            self.wiki(i + 1, i, close)
                        } else {
                            self.markdown(i + 1, i, close)
                        };
                    }
                    _ => i += 1,
                }
            }
        }
        stop
    }
}

fn label_end(d: &[u8], mut i: usize) -> Option<usize> {
    let d = &d[..d.len().min(i + 4096)];
    let mut depth = 0;
    let mut ticks = Ticks::default();
    while i < d.len() {
        match d[i] {
            b'`' => {
                i = ticks.end(d, i, run(d, i), d.len());
                continue;
            }
            b'\\' => i += 1,
            b'[' => {
                if depth == 32 {
                    return None;
                }
                depth += 1;
            }
            b']' if depth == 0 => return Some(i),
            b']' => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    None
}

fn escaped(d: &[u8], mut i: usize, needle: u8) -> Option<usize> {
    while i < d.len() {
        if d[i] == needle {
            return Some(i);
        }
        i += if d[i] == b'\\' { 2 } else { 1 };
    }
    None
}

fn title(d: &[u8], i: usize) -> Option<usize> {
    let ch = match d.get(i)? {
        b'(' => b')',
        b @ (b'"' | b'\'') => *b,
        _ => return None,
    };
    Some(space(d, escaped(d, i + 1, ch)? + 1))
}

fn file_like(s: &str) -> bool {
    if s.contains('/') || s.starts_with('#') {
        return true;
    }
    let path = s.split(['#', '?']).next().unwrap_or_default();
    path.rsplit_once('.').is_some_and(|(_, ext)| {
        !ext.is_empty()
            && ext
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    })
}

fn destination(s: &str) -> Cow<'_, str> {
    let s = s.trim();
    if !s.contains('&') && !s.contains('\\') {
        return Cow::Borrowed(s);
    }
    Cow::Owned(
        s.replace("&amp;", "&")
            .replace("\\(", "(")
            .replace("\\)", ")")
            .replace("\\ ", " ")
            .replace("\\\\", "\\"),
    )
}

fn inline(row: &str, start: usize) -> Option<(Cow<'_, str>, usize)> {
    let d = &row.as_bytes()[..row.len().min(start + 16384)];
    let left = space(d, start);
    let angle = *d.get(left)? == b'<';
    let a = left + usize::from(angle);
    let mut spaced = false;
    let mut i = a;
    if angle {
        i = escaped(d, a, b'>')?;
    } else {
        let mut depth = 0;
        while i < d.len() {
            match d[i] {
                b'\\' => i += 1,
                b')' if depth == 0 => break,
                b')' => depth -= 1,
                b'(' => {
                    if depth == 32 {
                        return None;
                    }
                    depth += 1;
                }
                b' ' | b'\t' if depth == 0 => {
                    let j = space(d, i);
                    if matches!(d.get(j), Some(b'"' | b'\''))
                        || (d.get(j) == Some(&b'(')
                            && title(d, j).is_some_and(|t| d.get(t) == Some(&b')')))
                    {
                        break;
                    }
                    if d.get(j) != Some(&b')') {
                        spaced = true;
                    }
                    i = j;
                    continue;
                }
                _ => {}
            }
            i += 1;
        }
    }
    if i >= d.len() {
        return None;
    }
    let mut end = space(d, i + usize::from(angle));
    if *d.get(end)? != b')' {
        end = title(d, end)?;
    }
    if *d.get(end)? != b')' || spaced && !file_like(&row[a..i]) {
        return None;
    }
    Some((destination(&row[a..i]), end + 1))
}

fn ref_key(v: &str) -> String {
    v.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn definition(row: &str, defs: &mut Refs) -> bool {
    let d = row.as_bytes();
    if d.get(1) == Some(&b'^') {
        return false;
    }
    let Some(k) = label_end(d, 1) else {
        return false;
    };
    if d.get(k + 1) != Some(&b':') {
        return false;
    }
    let mut a = space(d, k + 2);
    let angle = d.get(a) == Some(&b'<');
    let b = if angle {
        a += 1;
        let Some(end) = escaped(d, a, b'>') else {
            return false;
        };
        end
    } else {
        let mut i = a;
        while i < d.len() && !d[i].is_ascii_whitespace() {
            if d[i] == b'\\' && i + 1 < d.len() {
                i += 1;
            }
            i += 1;
        }
        i
    };
    let tail = space(d, b + usize::from(angle));
    if a == b || (tail < d.len() && title(d, tail) != Some(d.len())) {
        return false;
    }
    let key = ref_key(&row[1..k]);
    if !key.is_empty() {
        defs.entry(key)
            .or_insert_with(|| destination(&row[a..b]).into_owned());
    }
    true
}
