//! Compact per-note metadata records. Each physical record is a single
//! line. A field containing user text is always last and may contain tabs.
use super::{closes, fence, run};
use crate::{Note, resolve::slug};
use std::{borrow::Cow, fmt::Write};

fn unquote(s: &str) -> Cow<'_, str> {
    if s.len() >= 2 && s.as_bytes().first() == s.as_bytes().last() {
        let end = s.len() - 1;
        if s.starts_with('\'') {
            let v = &s[1..end];
            return if v.contains("''") {
                Cow::Owned(v.replace("''", "'"))
            } else {
                Cow::Borrowed(v)
            };
        }
        if s.starts_with('"') {
            let v = &s[1..end];
            return if v.contains('\\') {
                Cow::Owned(v.replace("\\\"", "\"").replace("\\\\", "\\"))
            } else {
                Cow::Borrowed(v)
            };
        }
    }
    Cow::Borrowed(s)
}

fn values(s: &str, mut emit: impl FnMut(&str)) {
    let mut push = |v: &str| {
        let item = unquote(v.trim());
        if !item.is_empty() {
            emit(&item);
        }
    };
    let list = s.starts_with('[');
    let d = s.as_bytes();
    let mut start = usize::from(list);
    let mut i = start;
    let mut quote = 0;
    while i < d.len() {
        let c = d[i];
        if quote != 0 {
            if c == b'\\' && quote == b'"' {
                i += 1;
            } else if c == quote {
                if c == b'\'' && d.get(i + 1) == Some(&c) {
                    i += 1;
                } else {
                    quote = 0;
                }
            }
        } else if c == b'#' && (i == start || d[i - 1].is_ascii_whitespace()) {
            push(&s[start..i]);
            return;
        } else if list && matches!(c, b',' | b']') {
            push(&s[start..i]);
            if c == b']' {
                return;
            }
            start = i + 1;
        } else if matches!(c, b'\'' | b'"') && s[start..i].trim_ascii().is_empty() {
            quote = c;
        }
        i += 1;
    }
    if !list && quote == 0 {
        push(&s[start..]);
    }
}

fn frontmatter(note: &mut Note, header: &str) -> u32 {
    enum Field {
        Alias,
        Tag,
        Other,
    }
    let mut active = Field::Other;
    let mut n = 0;
    for row in header.lines() {
        n += 1;
        let t = row.trim_ascii();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let bullet = t.starts_with("- ") || t.starts_with("-\t");
        let value = if bullet {
            t[2..].trim_ascii()
        } else {
            active = Field::Other;
            if row.starts_with([' ', '\t']) {
                continue;
            }
            let Some((key, v)) = t.split_once(':') else {
                continue;
            };
            let key = unquote(key.trim_ascii());
            if key.is_empty() {
                continue;
            }
            let _ = writeln!(note.meta, "p\t{key}");
            active = match key.as_ref() {
                "aliases" | "alias" => Field::Alias,
                "tags" | "tag" => Field::Tag,
                _ => continue,
            };
            v.trim_ascii()
        };
        if value.is_empty() || value.starts_with('#') {
            continue;
        }
        match active {
            Field::Alias => values(value, |v| note.aliases.push(v.to_owned())),
            Field::Tag => values(value, |v| {
                let _ = writeln!(note.meta, "t\t{v}");
            }),
            Field::Other => {}
        }
        if !bullet {
            active = Field::Other;
        }
    }
    n
}

// Derive the slug from visible link labels. Keep the untouched title too.
fn heading_name(s: &str) -> String {
    if !s.contains('[') {
        return slug(s);
    }
    let mut text = String::with_capacity(s.len());
    let mut rest = s;
    while let Some((left, part)) = rest.split_once('[') {
        let Some((label, mut tail)) = part.split_once(']') else {
            break;
        };
        let mut visible = label;
        if label.starts_with('[') && tail.starts_with(']') {
            visible = label
                .split_once('|')
                .map_or(&label[1..], |(_, display)| display);
            tail = &tail[1..];
        } else if tail.starts_with('(') {
            let mut depth = 0;
            for (i, b) in tail.bytes().enumerate() {
                if b == b'(' {
                    depth += 1;
                }
                if b == b')' {
                    depth -= 1;
                    if depth == 0 {
                        tail = &tail[i + 1..];
                        break;
                    }
                }
            }
            if depth != 0 {
                break;
            }
        }
        text.push_str(left);
        text.push_str(visible);
        rest = tail;
    }
    text.push_str(rest);
    slug(&text)
}

fn heading(note: &mut Note, n: u32, level: usize, s: &str) {
    let key = heading_name(s);
    if !key.is_empty() {
        note.anchors.push(key);
    }
    let _ = writeln!(note.meta, "h\t{n}\t{level}\t{s}");
}

fn list_start(d: &[u8]) -> Option<usize> {
    let i = match *d.first()? {
        b'-' | b'+' | b'*' => 1,
        b'0'..=b'9' => {
            let n = d.iter().take_while(|c| c.is_ascii_digit()).count();
            if n > 9 || !matches!(d.get(n), Some(b'.' | b')')) {
                return None;
            }
            n + 1
        }
        _ => return None,
    };
    matches!(d.get(i), Some(b' ' | b'\t')).then(|| super::space(d, i))
}

fn tag(meta: &mut String, row: &str, i: usize) {
    let d = row.as_bytes();
    if i >= 2 && d[i - 2..i] == *b"](" {
        return;
    }
    if i != 0 && !matches!(d[i - 1], b' ' | b'\t' | b'(' | b',') {
        return;
    }
    let mut named = false;
    let mut end = i + 1;
    for c in row[end..].chars() {
        if c.is_alphabetic() || matches!(c, '-' | '_') {
            named = true;
        } else if c != '/' && !c.is_numeric() {
            break;
        }
        end += c.len_utf8();
    }
    if named {
        let _ = writeln!(meta, "t\t{}", &row[i + 1..end]);
    }
}

fn visible<'a>(
    meta: &mut String,
    row: &'a str,
    close: &mut &'static str,
    scratch: &'a mut String,
) -> &'a str {
    let mut i = 0;
    let mut saved = 0;
    let mut edited = !close.is_empty();
    let d = row.as_bytes();
    scratch.clear();
    let mut ticks = super::links::Ticks::default();
    while i < d.len() {
        if !close.is_empty() {
            let Some(p) = row[i..].find(*close) else {
                return scratch.trim_ascii();
            };
            i += p + close.len();
            saved = i;
            *close = "";
            continue;
        }
        match d[i] {
            b'\\' => {
                i += 2;
                continue;
            }
            b'`' => {
                i = ticks.end(d, i, run(d, i), d.len());
                continue;
            }
            b'#' => tag(meta, row, i),
            b'%' if d.get(i + 1) == Some(&b'%') => *close = "%%",
            b'<' if d[i..].starts_with(b"<!--") => *close = "-->",
            _ => {}
        }
        if close.is_empty() {
            i += 1;
        } else {
            edited = true;
            scratch.push_str(&row[saved..i]);
            scratch.push(' ');
            i += if d[i] == b'%' { 2 } else { 4 };
        }
    }
    if !edited {
        return row;
    }
    if close.is_empty() {
        scratch.push_str(&row[saved..]);
    }
    scratch.trim_ascii()
}

// Returns whether this line can provide the title for a Setext underline.
fn line(note: &mut Note, s: &str, prev: &str, n: u32) -> bool {
    let d = s.as_bytes();
    if d.is_empty() {
        return false;
    }
    if let Some((before, id)) = s.rsplit_once('^')
        && (before.is_empty() || before.ends_with([' ', '\t']))
        && !id.is_empty()
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        note.anchors.push(s[before.len()..].to_ascii_lowercase());
    }
    if d[0] == b'#' {
        let level = run(d, 0);
        if level <= 6 && (level == d.len() || d[level].is_ascii_whitespace()) {
            let raw = &s[level..];
            let tail = raw.trim_end_matches('#');
            let title = if tail.ends_with([' ', '\t']) {
                tail
            } else {
                raw
            };
            heading(note, n, level, title.trim_ascii());
            return false;
        }
    }
    if !prev.is_empty() && matches!(d[0], b'=' | b'-') && run(d, 0) == d.len() {
        heading(note, n - 1, if d[0] == b'=' { 1 } else { 2 }, prev);
        return false;
    }
    if let Some(i) = list_start(d) {
        if d.get(i) == Some(&b'[')
            && d.get(i + 2) == Some(&b']')
            && matches!(d.get(i + 3), None | Some(b' ' | b'\t'))
        {
            let state = match d[i + 1] {
                b' ' => "open",
                b'x' | b'X' => "done",
                b'-' => "cancelled",
                _ => return false,
            };
            let _ = writeln!(note.meta, "x\t{n}\t{state}\t{}", s[i + 3..].trim_ascii());
        }
        return false;
    }
    true
}

pub(super) fn read(note: &mut Note, body: &str, header: usize) {
    let mut n = frontmatter(note, &body[..header]);
    let mut prev = "";
    let mut fenced = None;
    let mut close = "";
    let mut scratch = String::new();
    let mut list = false;
    for raw in body[header..].trim_start_matches('\u{feff}').lines() {
        n += 1;
        let mut row = raw.trim_ascii();
        while let Some(rest) = row.strip_prefix('>') {
            row = rest.trim_ascii_start();
        }
        if let Some((ch, width)) = fenced {
            if closes(row, ch, width) {
                fenced = None;
            }
            continue;
        }
        if row.is_empty() || ((raw.starts_with("    ") || raw.starts_with('\t')) && !list) {
            prev = "";
            continue;
        }
        if !raw.starts_with([' ', '\t']) {
            list = list_start(row.as_bytes()).is_some();
        }
        if close.is_empty()
            && let Some(marker) = fence(row)
        {
            fenced = Some(marker);
            prev = "";
            continue;
        }
        let s = visible(&mut note.meta, row, &mut close, &mut scratch);
        prev = if line(note, s, prev, n) && s.len() == row.len() {
            row
        } else {
            ""
        };
    }
}
