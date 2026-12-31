//! Extract links with byte offsets into the original UTF-8, including embeds.
//! Only Markdown publishes metadata. Bases allow inline links, Canvas limits
//! extraction to the designated card fields and text files remain opaque.
mod cards;
mod links;
mod metadata;

use crate::Note;
pub use cards::canvas;

pub fn parse(path: &str, body: &str) -> Note {
    let mut note = Note::default();
    let Some((_, ext)) = path.rsplit_once('.') else {
        return note;
    };
    if ext.eq_ignore_ascii_case("canvas") {
        return canvas(body).unwrap_or_default();
    }
    let markdown = ext.eq_ignore_ascii_case("md");
    if markdown || ext.eq_ignore_ascii_case("base") {
        let front = header_len(body);
        note.links = links::scan(body, front);
        if markdown {
            metadata::read(&mut note, body, front);
        }
    }
    note
}

fn header_len(body: &str) -> usize {
    let mut rows = body.split_inclusive('\n');
    let Some(first) = rows.next() else { return 0 };
    if first.trim_start_matches('\u{feff}').trim_ascii_end() != "---" {
        return 0;
    }
    let mut pos = first.len();
    for line in rows {
        pos += line.len();
        if matches!(line.trim_ascii_end(), "---" | "...") {
            return pos;
        }
    }
    0
}

fn run(d: &[u8], i: usize) -> usize {
    let mut j = i + 1;
    while d.get(j) == Some(&d[i]) {
        j += 1;
    }
    j
}

fn space(d: &[u8], mut i: usize) -> usize {
    while matches!(d.get(i), Some(b' ' | b'\t')) {
        i += 1;
    }
    i
}

fn fence(line: &str) -> Option<(u8, usize)> {
    let d = line.as_bytes();
    if !matches!(d.first(), Some(b'`' | b'~')) {
        return None;
    }
    let n = run(d, 0);
    (n >= 3 && (d[0] == b'~' || !d[n..].contains(&b'`'))).then_some((d[0], n))
}

fn closes(line: &str, c: u8, n: usize) -> bool {
    let d = line.trim_ascii_end().as_bytes();
    d.len() >= n && d.iter().all(|&b| b == c)
}

#[cfg(test)]
mod tests;
