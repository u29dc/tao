//! Conservative classic-xref PDF subset. Walk only the live page tree.
//! Unsupported fonts, filters, layouts or structures reject the whole window.
use super::{Pdf, TEXT};
use miniz_oxide::inflate::{
    TINFLStatus,
    core::{DecompressorOxide, decompress, inflate_flags::*},
};
use std::cell::Cell;
#[derive(Clone, Copy, Default)]
struct Obj<'a> {
    b: &'a [u8],
    tail: &'a [u8],
}

fn white(b: u8) -> bool {
    matches!(b, 0 | 9 | 10 | 12 | 13 | 32)
}
fn delimiter(b: u8) -> bool {
    white(b) || b"()<>[]/%".contains(&b)
}
fn number(raw: &[u8]) -> Option<usize> {
    if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(raw).ok()?.parse().ok()
}

struct File<'a> {
    data: &'a [u8],
    refs: Vec<(usize, usize)>,
    fuel: Cell<usize>,
}

fn skip(mut p: &[u8]) -> &[u8] {
    loop {
        p = &p[p.iter().take_while(|&&c| white(c)).count()..];
        if p.first() != Some(&b'%') {
            return p;
        }
        p = &p[p
            .iter()
            .position(|&c| c == 10 || c == 13)
            .unwrap_or(p.len())..];
    }
}

impl<'a> File<'a> {
    fn token<'b>(&self, p: &mut &'b [u8]) -> Option<&'b [u8]> {
        let s = skip(p);
        let c = *s.first()?;
        let mut n = 1;
        match c {
            b'<' | b'>' if s.get(1) == Some(&c) => n = 2,
            b'(' => {
                let mut depth = 1;
                while depth > 0 {
                    match s.get(n)? {
                        b'(' => {
                            depth += 1;
                            if depth > 64 {
                                return None;
                            }
                        }
                        b')' => depth -= 1,
                        b'\\' => n += 1,
                        _ => {}
                    }
                    n += 1;
                }
            }
            b'<' => n = s.iter().position(|&b| b == b'>')? + 1,
            _ if c == b'/' || !delimiter(c) => {
                n += s[1..].iter().take_while(|&&b| !delimiter(b)).count()
            }
            _ => {}
        }
        let (t, rest) = s.split_at_checked(n)?;
        self.fuel
            .set(self.fuel.get().checked_sub(p.len() - rest.len())?);
        *p = rest;
        Some(t)
    }
    fn value(&self, p: &mut &'a [u8]) -> Option<Obj<'a>> {
        let at = skip(p);
        let t = self.token(p)?;
        if matches!(t, b"[" | b"<<") {
            let mut stack = [false; 64];
            stack[0] = t == b"[";
            let mut depth = 1;
            while depth > 0 {
                let item = self.token(p)?;
                match item {
                    b"[" | b"<<" => {
                        *stack.get_mut(depth)? = item == b"[";
                        depth += 1
                    }
                    b"]" | b">>" => {
                        depth -= 1;
                        if stack[depth] != (item == b"]") {
                            return None;
                        }
                    }
                    _ => {}
                }
            }
        } else if t[0].is_ascii_digit() {
            let mut ahead = *p;
            if self.token(&mut ahead)?[0].is_ascii_digit() && self.token(&mut ahead)? == b"R" {
                *p = ahead;
            }
        }
        Some(Obj {
            b: &at[..at.len() - p.len()],
            tail: p,
        })
    }
    fn resolve(&self, obj: Obj<'a>) -> Option<Obj<'a>> {
        let mut p = obj.b;
        if !p.ends_with(b"R") || !p[0].is_ascii_digit() {
            return Some(obj);
        }
        let id = number(self.token(&mut p)?)?;
        let generation = number(self.token(&mut p)?)?;
        let &(offset, g) = self.refs.get(id)?;
        if offset == 0 || g != generation {
            return None;
        }
        let mut source = self.data.get(offset..)?;
        if number(self.token(&mut source)?)? != id
            || number(self.token(&mut source)?)? != g
            || self.token(&mut source)? != b"obj"
        {
            return None;
        }
        let v = self.value(&mut source)?;
        matches!(self.token(&mut source)?, b"stream" | b"endobj").then_some(v)
    }
    fn field(&self, obj: Obj<'a>, key: &[u8]) -> Option<Obj<'a>> {
        let mut p = obj.b.strip_prefix(b"<<")?;
        let mut found = None;
        loop {
            let k = self.token(&mut p)?;
            if k == b">>" {
                break;
            }
            if !k.starts_with(b"/") || k.contains(&b'#') {
                return None;
            }
            let val = self.value(&mut p)?;
            if key == k && found.replace(val).is_some() {
                return None;
            }
        }
        self.resolve(found.unwrap_or_default())
    }
    fn single(&self, obj: Obj<'a>) -> Option<Obj<'a>> {
        let Some(mut s) = obj.b.strip_prefix(b"[") else {
            return Some(obj);
        };
        let v = self.value(&mut s)?;
        if self.token(&mut s)? != b"]" || !s.is_empty() {
            return None;
        }
        self.resolve(v)
    }
    fn link(&self, annotation: Obj<'a>, doc: &mut Pdf) -> Option<()> {
        if self.field(annotation, b"/Subtype")?.b != b"/Link" {
            return Some(());
        }
        let action = self.field(annotation, b"/A")?;
        if action.b.is_empty() {
            return Some(());
        }
        let raw = match self.field(action, b"/S")?.b {
            b"/URI" => self.field(action, b"/URI")?,
            b"/GoToR" => {
                let v = self.field(action, b"/F")?;
                if v.b.starts_with(b"<<") {
                    let u = self.field(v, b"/UF")?;
                    if u.b.is_empty() {
                        self.field(v, b"/F")?
                    } else {
                        u
                    }
                } else {
                    v
                }
            }
            _ => return Some(()),
        };
        let s = literal(raw.b)?;
        let url = if let Some(b) = s.strip_prefix(&[254, 255]) {
            if b.len() % 2 != 0 {
                return None;
            }
            char::decode_utf16(b.chunks_exact(2).map(|x| u16::from_be_bytes([x[0], x[1]])))
                .collect::<Result<String, _>>()
                .ok()?
        } else {
            String::from_utf8(s).ok()?
        };
        if url.len() > 8192 || doc.links.len() >= 1024 {
            return None;
        }
        if !url.is_empty() && !url.chars().any(char::is_control) && !doc.links.contains(&url) {
            doc.links.push(url)
        }
        Some(())
    }
    fn ansi(&self, res: Obj<'a>, key: &[u8]) -> Option<bool> {
        if !key.starts_with(b"/") || key.len() > 128 {
            return None;
        }
        let f = self.field(self.field(res, b"/Font")?, key)?;
        if self.field(f, b"/Type")?.b != b"/Font" || self.field(f, b"/Subtype")?.b != b"/Type1" {
            return None;
        }
        for key in [
            b"/ToUnicode".as_slice(),
            b"/FontDescriptor",
            b"/Widths",
            b"/FirstChar",
            b"/LastChar",
        ] {
            if !self.field(f, key)?.b.is_empty() {
                return None;
            }
        }
        match self.field(f, b"/BaseFont")?.b {
            b"/Helvetica"
            | b"/Helvetica-Bold"
            | b"/Helvetica-Oblique"
            | b"/Helvetica-BoldOblique"
            | b"/Courier"
            | b"/Courier-Bold"
            | b"/Courier-Oblique"
            | b"/Courier-BoldOblique"
            | b"/Times-Roman"
            | b"/Times-Bold"
            | b"/Times-Italic"
            | b"/Times-BoldItalic" => {}
            _ => return None,
        }
        match self.field(f, b"/Encoding")?.b {
            b"" | b"/StandardEncoding" => Some(false),
            b"/WinAnsiEncoding" => Some(true),
            _ => None,
        }
    }
}

fn literal(token: &[u8]) -> Option<Vec<u8>> {
    if token.len() > 32768 {
        return None;
    }
    let mut out = Vec::new();
    if let Some(s) = token.strip_prefix(b"(").and_then(|x| x.strip_suffix(b")")) {
        let mut it = s.iter().copied().peekable();
        while let Some(ch) = it.next() {
            if ch != b'\\' {
                out.push(ch);
                continue;
            }
            match it.next()? {
                b'\r' => {
                    it.next_if_eq(&b'\n');
                }
                b'\n' => {}
                c @ b'0'..=b'7' => {
                    let mut n = c - b'0';
                    for _ in 0..2 {
                        let Some(next) = it.next_if(|d| (b'0'..=b'7').contains(d)) else {
                            break;
                        };
                        n = (n << 3) | (next - b'0');
                    }
                    out.push(n);
                }
                b'n' | b'r' | b't' | b'b' | b'f' => return None,
                c => out.push(c),
            }
        }
    } else {
        let h = token.strip_prefix(b"<")?.strip_suffix(b">")?;
        let mut high = None;
        for &c in h {
            if white(c) {
                continue;
            }
            let n = char::from(c).to_digit(16)? as u8;
            if let Some(hi) = high.take() {
                out.push(hi | n)
            } else {
                high = Some(n << 4)
            }
        }
        if let Some(hi) = high {
            out.push(hi)
        }
    }
    Some(out)
}

fn append(text: &mut String, run: &[u8], ansi: bool) -> Option<()> {
    const SPECIAL: [char; 32] = [
        '€', '\0', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\0', 'Ž', '\0', '\0',
        '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\0', 'ž', 'Ÿ',
    ];
    for c in literal(run)? {
        if c < 32 || matches!(c, 127 | 160 | 173) || (!ansi && (c >= 128 || c == 39 || c == 96)) {
            return None;
        }
        let val = if (128..160).contains(&c) {
            SPECIAL[(c - 128) as usize]
        } else {
            char::from(c)
        };
        if val == '\0' {
            return None;
        }
        text.push(val);
    }
    (text.len() <= TEXT).then_some(())
}

// PDF numbers do not permit exponents. Fixed point keeps coordinate comparisons
// exact for the subset accepted here.
fn scalar(token: &[u8]) -> Option<i64> {
    let (sign, b) = match token {
        [b'-', rest @ ..] => (-1, rest),
        [b'+', rest @ ..] => (1, rest),
        _ => (1, token),
    };
    let mut mantissa = 0i64;
    let mut digits = 0;
    let mut scale = None;
    for c in b {
        match c {
            b'.' if scale.is_none() => scale = Some(digits),
            b'0'..=b'9' => {
                digits += 1;
                if digits > 12 {
                    return None;
                }
                mantissa = mantissa * 10 + i64::from(c - b'0')
            }
            _ => return None,
        }
    }
    let places = digits - scale.unwrap_or(digits);
    if digits == 0 || places > 6 {
        return None;
    }
    Some(sign * mantissa * 10i64.pow(6 - places))
}

impl<'a> File<'a> {
    fn operators(&self, mut s: &[u8], res: Obj<'a>, text: &mut String) -> Option<()> {
        let (mut active, mut placed, mut emitted) = (false, false, false);
        let (mut y, mut lead, mut depth) = (0i64, 0i64, 0);
        let (mut font, mut last) = (None, None);
        let mut args = Vec::with_capacity(6);
        while !skip(s).is_empty() {
            let op = self.token(&mut s)?;
            if matches!(op[0], b'/' | b'(' | b'<') || scalar(op).is_some() {
                if args.len() >= 6 {
                    return None;
                }
                args.push(op);
                continue;
            }
            if !emitted && matches!(op, b"Tj" | b"[") {
                if last.is_some_and(|prev| prev <= y) {
                    return None;
                }
                last = Some(y);
            }
            match (op, args.as_slice()) {
                (b"BT", []) if !active => {
                    active = true;
                    font = None;
                    placed = false;
                    lead = 0;
                    y = 0;
                }
                (b"ET", []) if active => active = false,
                (b"q", []) if !active && depth < 32 => depth += 1,
                (b"Q", []) if !active && depth > 0 => depth -= 1,
                (b"Tf", [key, size]) if active && scalar(size)? > 0 => {
                    font = Some(self.ansi(res, key)?)
                }
                (b"TL", [v]) if active && scalar(v)? > 0 => lead = scalar(v)?,
                (b"Tm" | b"cm", [a, b, c, d, x, h]) if active == (op == b"Tm") => {
                    if [scalar(a)?, scalar(b)?, scalar(c)?, scalar(d)?] != [1000000, 0, 0, 1000000]
                    {
                        return None;
                    }
                    y = scalar(h)?;
                    if (scalar(x)? != 0 || y != 0) && !active {
                        return None;
                    }
                    placed = active;
                }
                (b"Td" | b"TD", [x, h]) if active => {
                    scalar(x)?;
                    let dy = scalar(h)?;
                    if emitted && dy >= 0 {
                        return None;
                    }
                    y = y.checked_add(dy)?;
                    if op == b"TD" {
                        lead = -dy
                    }
                    placed = true;
                }
                (b"T*", []) if active && lead > 0 => y = y.checked_sub(lead)?,
                (b"Tj", [s]) if active && placed => {
                    append(text, s, font?)?;
                    emitted = true
                }
                (b"[", []) if active && placed => {
                    loop {
                        let run = self.token(&mut s)?;
                        if run == b"]" {
                            break;
                        }
                        if run == b"0" {
                            continue;
                        }
                        append(text, run, font?)?;
                        emitted = true;
                    }
                    if self.token(&mut s)? != b"TJ" {
                        return None;
                    }
                }
                _ => return None,
            }
            if emitted && matches!(op, b"Td" | b"TD" | b"Tm" | b"cm" | b"T*") {
                text.push('\n');
                emitted = false
            }
            args.clear();
        }
        if emitted {
            text.push('\n')
        }
        (!active && depth == 0 && args.is_empty()).then_some(())
    }
}

fn inflate(raw: &[u8], cap: usize) -> Option<Vec<u8>> {
    let mut decoder = DecompressorOxide::new();
    let flags = TINFL_FLAG_PARSE_ZLIB_HEADER | TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
    let mut out = vec![0; cap.min(4096)];
    let (mut start, mut written) = (0, 0);
    loop {
        let (status, input, output) =
            decompress(&mut decoder, &raw[start..], &mut out, written, flags);
        start += input;
        written += output;
        match status {
            TINFLStatus::Done if start == raw.len() => {
                out.truncate(written);
                return Some(out);
            }
            TINFLStatus::HasMoreOutput if out.len() < cap => {
                out.resize((2 * out.len()).min(cap), 0)
            }
            _ => return None,
        }
    }
}

struct Window {
    first: usize,
    last: usize,
    page: usize,
    text: bool,
    input: usize,
    decoded: usize,
    out: Pdf,
}
impl<'a> File<'a> {
    fn page_text(&self, node: Obj<'a>, res: Obj<'a>, win: &mut Window) -> Option<()> {
        if res.b.is_empty() {
            return None;
        }
        let stream = self.single(self.field(node, b"/Contents")?)?;
        for k in [
            b"/F".as_slice(),
            b"/FFilter",
            b"/DecodeParms",
            b"/FDecodeParms",
        ] {
            if !self.field(stream, k)?.b.is_empty() {
                return None;
            }
        }
        let len = number(self.field(stream, b"/Length")?.b)?;
        let filter = self.single(self.field(stream, b"/Filter")?)?;
        let mut s = stream.tail;
        if self.token(&mut s)? != b"stream" {
            return None;
        }
        s = s.strip_prefix(b"\r").unwrap_or(s).strip_prefix(b"\n")?;
        win.input = win.input.checked_sub(len)?;
        let (raw, mut rest) = s.split_at_checked(len)?;
        if self.token(&mut rest)? != b"endstream" || self.token(&mut rest)? != b"endobj" {
            return None;
        }
        let cap = win.decoded.min(2 << 20);
        let owned;
        let body = match filter.b {
            b"" if raw.len() <= cap => raw,
            b"/FlateDecode" => {
                owned = inflate(raw, cap)?;
                &owned
            }
            _ => return None,
        };
        win.decoded -= body.len();
        self.operators(body, res, &mut win.out.text)?;
        win.out.text.push('\x0c');
        (win.out.text.len() <= TEXT).then_some(())
    }
    fn visit(&self, node: Obj<'a>, mut res: Obj<'a>, depth: u8, win: &mut Window) -> Option<()> {
        if depth > 32 {
            return None;
        }
        let leaf = match self.field(node, b"/Type")?.b {
            b"/Page" => true,
            b"/Pages" => false,
            _ => return None,
        };
        if leaf {
            win.page += 1;
            if win.page < win.first || win.page > win.last {
                return Some(());
            }
        }
        if win.text {
            if !matches!(self.field(node, b"/Rotate")?.b, b"" | b"0") {
                return None;
            }
            let local = self.field(node, b"/Resources")?;
            if !local.b.is_empty() {
                res = local
            }
            if leaf {
                self.page_text(node, res, win)?
            }
        }
        let items = self.field(node, if leaf { b"/Annots" } else { b"/Kids" })?;
        if leaf && matches!(items.b, b"" | b"null") {
            return Some(());
        }
        let mut p = items.b.strip_prefix(b"[")?;
        loop {
            let v = self.value(&mut p)?;
            if v.b == b"]" {
                break;
            }
            let target = self.resolve(v)?;
            if leaf {
                self.link(target, &mut win.out)?;
            } else {
                self.visit(target, res, depth + 1, win)?;
                if win.page > win.last || (!win.text && win.page == win.last) {
                    break;
                }
            }
        }
        Some(())
    }
}

pub(super) fn parse(data: &[u8], first: usize, count: usize, text: bool) -> Option<Pdf> {
    if data.len() > 16 << 20
        || !data.starts_with(b"%PDF-")
        || !(1..=1_000_000).contains(&first)
        || !(1..=512).contains(&count)
    {
        return None;
    }
    let at = data.windows(9).rposition(|s| s == b"startxref")?;
    let mut f = File {
        data,
        refs: Vec::new(),
        fuel: Cell::new(8 << 20),
    };
    let mut tail = &data[at + 9..];
    let offset = number(f.token(&mut tail)?)?;
    if offset >= at || (text && tail.trim_ascii() != b"%%EOF") {
        return None;
    }
    let mut s = &data[offset..at];
    if f.token(&mut s)? != b"xref" || number(f.token(&mut s)?)? != 0 {
        return None;
    }
    let n = number(f.token(&mut s)?)?;
    if n > 100_000 {
        return None;
    }
    for _ in 0..n {
        let off = number(f.token(&mut s)?)?;
        let generation = number(f.token(&mut s)?)?;
        if generation > 65535 {
            return None;
        }
        match f.token(&mut s)? {
            b"n" if off < offset => f.refs.push((off, generation)),
            b"f" => f.refs.push((0, generation)),
            _ => return None,
        }
    }
    if f.token(&mut s)? != b"trailer" {
        return None;
    }
    let trailer = f.value(&mut s)?;
    if !s.trim_ascii().is_empty() {
        return None;
    }
    for key in [b"/Encrypt".as_slice(), b"/Prev", b"/XRefStm"] {
        if !f.field(trailer, key)?.b.is_empty() {
            return None;
        }
    }
    let root = f.field(trailer, b"/Root")?;
    if !f.field(root, b"/URI")?.b.is_empty() {
        return None;
    }
    let tree = f.field(root, b"/Pages")?;
    let mut win = Window {
        first,
        last: first + count - 1,
        page: 0,
        text,
        input: 8 << 20,
        decoded: TEXT,
        out: Pdf::default(),
    };
    f.visit(tree, Obj::default(), 0, &mut win)?;
    if text {
        if number(f.field(trailer, b"/Size")?.b)? != n
            || f.field(root, b"/Type")?.b != b"/Catalog"
            || !f.field(root, b"/AcroForm")?.b.is_empty()
        {
            return None;
        }
        let total = number(f.field(tree, b"/Count")?.b)?;
        if first > total || total > 1_000_000 || win.page != total.min(win.last + 1) {
            return None;
        }
        win.out.truncated = total > win.last;
    }
    Some(win.out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use miniz_oxide::deflate::compress_to_vec_zlib;
    use std::io::Write;

    // Include a reused stream, inherited resources, and an unreachable object.
    fn specimen(body: &[u8], attrs: &str, font: &str) -> Vec<u8> {
        let mut data = b"%PDF-1.5\n".to_vec();
        let mut refs = String::from("xref\n0 10\n0000000000 65535 f \n");
        for (i, obj) in [
            "<< /Type /Catalog /Pages 2 0 R >>",
            "<< /Type /Pages /Resources << /Font << /F1 5 0 R >> >> /Kids [3 0 R 4 0 R] /Count 2 >>",
            "<< /Type /Page /Parent 2 0 R /Contents [6 0 R] /Annots [7 0 R 8 0 R 7 0 R] >>",
            "<< /Type /Page /Parent 2 0 R /Contents 6 0 R /Annots [<< /Subtype /Link /A << /S /URI /URI <68747470733a2f2f622e636f> >> >>] >>",
            &format!("<< /Type /Font {font} >>"),
            &format!("<< /Length {} {attrs} >>\nstream",body.len()),
            r"<< /Subtype /Link /A << /S /URI /URI (https://a.co/\050one\051) >> >>",
            "<< /Subtype /Link /A << /S /GoToR /F << /F (old.txt) /UF <FEFF0061002E007000640066> >> >> >>",
            "<< /Subtype /Link /A << /S /URI /URI (https://ignore.example) >> >>",
        ].iter().enumerate(){
            refs.push_str(&format!("{:010} 00000 n \n",data.len()));
            writeln!(&mut data,"{} 0 obj\n{obj}",i+1).unwrap();
            if i==5{
                data.extend_from_slice(body);
                data.extend_from_slice(b"\nendstream\n");
            }
            data.extend_from_slice(b"endobj\n");
        }
        let off = data.len();
        writeln!(
            &mut data,
            "{refs}trailer << /Root 1 0 R /Size 10 >>\nstartxref\n{off}\n%%EOF"
        )
        .unwrap();
        data
    }

    const FACE: &str = "/Subtype /Type1 /BaseFont /Helvetica";
    const BODY: &str = "BT /F1 12 Tf 50 500 Td (visible) Tj ET";

    #[test]
    fn inherited_fonts_pages_and_selected_annotations() {
        let body=br"q BT /F1 12 Tf 14 TL 1 0 0 1 50 600 Tm (Caf\351 \24327) Tj T* [(Two) 0 <2072756e73>] TJ ET Q";
        let font = format!("{FACE} /Encoding /WinAnsiEncoding");
        let plain = specimen(body, "", &font);
        let zipped = specimen(
            &compress_to_vec_zlib(body, 6),
            "/Filter [ /FlateDecode ]",
            &font,
        );
        let a = parse(&plain, 1, 1, true).unwrap();
        let b = parse(&zipped, 2, 1, true).unwrap();
        let both = parse(&zipped, 1, 256, true).unwrap();
        assert_eq!(a.text, "Café £27\nTwo runs\n\x0c");
        assert_eq!(a.text, b.text);
        assert_eq!(a.links, ["https://a.co/(one)", "a.pdf"]);
        assert_eq!(b.links, ["https://b.co"]);
        assert!(a.truncated && !b.truncated && !both.truncated);
        assert_eq!(both.text, a.text.repeat(2));
        assert_eq!(parse(&plain, 1, 2, false).unwrap().links, both.links);
        assert!(parse(&plain, 3, 1, true).is_none());
        assert!(parse(&plain, usize::MAX, 1, true).is_none());
        assert!(parse(&plain, 1, 0, true).is_none());
    }

    #[test]
    fn unsupported_layout_font_and_filters_delegate_whole_document() {
        for suffix in [
            " /Img Do",
            " BT /F1 12 Tf 50 500 Td (overlap) Tj ET",
            " BT /F1 12 Tf 50 400 Td [(ambiguous) -500 (gap)] TJ ET",
            " BT /F1 12 Tf 50 400 Td 3 Tr (hidden) Tj ET",
            r" BT /F1 12 Tf 50 400 Td (\376\377\000A) Tj ET",
            " BT /F1 12 Tf 50 400 Td (unclosed",
            " BT /F1 12 Tf 0 1 -1 0 40 40 Tm (rotated) Tj ET",
        ] {
            let data = specimen(format!("{BODY}{suffix}").as_bytes(), "", FACE);
            assert!(parse(&data, 1, 1, true).is_none(), "{suffix}");
            assert_eq!(parse(&data, 1, 1, false).unwrap().links.len(), 2);
        }
        for font in [
            "/Subtype /Type0 /BaseFont /Helvetica",
            "/Subtype /Type1 /BaseFont /Symbol",
            &format!("{FACE} /ToUnicode 6 0 R"),
            &format!("{FACE} /Encoding << /Differences [32 /space] >>"),
            &format!("{FACE} /BaseFont /Courier"),
        ] {
            assert!(parse(&specimen(BODY.as_bytes(), "", font), 1, 1, true).is_none());
        }
        for attrs in [
            "/F (external)",
            "/Filter /LZWDecode",
            "/Length 8",
            "/DecodeParms << >>",
        ] {
            assert!(parse(&specimen(BODY.as_bytes(), attrs, FACE), 1, 1, true).is_none());
        }
    }

    #[test]
    fn bounded_inflate_rejects_trailing_and_corrupt_streams() {
        for len in [1, 36, 4096, 8193, 1 << 16] {
            let data = vec![b'x'; len];
            let mut packed = compress_to_vec_zlib(&data, 6);
            assert!(inflate(&packed, len - 1).is_none());
            assert_eq!(inflate(&packed, len).unwrap(), data);
            packed.push(0);
            assert!(inflate(&packed, len).is_none());
        }
        assert!(inflate(b"broken", 128).is_none());
    }

    #[test]
    fn malformed_xrefs_cycles_and_unpaired_utf16_are_rejected() {
        let source = String::from_utf8(specimen(BODY.as_bytes(), "", FACE)).unwrap();
        for (needle, replacement) in [
            ("/Kids [3", "/Kids [2"),
            ("/Size 10", "/Prev 10"),
            ("/Root 1", "/Root 9"),
            ("00000 n", "00001 n"),
        ] {
            let data = source.replacen(needle, replacement, 1);
            assert!(parse(data.as_bytes(), 1, 1, true).is_none());
        }
        let malformed = source.replace("FEFF0061002E007000640066", "FEFFD800                ");
        assert!(parse(malformed.as_bytes(), 1, 1, false).is_none());
        assert!(parse(b"%PDF-1.7\nstartxref\n18446744073709551615", 1, 1, true).is_none());
        assert!(literal(b"<0G>").is_none());
        assert!(literal(br"(x\)").is_none());
    }

    #[test]
    fn truncated_inputs_and_single_byte_damage_never_panic() {
        let mut data = specimen(BODY.as_bytes(), "", FACE);
        for i in 0..data.len() {
            let _ = parse(&data[..i], 1, 2, true);
            let save = data[i];
            data[i] = 0xff;
            let _ = parse(&data, 1, 2, true);
            data[i] = save;
        }
    }
}
