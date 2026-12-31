//! A cold snapshot has independent frames. A graph client never reads page
//! bodies or search postings. Changes publish by rename under a writer lock.
use crate::{Result, Stamp, bad, check};
use serde::{Deserialize, Serialize};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 8] = b"TAORS005";
pub const HEADER: usize = 0;
pub const NAMES: usize = 1;
pub const GRAPH: usize = 2;
pub const SYMBOLS: usize = 3;
pub const TERMS: usize = 4;
pub const EVIDENCE: usize = 5;
pub const META: usize = 6;
pub const PAGES: usize = 7;
const MAX: usize = 384 << 20;
const PREFIX: usize = 16;
const LIMIT: usize = 2048;

#[derive(Serialize, Deserialize, Default)]
pub struct Header {
    pub root: String,
    pub mode: String,
    pub generation: u128,
    pub files: usize,
    pub md: usize,
    pub pdfs: usize,
    pub unreadable: Vec<u32>,
    pub pdf_issues: Vec<(u32, u8)>,
    pub pdf_pages: usize,
    pub ocr_pages: usize,
    pub pdf_blank: usize,
    pub ocr_indexed: usize,
    pub local: bool,
    pub readable: usize,
    pub truncated: usize,
    pub unprocessed: usize,
    pub edges: usize,
    pub issues: usize,
    pub mentions: usize,
    pub terms: usize,
    pub postings: usize,
    pub control: Option<Stamp>,
}
#[derive(Default)]
pub struct Frame {
    bytes: Vec<u8>,
    len: u32,
}
impl Frame {
    pub fn pack(raw: &[u8], level: i32) -> Result<Self> {
        check(raw.len() <= MAX)?;
        Ok(Self {
            bytes: zstd::bulk::compress(raw, level)?,
            len: raw.len() as u32,
        })
    }
    // Stream repetitive evidence into a single window. Keeping the whole
    // JSON serialization beside every parsed link dominated the cold peak.
    pub fn sequence<T: Serialize>(items: impl Iterator<Item = T>, level: i32) -> Result<Self> {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), level)?;
        let mut row = Vec::with_capacity(8192);
        let mut total = 2usize;
        encoder.write_all(b"[")?;
        for (i, item) in items.enumerate() {
            row.clear();
            if i != 0 {
                row.push(b',');
            }
            serde_json::to_writer(&mut row, &item)?;
            total += row.len();
            check(total <= MAX)?;
            encoder.write_all(&row)?;
        }
        encoder.write_all(b"]")?;
        Ok(Self {
            bytes: encoder.finish()?,
            len: total as u32,
        })
    }
    fn entry(&self) -> [u32; 3] {
        [
            self.bytes.len() as u32,
            self.len,
            crc32fast::hash(&self.bytes),
        ]
    }
}

fn take32(bytes: &mut &[u8]) -> Result<u32> {
    let (n, tail) = bytes.split_at_checked(4).ok_or_else(bad)?;
    *bytes = tail;
    Ok(u32::from_le_bytes(n.try_into().map_err(|_| bad())?))
}
pub fn sibling(p: &Path, suffix: &str) -> PathBuf {
    let mut name = p.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}
pub fn reader(p: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW_ANY | libc::O_NONBLOCK)
        .open(p)?;
    check(f.metadata()?.is_file())?;
    Ok(f)
}
pub fn lock(path: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW_ANY | libc::O_NONBLOCK)
        .open(sibling(path, ".lock"))?;
    check(f.metadata()?.is_file())?;
    f.try_lock()?;
    Ok(f)
}
pub fn atomic(path: &Path, write: impl FnOnce(&mut File) -> Result<()>) -> Result<()> {
    let tmp = sibling(path, &format!(".{}.partial", std::process::id()));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW_ANY)
        .open(&tmp)?;
    let result = write(&mut file)
        .and_then(|_| file.sync_all())
        .and_then(|_| std::fs::rename(&tmp, path));
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}
// Stable content identity keeps a delta bound to the exact base it modifies.
pub fn generation(header: &Header, frames: &[Frame]) -> Result<u128> {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    serde_json::to_vec(header)?.hash(&mut h);
    for f in frames {
        f.bytes.hash(&mut h);
    }
    Ok(h.finish() as u128)
}
pub fn commit(path: &Path, frames: &[Frame]) -> Result<()> {
    check(frames.len() <= LIMIT)?;
    let mut table = Vec::with_capacity(frames.len() * 12);
    for frame in frames {
        for n in frame.entry() {
            table.extend(n.to_le_bytes());
        }
    }
    atomic(path, |f| {
        f.write_all(MAGIC)?;
        f.write_all(&(frames.len() as u32).to_le_bytes())?;
        f.write_all(&crc32fast::hash(&table).to_le_bytes())?;
        f.write_all(&table)?;
        for frame in frames {
            f.write_all(&frame.bytes)?;
        }
        Ok(())
    })
}
struct Section {
    at: u64,
    size: usize,
    raw: usize,
    crc: u32,
}
pub struct Store {
    file: File,
    dir: Vec<Section>,
    pub head: Header,
    page_refs: std::sync::OnceLock<Vec<u8>>,
}
impl Store {
    pub fn open(path: &Path, root: &Path) -> Result<Self> {
        let file = reader(path)?;
        let mut pre = [0; PREFIX];
        file.read_exact_at(&mut pre, 0)?;
        check(&pre[..8] == MAGIC)?;
        let mut rest = &pre[8..];
        let n = take32(&mut rest)? as usize;
        check((PAGES + 1..=LIMIT).contains(&n))?;
        let mut table = vec![0; n * 12];
        file.read_exact_at(&mut table, PREFIX as u64)?;
        check(crc32fast::hash(&table) == take32(&mut rest)?)?;
        let mut at = (PREFIX + table.len()) as u64;
        let mut rest = &table[..];
        let mut dir = Vec::with_capacity(n);
        for _ in 0..n {
            let size = take32(&mut rest)? as usize;
            let raw = take32(&mut rest)? as usize;
            let crc = take32(&mut rest)?;
            check(size <= MAX + MAX / 8 && raw <= MAX)?;
            dir.push(Section { at, size, raw, crc });
            at += size as u64;
        }
        check(at == file.metadata()?.len() && dir[0].raw <= 64 << 20)?;
        let mut store = Self {
            file,
            dir,
            head: Header::default(),
            page_refs: Default::default(),
        };
        store.head = serde_json::from_slice(&store.read(HEADER)?)?;
        check(Path::new(&store.head.root) == root && store.head.files <= 2_000_000)?;
        let h = &store.head;
        check(
            h.pdf_pages <= 512
                && h.ocr_pages <= h.pdf_pages
                && h.md <= h.files
                && h.readable <= h.pdfs
                && h.pdfs <= h.files
                && h.unprocessed <= h.pdfs
                && h.unreadable.iter().all(|&i| (i as usize) < h.files)
                && h.pdf_issues
                    .iter()
                    .all(|&(i, b)| (i as usize) < h.files && matches!(b, 1 | 2 | 4 | 6))
                && h.unreadable.windows(2).all(|p| p[0] < p[1])
                && h.pdf_issues.windows(2).all(|p| p[0].0 < p[1].0),
        )?;
        Ok(store)
    }
    // Every search needs to know which PDF hits contain unverified text.
    // Keep only the directory between requests, never whole decoded PDFs.
    pub fn page_directory(&self) -> Result<(&[u8], usize)> {
        if self.page_refs.get().is_none() {
            let refs = self.read(PAGES)?;
            check(refs.len() == 12 * self.head.files)?;
            let _ = self.page_refs.set(refs);
        }
        Ok((
            self.page_refs.get().ok_or_else(bad)?,
            self.dir.len() - PAGES,
        ))
    }
    pub fn sections(&self) -> Vec<usize> {
        self.dir.iter().map(|x| x.size).collect()
    }
    pub fn read(&self, id: usize) -> Result<Vec<u8>> {
        let sec = self.dir.get(id).ok_or_else(bad)?;
        let mut buf = vec![0; sec.size];
        self.file.read_exact_at(&mut buf, sec.at)?;
        check(crc32fast::hash(&buf) == sec.crc)?;
        let out = zstd::bulk::decompress(&buf, sec.raw)?;
        check(out.len() == sec.raw)?;
        Ok(out)
    }
    pub fn inventory(&self) -> Result<(Vec<String>, Vec<Stamp>)> {
        let bytes = self.read(NAMES)?;
        let mut raw = &bytes[..];
        let n = self.head.files;
        check(n <= raw.len() / 37)?;
        let mut paths: Vec<String> = Vec::with_capacity(n);
        let mut stamps = Vec::with_capacity(n);
        for _ in 0..n {
            let len = take32(&mut raw)? as usize;
            let (item, tail) = raw.split_at_checked(len).ok_or_else(bad)?;
            let p = std::str::from_utf8(item).map_err(|_| bad())?;
            check(valid_name(p) && paths.last().is_none_or(|prev| prev.as_str() < p))?;
            paths.push(p.to_owned());
            raw = tail;
            let (item, tail) = raw.split_first_chunk::<32>().ok_or_else(bad)?;
            let (words, _) = item.as_chunks::<8>();
            stamps.push(Stamp(std::array::from_fn(|i| u64::from_le_bytes(words[i]))));
            raw = tail;
        }
        check(raw.is_empty())?;
        Ok((paths, stamps))
    }
}
pub fn names(paths: &[String], stamps: &[Stamp]) -> Result<Frame> {
    let mut bytes = Vec::with_capacity(paths.len() * 72);
    for (p, st) in paths.iter().zip(stamps) {
        bytes.extend((p.len() as u32).to_le_bytes());
        bytes.extend(p.as_bytes());
        for num in st.0 {
            bytes.extend(num.to_le_bytes());
        }
    }
    Frame::pack(&bytes, 2)
}

// Check eight bytes at once. A forbidden segment must begin with a
// slash followed by slash or dot (including the implicit leading slash).
// Those two ASCII bytes differ only in their low bit. Keep the previous
// byte across chunks and check candidate paths exactly before rejecting.
fn valid_name(p: &str) -> bool {
    // The classic zero-byte test. Only the all-zero vs nonzero result matters.
    fn zeroes(x: u64) -> u64 {
        x.wrapping_sub(0x0101010101010101) & !x & 0x8080808080808080
    }
    let b = p.as_bytes();
    if b.is_empty() || b.ends_with(b"/") {
        return false;
    }
    let (full, rest) = b.as_chunks::<8>();
    let mut prev = b'/';
    let mut suspect = 0;
    for bytes in full {
        let x = u64::from_le_bytes(*bytes);
        let before = (x << 8) | u64::from(prev);
        let slash = before ^ 0x2f2f2f2f2f2f2f2f;
        let dot_or_slash = (x ^ 0x2e2e2e2e2e2e2e2e) & 0xfefefefefefefefe;
        suspect |= zeroes(x) | zeroes(slash | dot_or_slash);
        prev = bytes[7];
    }
    for &byte in rest {
        if byte == 0 || (prev == b'/' && matches!(byte, b'.' | b'/')) {
            suspect = 1;
            break;
        }
        prev = byte;
    }
    suspect == 0
        || (p != ".taoignore"
            && !p.contains('\0')
            && !p
                .split('/')
                .any(|s| matches!(s, "" | "." | ".." | ".git" | ".obsidian" | ".tao")))
}

#[cfg(test)]
mod name_tests {
    use super::valid_name;
    #[test]
    fn inventory_paths() {
        for pad in 0..24 {
            let mut prefix = "a".repeat(pad);
            if pad > 0 {
                prefix.push('/');
            }
            for suffix in [
                "",
                "/a",
                ".",
                "..",
                ".git",
                ".obsidian",
                ".tao",
                "a//b",
                "a/",
                "a/..",
                "./b",
                ".git/c",
                ".obsidian/c",
                ".tao/c",
                "abcd\0efg",
                "a/b\0",
            ] {
                assert!(!valid_name(&format!("{prefix}{suffix}")));
            }
            for suffix in [
                "a",
                ".gitignore",
                ".config/b",
                "a/...",
                "a/.taoignore",
                "é/🌏",
            ] {
                assert!(valid_name(&format!("{prefix}{suffix}")));
            }
            assert_eq!(valid_name(&format!("{prefix}.taoignore")), pad > 0);
        }
    }
}
