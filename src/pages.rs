//! Deduplicate by full equality, then group similar documents in bounded
//! compressed blocks. Decoding a page needs only its own block and directory.
use crate::{
    Pdf, Result, bad, check,
    store::{self, Frame, Store},
};
use std::{collections::HashMap, io::Write};

// Only the low bits address a frame. Tag new directory entries so a
// legacy untagged record cannot silently lose its OCR warning.
const OCR: u32 = 1 << 31;
const KNOWN: u32 = 1 << 30;
const BLOCK: u32 = !(KNOWN | OCR);

fn tagged(block: u32, doc: &Pdf) -> u32 {
    block | KNOWN | if doc.ocr.is_empty() { 0 } else { OCR }
}

type Ref = (u32, u32, u32);
pub fn pack(pdfs: &[Option<Pdf>]) -> Result<Vec<Frame>> {
    let mut frames = vec![Frame::default()];
    let mut map: HashMap<&Pdf, Ref> = HashMap::new();
    let mut raw = Vec::new();
    let mut refs = Vec::new();
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    for doc in pdfs {
        let key = if let Some(d) = doc {
            if let Some(loc) = map.get(d) {
                *loc
            } else {
                if raw.len() >= (4 << 20) {
                    chunks.push(std::mem::take(&mut raw));
                }
                let start = raw.len() as u32;
                serde_json::to_writer(&mut raw, d)?;
                let r = (tagged(chunks.len() as u32 + 1, d), start, raw.len() as u32);
                map.insert(d, r);
                r
            }
        } else {
            (0, 0, 0)
        };
        for x in [key.0, key.1, key.2] {
            refs.write_all(&x.to_le_bytes())?;
        }
    }
    if !raw.is_empty() {
        chunks.push(raw);
    }
    frames[0] = Frame::pack(&refs, 3)?;
    for batch in chunks.chunks(6) {
        std::thread::scope(|s| -> Result<()> {
            let jobs: Vec<_> = batch
                .iter()
                .map(|c| s.spawn(move || Frame::pack(c, 10)))
                .collect();
            for j in jobs {
                frames.push(j.join().map_err(|_| bad())??);
            }
            Ok(())
        })?;
    }
    Ok(frames)
}
pub struct Pages<'a> {
    store: &'a Store,
    refs: &'a [u8],
    block_limit: usize,
    cached: HashMap<usize, Vec<u8>>,
}
impl<'a> Pages<'a> {
    pub fn open(store: &'a Store) -> Result<Self> {
        let (refs, block_limit) = store.page_directory()?;
        Ok(Self {
            store,
            refs,
            block_limit,
            cached: HashMap::new(),
        })
    }
    fn entry(&self, id: usize) -> Result<Ref> {
        check(id < self.store.head.files)?;
        let bytes = self.refs.get(12 * id..12 * id + 12).ok_or_else(bad)?;
        let value = |i| u32::from_le_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]);
        let (tag, a, b) = (value(0), value(4), value(8));
        check(
            (tag == 0 && a == 0 && b == 0)
                || ((1..self.block_limit).contains(&((tag & BLOCK) as usize))
                    && a < b
                    && (tag & OCR == 0 || tag & KNOWN != 0)),
        )?;
        Ok((tag, a, b))
    }

    pub fn has_ocr(&mut self, id: usize) -> Result<bool> {
        let (tag, _, _) = self.entry(id)?;
        if tag == 0 || tag & KNOWN != 0 {
            return Ok(tag & OCR != 0);
        }
        Ok(self.get(id)?.is_some_and(|doc| !doc.ocr.is_empty()))
    }

    pub fn get(&mut self, id: usize) -> Result<Option<Pdf>> {
        let (tag, start, end) = self.entry(id)?;
        if tag == 0 {
            return Ok(None);
        }
        let block = (tag & BLOCK) as usize;
        if !self.cached.contains_key(&block) {
            if self.cached.len() >= 16 {
                self.cached.clear();
            }
            self.cached
                .insert(block, self.store.read(store::PAGES + block)?);
        }
        let slice = self
            .cached
            .get(&block)
            .and_then(|b| b.get(start as usize..end as usize))
            .ok_or_else(bad)?;
        let doc: Pdf = serde_json::from_slice(slice)?;
        check(tag & KNOWN == 0 || tag == tagged(block as u32, &doc))?;
        Ok(Some(doc))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ocr_labels_preserve_block_numbers() {
        for block in [1, 2, 2047] {
            for layers in [
                vec![],
                vec![String::new()],
                vec![String::new(), "scan".to_owned()],
            ] {
                let doc = Pdf {
                    ocr: layers,
                    ..Pdf::default()
                };
                let tag = tagged(block, &doc);
                assert_eq!(tag & BLOCK, block);
                assert_ne!(tag & KNOWN, 0);
                assert_eq!(tag & OCR != 0, !doc.ocr.is_empty());
            }
        }
    }
}
