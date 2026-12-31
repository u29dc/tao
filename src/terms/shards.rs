//! TRS1 wraps the TRM1 directory with independently compressed ranges of
//! whole dictionary blocks. Explicit byte offsets stay relative to the
//! canonical TRM1 stream, which dump-terms reconstructs exactly.
use super::{BLOCK, HEADER, MAGIC, Table, alternatives, field, invalid, lower, number, put, words};
use std::io::Result;

const PACKED: &[u8; 4] = b"TRS1";
const TARGET: usize = 64 << 10;
const MAX: usize = 384 << 20;

pub fn pack(raw: &[u8]) -> Result<Vec<u8>> {
    let table = Table::open(raw)?;
    if raw.len() < TARGET * 2 {
        return Ok(raw.to_vec());
    }
    let mut out = raw[..table.offset(0)?].to_vec();
    out[..4].copy_from_slice(PACKED);
    let mut begin = 0;
    let mut codec = zstd::bulk::Compressor::new(4)?;
    while begin < table.blocks {
        let start = table.offset(begin)?;
        let mut end = begin + 1;
        while end < table.blocks && table.offset(end)? < start + TARGET {
            end += 1;
        }
        let body = raw.get(start..table.offset(end)?).ok_or_else(invalid)?;
        let first = field(&mut &body[..])?;
        let packed = codec.compress(body)?;
        put(&mut out, end);
        put(&mut out, first.len());
        out.extend_from_slice(first);
        put(&mut out, packed.len());
        out.extend_from_slice(&packed);
        begin = end;
    }
    Ok(out)
}

pub fn unpack(bytes: &[u8]) -> Result<Vec<u8>> {
    select(bytes, None)
}

pub fn sharded(bytes: &[u8]) -> bool {
    bytes.starts_with(PACKED)
}

struct Shard<'a> {
    begin: usize,
    end: usize,
    first: &'a [u8],
    payload: &'a [u8],
    keep: bool,
}

pub fn select(bytes: &[u8], query: Option<&str>) -> Result<Vec<u8>> {
    if !sharded(bytes) {
        Table::open(bytes)?;
        return Ok(bytes.to_vec());
    }
    let table = Table::directory(bytes)?;
    let mut tail = bytes.get(table.offset(0)?..).ok_or_else(invalid)?;
    let mut shards = vec![];
    let mut previous = &[][..];
    let mut start = 0;
    while start < table.blocks {
        let end = number(&mut tail)?;
        let first = field(&mut tail)?;
        if end <= start
            || end > table.blocks
            || first <= previous
            || table.offset(start)? >= table.offset(end)?
            || table.offset(end)? > MAX
            // Every non-final shard is at least TARGET bytes by construction.
            // Bound descriptor count even for malformed compressed inputs.
            || (end != table.blocks && table.offset(end)? - table.offset(start)? < TARGET)
        {
            return Err(invalid());
        }
        shards.push(Shard {
            begin: start,
            end,
            first,
            payload: field(&mut tail)?,
            keep: query.is_none(),
        });
        previous = first;
        start = end;
    }
    if !tail.is_empty() || shards.is_empty() {
        return Err(invalid());
    }
    if let Some(query) = query {
        for group in alternatives(query)? {
            for (word, star) in words(&lower(group)) {
                let lo = shards
                    .partition_point(|s| s.first <= word.as_bytes())
                    .saturating_sub(1);
                shards[lo].keep = true;
                if star || word.len() >= 3 {
                    for s in &mut shards[lo + 1..] {
                        if !s.first.starts_with(word.as_bytes()) {
                            break;
                        }
                        s.keep = true;
                    }
                }
            }
        }
    }
    shards.retain(|s| s.keep);
    let count = shards
        .iter()
        .map(|s| (s.end * BLOCK).min(table.terms) - s.begin * BLOCK)
        .sum::<usize>();
    let base = HEADER + 8 * (count.div_ceil(BLOCK) + 1);
    let mut out = Vec::with_capacity(base);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&table.docs.to_le_bytes());
    out.extend_from_slice(&(count as u32).to_le_bytes());
    out.resize(base, 0);
    let mut slot = HEADER;
    let mut codec = zstd::bulk::Decompressor::new()?;
    for s in shards {
        let from = table.offset(s.begin)?;
        let size = table.offset(s.end)? - from;
        let dst = out.len();
        out.resize(dst + size, 0);
        if codec.decompress_to_buffer(s.payload, &mut out[dst..])? != size
            || field(&mut &out[dst..])? != s.first
        {
            return Err(invalid());
        }
        for i in s.begin..s.end {
            let row = table.offset(i)?;
            let local = row.checked_sub(from).ok_or_else(invalid)?;
            if local >= size || row >= table.offset(i + 1)? {
                return Err(invalid());
            }
            out[slot..slot + 8].copy_from_slice(&((dst + local) as u64).to_le_bytes());
            slot += 8;
        }
    }
    let end = out.len() as u64;
    out[slot..slot + 8].copy_from_slice(&end.to_le_bytes());
    Table::open(&out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::terms::{build, counts, search};
    #[test]
    fn byte_identical_roundtrip_and_cross_shard_prefix() {
        let names: Vec<_> = (0..22_013)
            .map(|i| format!("longname-{i:08}-key{i:08}.md"))
            .collect();
        let raw = build(
            &names,
            &vec![String::new(); names.len()],
            &vec![None; names.len()],
        );
        let blob = pack(&raw).unwrap();
        assert!(sharded(&blob));
        assert_eq!(unpack(&blob).unwrap(), raw);
        for term in [
            "key",
            "key000100",
            "key000100 OR 00000000",
            "000 OR key000221",
            "missing",
            "a",
            "00000000 OR md",
        ] {
            let part = select(&blob, Some(term)).unwrap();
            assert!(counts(&part).is_ok());
            assert_eq!(
                search(&part, term, usize::MAX).unwrap(),
                search(&raw, term, usize::MAX).unwrap()
            );
        }
        for cut in [1, 9, 20, blob.len() / 2, blob.len() - 1] {
            assert!(unpack(&blob[..cut]).is_err());
        }
    }
}
