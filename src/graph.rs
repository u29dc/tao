//! Only the forward graph is persisted. Its transpose is a linear counting
//! sort over checked document IDs. Each direction uses two flat allocations.
mod audit;
mod query;
mod rank;
mod topology;

use crate::index::{Change, Evidence};
use crate::{Result, bad, check, store::Frame};
pub use query::run;
use std::collections::BTreeMap;
use std::ops::Index;
use std::sync::OnceLock;

pub struct Rows {
    offsets: Vec<usize>,
    ids: Vec<u32>,
}

impl Index<usize> for Rows {
    type Output = [u32];
    fn index(&self, i: usize) -> &Self::Output {
        &self.ids[self.offsets[i]..self.offsets[i + 1]]
    }
}
pub struct Graph {
    pub out: Rows,
    pub incoming: Rows,
    evidence: OnceLock<Vec<Evidence>>,
}
pub fn pack(rows: &[Vec<u32>]) -> Result<Frame> {
    let mut body = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        body.extend((row.len() as u32).to_le_bytes());
        for &id in row {
            body.extend(id.wrapping_sub(i as u32).to_le_bytes());
        }
    }
    Frame::pack(&body, 2)
}
impl Graph {
    pub fn read(body: &[u8], n: usize, edits: &BTreeMap<u32, Change>) -> Result<Self> {
        check(body.len().is_multiple_of(4) && n <= body.len() / 4)?;
        let mut items = body
            .chunks_exact(4)
            .map(|a| u32::from_le_bytes([a[0], a[1], a[2], a[3]]));
        let mut out = Rows {
            offsets: Vec::with_capacity(n + 1),
            ids: Vec::with_capacity(items.len() - n),
        };
        let mut counts = vec![0usize; n + 1];
        out.offsets.push(0);
        for i in 0..n as u32 {
            let len = items.next().ok_or_else(bad)? as usize;
            check(len <= items.len() && len <= n)?;
            let raw = items.by_ref().take(len).map(|delta| delta.wrapping_add(i));
            let start = out.ids.len();
            if let Some(edit) = edits.get(&i) {
                raw.for_each(drop);
                out.ids.extend_from_slice(&edit.out);
            } else {
                out.ids.extend(raw);
            }
            let row = &out.ids[start..];
            check(row.windows(2).all(|a| a[0] < a[1]))?;
            for &id in row {
                check((id as usize) < n)?;
                counts[id as usize] += 1;
            }
            out.offsets.push(out.ids.len());
        }
        check(items.next().is_none())?;
        for i in 1..=n {
            counts[i] += counts[i - 1];
        }
        let mut reverse = vec![0; out.ids.len()];
        for i in (0..n).rev() {
            for &j in &out[i] {
                let offset = &mut counts[j as usize];
                *offset -= 1;
                reverse[*offset] = i as u32;
            }
        }
        Ok(Self {
            evidence: OnceLock::new(),
            out,
            incoming: Rows {
                offsets: counts,
                ids: reverse,
            },
        })
    }
    pub fn edges(&self) -> usize {
        self.out.ids.len()
    }
    fn neighbors(&self, id: usize, dir: &str) -> Result<impl Iterator<Item = u32> + '_> {
        let (mut a, mut b): (&[u32], &[u32]) = match dir {
            "outgoing" => (&self.out[id], &[]),
            "incoming" => (&[], &self.incoming[id]),
            "all" => (&self.out[id], &self.incoming[id]),
            _ => return Err(bad()),
        };
        Ok(std::iter::from_fn(move || {
            let u = a.first().copied().unwrap_or(u32::MAX);
            let v = b.first().copied().unwrap_or(u32::MAX);
            let next = u.min(v);
            if next == u32::MAX {
                return None;
            }
            if u == next {
                a = &a[1..];
            }
            if v == next {
                b = &b[1..];
            }
            Some(next)
        }))
    }
    pub fn links(&self, id: usize, dir: &str) -> Result<Vec<u32>> {
        Ok(self.neighbors(id, dir)?.collect())
    }
    fn len(&self) -> usize {
        self.out.offsets.len() - 1
    }

    /// FIFO traversal yielding (id, parent, hops). The origin counts towards the limit.
    pub fn walk(
        &self,
        id: usize,
        dir: &str,
        depth: usize,
        limit: usize,
    ) -> Result<Vec<(usize, usize, usize)>> {
        check(id < self.len())?;
        if limit == 0 {
            return Ok(vec![]);
        }
        let mut visits = vec![(id, id, 0)];
        let mut seen = vec![false; self.len()];
        seen[id] = true;
        let mut i = 0;
        while i < visits.len() && visits.len() < limit {
            let (u, _, hops) = visits[i];
            if hops == depth {
                break;
            }
            for v in self.neighbors(u, dir)? {
                let v = v as usize;
                if !std::mem::replace(&mut seen[v], true) {
                    visits.push((v, u, hops + 1));
                    if visits.len() == limit {
                        break;
                    }
                }
            }
            i += 1;
        }
        Ok(visits)
    }

    // Both queues advance by a complete level, so the first frontier
    // intersection is shortest. Choose its first vertex in forward BFS
    // order, then follow descending distances in ID order to break ties.
    pub fn path(&self, start: usize, end: usize, dir: &str) -> Result<Vec<usize>> {
        let reverse = match dir {
            "outgoing" => "incoming",
            "incoming" => "outgoing",
            "all" => "all",
            _ => return Err(bad()),
        };
        if start == end {
            return Ok(vec![start]);
        }
        let n = self.out.offsets.len() - 1;
        let mut parent = vec![u32::MAX; n];
        let mut distance = vec![u32::MAX; n];
        parent[start] = start as u32;
        distance[end] = 0;
        let mut f = vec![start];
        let mut b = vec![end];
        let mut work = vec![];
        let meeting = loop {
            if f.is_empty() || b.is_empty() {
                return Ok(vec![]);
            }
            let forward = f.len() <= b.len();
            let mut hit = false;
            work.clear();
            if forward {
                'expand: for &u in &f {
                    for v in self.neighbors(u, dir)? {
                        let id = v as usize;
                        if parent[id] != u32::MAX {
                            continue;
                        }
                        parent[id] = u as u32;
                        work.push(id);
                        if distance[id] != u32::MAX {
                            hit = true;
                            break 'expand;
                        }
                    }
                }
                std::mem::swap(&mut f, &mut work);
            } else {
                for &u in &b {
                    for v in self.neighbors(u, reverse)? {
                        let id = v as usize;
                        if distance[id] != u32::MAX {
                            continue;
                        }
                        distance[id] = distance[u] + 1;
                        work.push(id);
                        hit |= parent[id] != u32::MAX;
                    }
                }
                std::mem::swap(&mut b, &mut work);
            }
            if hit {
                break *f
                    .iter()
                    .find(|&&i| distance[i] != u32::MAX)
                    .ok_or_else(bad)?;
            }
        };
        let mut cur = meeting;
        let mut path = vec![cur];
        while cur != start {
            cur = parent[cur] as usize;
            path.push(cur);
        }
        path.reverse();
        cur = meeting;
        while cur != end {
            let rest = distance[cur] - 1;
            cur = self
                .neighbors(cur, dir)?
                .find(|&v| distance[v as usize] == rest)
                .ok_or_else(bad)? as usize;
            path.push(cur);
        }
        Ok(path)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_invalid_targets_or_truncated_rows() {
        for bytes in [
            vec![],
            vec![0],
            vec![2, 0, 0, 0, 0, 0, 0, 0],
            vec![1, 0, 0, 0, 1, 0, 0, 0],
            vec![0; 8],
        ] {
            assert!(Graph::read(&bytes, 1, &BTreeMap::new()).is_err());
        }
    }
    #[test]
    fn every_five_node_undirected_topology() {
        for mask in 0..1024 {
            let mut edges = vec![vec![]; 5];
            let mut bit = 1;
            for i in 0..5 {
                for j in i + 1..5 {
                    if mask & bit != 0 {
                        edges[i].push(j as u32);
                        edges[j].push(i as u32);
                    }
                    bit *= 2;
                }
            }
            let mut bytes = vec![];
            for (source, row) in edges.iter().enumerate() {
                bytes.extend((row.len() as u32).to_le_bytes());
                for dst in row {
                    bytes.extend(dst.wrapping_sub(source as u32).to_le_bytes());
                }
            }
            let g = Graph::read(&bytes, 5, &BTreeMap::new()).unwrap();
            for (i, row) in edges.iter().enumerate() {
                assert_eq!(&g.out[i], row);
                assert_eq!(&g.incoming[i], row);
                let mut dist = [usize::MAX; 5];
                dist[i] = 0;
                for _ in 0..5 {
                    for (a, links) in edges.iter().enumerate() {
                        for &b in links {
                            dist[b as usize] = dist[b as usize].min(dist[a].saturating_add(1));
                        }
                    }
                }
                for (j, d) in dist.into_iter().enumerate() {
                    assert_eq!(
                        g.path(i, j, "all")
                            .unwrap()
                            .len()
                            .checked_sub(1)
                            .unwrap_or(usize::MAX),
                        d
                    );
                }
            }
        }
    }
}
