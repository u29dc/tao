//! Global graph topology. Explicit stacks also handle deep chains of notes.
use super::Graph;
use crate::Result;

impl Graph {
    // Kosaraju first pass. Reverse finish order gives source-to-sink SCCs.
    fn finish_order(&self) -> Vec<usize> {
        let mut seen = vec![false; self.len()];
        let mut order = Vec::with_capacity(self.len());
        let mut stack = Vec::new();
        for start in 0..self.len() {
            if std::mem::replace(&mut seen[start], true) {
                continue;
            }
            stack.push((start, self.out[start].iter()));
            while let Some((u, it)) = stack.last_mut() {
                if let Some(&v) = it.next() {
                    let v = v as usize;
                    if !std::mem::replace(&mut seen[v], true) {
                        stack.push((v, self.out[v].iter()));
                    }
                } else {
                    order.push(*u);
                    stack.pop();
                }
            }
        }
        order.reverse();
        order
    }

    pub(super) fn groups(&self, strong: bool) -> Result<Vec<Vec<usize>>> {
        let mut labels = vec![usize::MAX; self.len()];
        let mut groups = Vec::new();
        let mut work = Vec::new();
        let order = if strong {
            self.finish_order()
        } else {
            (0..self.len()).collect()
        };
        for start in order {
            if labels[start] != usize::MAX {
                continue;
            }
            let label = groups.len();
            labels[start] = label;
            work.push(start);
            let mut count = 0;
            while let Some(u) = work.pop() {
                count += 1;
                for v in self.neighbors(u, if strong { "incoming" } else { "all" })? {
                    let id = v as usize;
                    if labels[id] == usize::MAX {
                        labels[id] = label;
                        work.push(id);
                    }
                }
            }
            groups.push(Vec::with_capacity(count));
        }
        for (id, label) in labels.into_iter().enumerate() {
            groups[label].push(id);
        }
        Ok(groups)
    }

    // Tarjan low links on the weak graph. A reciprocal pair is one connection.
    pub(super) fn cuts(&self) -> Result<Cuts> {
        let n = self.len();
        let mut points = vec![false; n];
        let mut bridges = Vec::new();
        let mut entered = vec![0; n];
        let mut stack = Vec::new();
        let mut time = 0;
        for root in 0..n {
            if entered[root] != 0 {
                continue;
            }
            let mut children = 0;
            time += 1;
            entered[root] = time;
            stack.push((root, root, time, self.neighbors(root, "all")?));
            while let Some((u, parent, low, it)) = stack.last_mut() {
                let node = *u;
                if let Some(v) = it.next() {
                    let v = v as usize;
                    if entered[v] == 0 {
                        children += usize::from(node == root);
                        time += 1;
                        entered[v] = time;
                        stack.push((v, node, time, self.neighbors(v, "all")?));
                    } else if v != *parent {
                        *low = (*low).min(entered[v]);
                    }
                } else {
                    let min = *low;
                    stack.pop();
                    if let Some((p, _, p_low, _)) = stack.last_mut() {
                        *p_low = (*p_low).min(min);
                        if *p != root && min >= entered[*p] {
                            points[*p] = true;
                        }
                        if min > entered[*p] {
                            bridges.push((node.min(*p), node.max(*p)));
                        }
                    }
                }
            }
            points[root] = children > 1;
        }
        bridges.sort_unstable();
        Ok(Cuts { points, bridges })
    }
}

pub(super) struct Cuts {
    pub points: Vec<bool>,
    pub bridges: Vec<(usize, usize)>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    type Matrix = [[bool; 4]; 4];

    fn closure(mut m: Matrix) -> Matrix {
        for (i, row) in m.iter_mut().enumerate() {
            row[i] = true;
        }
        for k in 0..4 {
            for i in 0..4 {
                for j in 0..4 {
                    m[i][j] |= m[i][k] && m[k][j];
                }
            }
        }
        m
    }

    // Check against brute force deletion on all 4096 simple directed graphs
    // with four vertices. This includes reciprocal edges and isolated nodes.
    #[test]
    fn strong_components_cuts_and_routes() {
        for mask in 0u32..4096 {
            let mut directed = [[false; 4]; 4];
            let mut weak = directed;
            let mut bytes = Vec::new();
            let mut bit = 1;
            for (u, row) in directed.iter_mut().enumerate() {
                let mut edges = vec![];
                for (v, linked) in row.iter_mut().enumerate() {
                    if u == v {
                        continue;
                    }
                    if mask & bit != 0 {
                        *linked = true;
                        weak[u][v] = true;
                        weak[v][u] = true;
                        edges.push((v as u32).wrapping_sub(u as u32));
                    }
                    bit <<= 1;
                }
                bytes.extend((edges.len() as u32).to_le_bytes());
                for edge in edges {
                    bytes.extend(edge.to_le_bytes());
                }
            }
            let g = Graph::read(&bytes, 4, &BTreeMap::new()).unwrap();
            let cuts = g.cuts().unwrap();
            let connected = closure(weak);
            let reachable = closure(directed);
            let scc = g.groups(true).unwrap();
            let mut bridges = vec![];
            for u in 0..4 {
                let mut muted = weak;
                muted[u] = [false; 4];
                for row in &mut muted {
                    row[u] = false;
                }
                let without = closure(muted);
                let separates = (0..4)
                    .any(|i| i != u && (0..4).any(|j| j != u && connected[i][j] && !without[i][j]));
                assert_eq!(cuts.points[u], separates);
                let component = scc.iter().find(|group| group.contains(&u)).unwrap();
                let mut expected = vec![Vec::new(); 4];
                for (id, via, _) in g.walk(u, "outgoing", 4, 4).unwrap() {
                    expected[id] = expected[via].clone();
                    expected[id].push(id);
                }
                for (v, path) in expected.iter().enumerate() {
                    assert_eq!(component.contains(&v), reachable[u][v] && reachable[v][u]);
                    assert_eq!(g.path(u, v, "outgoing").unwrap(), *path);
                    if v > u && weak[u][v] {
                        let mut edited = weak;
                        edited[u][v] = false;
                        edited[v][u] = false;
                        if !closure(edited)[u][v] {
                            bridges.push((u, v));
                        }
                    }
                }
            }
            assert_eq!(cuts.bridges, bridges);
        }
    }
}
