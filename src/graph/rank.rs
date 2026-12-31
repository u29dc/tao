//! Hub-aware discovery. Scores suggest paths, they never create links.
use super::{
    Graph, Rows,
    query::{Page, Window},
};
use crate::{Result, index::Evidence};
use serde_json::{Value, json};

#[derive(Default, Clone, Copy)]
struct Shared {
    id: usize,
    score: f64,
    shared: usize,
    via: usize,
    degree: usize,
}

pub(super) fn related(g: &Graph, w: Window<'_>, source: usize) -> Result<Value> {
    let direct = g.links(source, "all")?;
    // Only candidate files get scores. Reserve 0 = unseen, 1 = blocked.
    let mut slots = vec![0u32; g.len()];
    slots[source] = 1;
    for &v in &direct {
        slots[v as usize] = 1;
    }
    let mut scores: Vec<Shared> = Vec::new();
    let mut eligible = Vec::new();
    for via in direct
        .into_iter()
        .map(|v| v as usize)
        .filter(|&v| v != source)
    {
        eligible.clear();
        let mut degree = 0;
        for v in g.neighbors(via, "all")? {
            let id = v as usize;
            if id == source || id == via {
                continue;
            }
            degree += 1;
            if slots[id] != 1 {
                eligible.push(id);
            }
        }
        for &id in &eligible {
            if slots[id] == 0 {
                slots[id] = scores.len() as u32 + 2;
                scores.push(Shared {
                    id,
                    via,
                    degree,
                    ..Shared::default()
                });
            }
            let r = &mut scores[slots[id] as usize - 2];
            if degree < r.degree {
                r.degree = degree;
                r.via = via;
            }
            r.score += 1.0 / degree as f64;
            r.shared += 1;
        }
    }
    scores.sort_unstable_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(b.shared.cmp(&a.shared))
            .then(a.id.cmp(&b.id))
    });
    let mut out = json!({"items":null,"truncated":scores.len()>w.offset+w.limit});
    let items = w.page(&scores).iter().map(
        |r| json!({"path":w.paths[r.id],"via":w.paths[r.via],"score":r.score,"shared":r.shared}),
    );
    out["items"] = Value::Array(items.collect());
    Ok(out)
}

#[derive(Default, Copy, Clone)]
struct Vertex {
    id: usize,
    parent: usize,
    hops: usize,
    degree: usize,
    prior: f64,
    best: f64,
    score: f64,
}

/// Compute the true degree of the boundary too, but only store edges for
/// vertices that can send mass to another vertex within the hop limit.
fn discover(g: &Graph, seeds: &[usize], depth: usize) -> Result<(Vec<Vertex>, Rows)> {
    let mut positions = vec![usize::MAX; g.len()];
    let mut nodes = Vec::new();
    let mut rows = Rows {
        offsets: vec![0],
        ids: Vec::new(),
    };
    for &id in seeds {
        positions[id] = nodes.len();
        nodes.push(Vertex {
            id,
            parent: nodes.len(),
            best: 1.0,
            ..Vertex::default()
        });
    }
    let mut i = 0;
    while i < nodes.len() {
        let Vertex { id, hops, .. } = nodes[i];
        let mut degree = 0;

        for v in g
            .neighbors(id, "all")?
            .map(|v| v as usize)
            .filter(|&v| v != id)
        {
            degree += 1;
            if hops == depth {
                continue;
            }
            if positions[v] == usize::MAX {
                positions[v] = nodes.len();
                nodes.push(Vertex {
                    id: v,
                    parent: i,
                    hops: hops + 1,
                    ..Vertex::default()
                });
            }
            rows.ids.push(positions[v] as u32);
        }
        if hops < depth {
            rows.offsets.push(rows.ids.len());
        }
        nodes[i].degree = degree;
        nodes[i].prior = (8.0 / (degree.max(8) as f64)).sqrt();
        i += 1;
    }
    Ok((nodes, rows))
}

fn affinity(from: Vertex, to: Vertex) -> f64 {
    if to.degree == 1 { from.prior } else { to.prior }
}

/// Truncated personalised PageRank. Keep the strongest shortest supporting
/// chain separately from the accumulated mass across all routes.
fn diffuse(nodes: &mut [Vertex], rows: &Rows, count: usize, depth: usize) {
    let mut mass = vec![0.; nodes.len()];
    let mut next = vec![0.; nodes.len()];
    let mut norm = vec![0.; rows.offsets.len() - 1];
    mass[..count].fill(1. / count as f64);
    for step in 0..depth {
        for (i, scale) in norm.iter_mut().enumerate() {
            let row = &rows[i];
            let u = nodes[i];
            if u.hops > step {
                break;
            }
            if mass[i] == 0. || row.is_empty() {
                continue;
            }
            if step == u.hops {
                *scale = 0.75
                    / row
                        .iter()
                        .map(|&j| affinity(u, nodes[j as usize]))
                        .sum::<f64>();
            }
            for &j in row {
                let j = j as usize;
                let v = &mut nodes[j];
                let share = *scale * affinity(u, *v);
                next[j] += mass[i] * share;
                if step == u.hops && v.hops == step + 1 && u.best * share > v.best {
                    v.best = u.best * share;
                    v.parent = i;
                }
            }
        }
        for (i, v) in nodes.iter_mut().enumerate() {
            if v.hops > step + 1 {
                break;
            }
            v.score += 0.25 * next[i];
            mass[i] = std::mem::take(&mut next[i]);
        }
    }
}

pub(super) fn neighborhood(
    g: &Graph,
    w: Window<'_>,
    mut seeds: Vec<usize>,
    depth: usize,
    proof: Option<&[Evidence]>,
) -> Result<Value> {
    seeds.sort_unstable();
    seeds.dedup();
    let (mut nodes, rows) = discover(g, &seeds, depth)?;
    diffuse(&mut nodes, &rows, seeds.len(), depth);
    let mut ids: Vec<_> = (seeds.len()..nodes.len())
        .filter(|&i| w.includes(nodes[i].id))
        .collect();
    let score = |i: usize| nodes[i].score * nodes[i].prior;
    ids.sort_unstable_by(|&a, &b| {
        score(b)
            .total_cmp(&score(a))
            .then(nodes[a].hops.cmp(&nodes[b].hops))
            .then(nodes[a].id.cmp(&nodes[b].id))
    });
    let mut page = Page {
        total: ids.len(),
        items: Vec::new(),
    };
    for &i in w.page(&ids) {
        let mut route = Vec::new();
        let mut v = nodes[i];
        loop {
            route.push(v.id);
            if v.hops == 0 {
                break;
            }
            v = nodes[v.parent];
        }
        route.reverse();
        let mut item = json!({"path":w.paths[nodes[i].id],"hops":nodes[i].hops,"score":score(i)});
        item["route"] = w.names(&route);
        if let Some(p) = proof {
            item["evidence"] = w.witnesses(&route, "all", p)?;
        }
        page.items.push(item);
    }
    Ok(page.value())
}
