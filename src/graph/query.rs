//! Command boundary, ordered pagination and source-level evidence.
use super::{Graph, audit, rank};
use crate::{
    Hit, Link, Result, arg, bad, check, flag,
    index::{Evidence, Snapshot},
    number,
};
use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub(super) struct Window<'a> {
    pub paths: &'a [String],
    pub scope: &'a str,
    pub offset: usize,
    pub limit: usize,
}

impl Window<'_> {
    pub fn id(&self, path: &str) -> Result<usize> {
        crate::reader::find_id(self.paths, path)
    }
    pub fn includes(&self, id: usize) -> bool {
        crate::reader::in_scope(&self.paths[id], self.scope)
    }
    pub fn page<'a, T>(&self, data: &'a [T]) -> &'a [T] {
        &data[self.offset.min(data.len())..(self.offset + self.limit).min(data.len())]
    }
    pub fn names(&self, ids: &[usize]) -> Value {
        Value::Array(
            ids.iter()
                .map(|&i| Value::String(self.paths[i].clone()))
                .collect(),
        )
    }
    pub fn evidence(&self, id: usize, l: &Link, h: &Hit) -> Result<Value> {
        let target = match h.to {
            Some(to) => self.paths.get(to as usize).ok_or_else(bad)?.as_str(),
            None => "",
        };
        let syntax = if l.line == 0 {
            "pdf"
        } else if self.paths[id].ends_with(".canvas") {
            "canvas"
        } else if l.wiki {
            "wiki"
        } else {
            "markdown"
        };
        Ok(
            json!({"path":self.paths[id],"target":l.target,"fragment":l.fragment,
            "destination":target,"status":h.status,"syntax":syntax,"line":l.line,
            "byte":l.offset,"embed":l.embed,"candidates":h.candidates}),
        )
    }

    pub fn witnesses(&self, ids: &[usize], dir: &str, rows: &[Evidence]) -> Result<Value> {
        // Prefer a forward edge when traversal admits either direction.
        let mut out = Vec::new();
        for pair in ids.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let (u, v) = if dir == "incoming"
                || (dir == "all" && !rows[a].1.iter().any(|h| h.to == Some(b as u32)))
            {
                (b, a)
            } else {
                (a, b)
            };
            let (links, hits, _) = &rows[u];
            let (l, h) = links
                .iter()
                .zip(hits)
                .find(|(_, h)| h.to == Some(v as u32))
                .ok_or_else(bad)?;
            out.push(self.evidence(u, l, h)?);
        }
        Ok(Value::Array(out))
    }
}

impl Graph {
    // Evidence decoding is lazy. Sessions pay once, irrespective of the number of paths.
    pub(super) fn proof(&self, s: &Snapshot) -> Result<&[Evidence]> {
        if self.evidence.get().is_none() {
            let proof = s.evidence()?;
            self.verify_proof(&proof)?;
            let _ = self.evidence.set(proof);
        }
        Ok(self.evidence.get().ok_or_else(bad)?)
    }

    // Every edge must have at least one occurrence. Conversely a stale
    // occurrence must never certify an edge missing from the current CSR.
    fn verify_proof(&self, rows: &[Evidence]) -> Result<()> {
        check(rows.len() == self.len())?;
        let mut seen = vec![false; self.len()];
        for (id, (links, hits, _)) in rows.iter().enumerate() {
            check(links.len() == hits.len())?;
            let mut unique = 0;
            for hit in hits {
                let resolved = match hit.status.as_str() {
                    "resolved" | "bad_anchor" => true,
                    "unresolved" | "external" | "pdf_reference" | "ambiguous" => false,
                    _ => return Err(bad()),
                };
                check(hit.to.is_some() == resolved)?;
                if let Some(target) = hit.to {
                    let already = seen.get_mut(target as usize).ok_or_else(bad)?;
                    unique += usize::from(!std::mem::replace(already, true));
                }
            }
            check(unique == self.out[id].len())?;
            for &target in &self.out[id] {
                check(std::mem::replace(&mut seen[target as usize], false))?;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Page {
    pub total: usize,
    pub items: Vec<Value>,
}

impl Page {
    pub fn take(&mut self, w: &Window<'_>) -> bool {
        let take = self.total >= w.offset && self.items.len() < w.limit;
        self.total += 1;
        take
    }
    pub fn value(self) -> Value {
        let mut result = json!({"total":self.total});
        result["items"] = Value::Array(self.items);
        result
    }
}

pub fn run(s: &Snapshot, g: &Graph, args: &[String]) -> Result<Value> {
    let verb = if args.first().is_some_and(|v| v == "query") && arg(args, "--from") == Some("graph")
    {
        "links"
    } else {
        args.get(1).ok_or_else(bad)?.as_str()
    };
    let health = verb == "audit" && arg(args, "--kind") == Some("health");
    let w = Window {
        paths: &s.paths,
        scope: arg(args, "--scope").unwrap_or(""),
        offset: number(args, "--offset", 0, 100_000_000)?,
        limit: number(args, "--limit", if health { 3 } else { 100 }, 10_000)?,
    };
    if verb == "audit" {
        return audit::run(s, g, args, w);
    }
    let dir = match arg(args, "--direction").unwrap_or("all") {
        "all" | "both" | "" => "all",
        "out" | "outgoing" => "outgoing",
        "in" | "incoming" => "incoming",
        _ => return Err(bad()),
    };
    let id = |name: &str| w.id(arg(args, name).ok_or_else(bad)?);
    let evidence = || {
        if flag(args, "--evidence") {
            g.proof(s).map(Some)
        } else {
            Ok(None)
        }
    };
    if verb == "neighborhood" {
        let seeds = match (arg(args, "--path"), arg(args, "--from"), arg(args, "--to")) {
            (Some(p), None, None) => vec![w.id(p)?],
            (None, Some(a), Some(b)) => vec![w.id(a)?, w.id(b)?],
            _ => return Err(bad()),
        };
        let depth = number(args, "--depth", 3, 8)?;
        check(depth > 0)?;
        return rank::neighborhood(g, w, seeds, depth, evidence()?);
    }
    let source = id(if verb == "path" { "--from" } else { "--path" })?;
    match verb {
        "links" => {
            let ids = g.links(source, dir)?;
            Ok(Page {
                total: ids.len(),
                items: w
                    .page(&ids)
                    .iter()
                    .map(|&v| json!({"path":s.paths[v as usize]}))
                    .collect(),
            }
            .value())
        }
        "evidence" => {
            let (links, hits, _) = &g.proof(s)?[source];
            let mut page = Page::default();
            let kind = arg(args, "--kind").unwrap_or("");
            for (l, h) in links.iter().zip(hits) {
                if (kind.is_empty()
                    || h.status == kind
                    || (kind == "link_issues" && audit::link_issue(&h.status)))
                    && page.take(&w)
                {
                    page.items.push(w.evidence(source, l, h)?);
                }
            }
            Ok(page.value())
        }
        "path" => {
            let ids = g.path(source, id("--to")?, dir)?;
            let mut value = json!({"found":!ids.is_empty()});
            value["path"] = w.names(&ids);
            if let Some(rows) = evidence()? {
                value["evidence"] = w.witnesses(&ids, dir, rows)?;
            }
            Ok(value)
        }
        "walk" => {
            let depth = number(args, "--depth", 2, 10_000)?;
            let visits = g.walk(source, dir, depth, w.limit + w.offset + 1)?;
            let mut data = json!({"items":null,"truncated":visits.len()>w.offset+w.limit});
            let paths = w.page(&visits).iter().map(
                |&(id, via, depth)| json!({"path":s.paths[id],"depth":depth,"via":s.paths[via]}),
            );
            data["items"] = Value::Array(paths.collect());
            Ok(data)
        }
        "related" => rank::related(g, w, source),
        _ => Err(bad()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn proof_requires_exact_graph_destinations_but_allows_duplicate_citations() {
        // 0 -> 1, 1 has no outgoing links.
        let bytes: Vec<_> = [1u32, 1, 0]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        let g = Graph::read(&bytes, 2, &Default::default()).unwrap();
        let hit = Hit {
            status: "resolved".into(),
            to: Some(1),
            candidates: 1,
        };
        let mut rows = vec![
            (vec![Link::default(); 2], vec![hit; 2], String::new()),
            Default::default(),
        ];
        g.verify_proof(&rows).unwrap();
        rows[0].1[0].to = Some(0);
        assert!(g.verify_proof(&rows).is_err());
        rows[0].1[1].to = Some(0);
        assert!(g.verify_proof(&rows).is_err());
        rows[0].1[1].to = Some(2);
        assert!(g.verify_proof(&rows).is_err());
        rows[0].1[1].to = Some(1);
        rows[0].1[0].to = None;
        assert!(g.verify_proof(&rows).is_err());
        rows[0].1[0].status = "external".into();
        g.verify_proof(&rows).unwrap();
    }
}
