//! Typed Markdown selection. Plain reads delegate to the same paths as
//! the corresponding CLI verbs. Predicates bind columns once per request.
mod predicate;
use crate::{
    Result, arg, bad, bases, check, graph,
    index::{self, Snapshot},
    number, reader, search,
};
use predicate::{Expr, Plan};
use serde_json::{Map, Value, json};
use std::{cmp::Ordering, path::Path};

pub fn run(s: &Snapshot, args: &[String]) -> Result<Value> {
    let from = arg(args, "--from").ok_or_else(bad)?;
    let typed = ["--where", "--sort", "--select"]
        .iter()
        .any(|k| arg(args, k).is_some());
    if typed {
        check(from == "docs")?;
        return documents(s, args);
    }
    match from {
        "docs" | "files" if arg(args, "--query").is_some() => {
            let mut request = args.to_vec();
            request[0] = "search".into();
            let key = request
                .iter_mut()
                .find(|k| *k == "--from")
                .ok_or_else(bad)?;
            *key = "--kind".into();
            search::run(s, &mut None, &request)
        }
        "docs" | "files" | "task" | "tasks" | "meta:properties" | "meta:tags" | "meta:aliases"
        | "properties" | "tags" | "aliases" => reader::run(s, args),
        "graph" => graph::run(s, &s.graph()?, args),
        _ if from.starts_with("base:") => bases::run(s, args),
        _ => Err(bad()),
    }
}

struct Row<'a> {
    path: &'a str,
    values: Vec<Value>,
}

struct Sort {
    slot: usize,
    desc: bool,
    nulls_last: bool,
}
impl Sort {
    fn parse(plan: &mut Plan, part: &str) -> Result<Self> {
        let mut pieces = part.split(':').map(str::trim);
        let slot = plan.slot(pieces.next().ok_or_else(bad)?)?;
        let (mut desc, mut last) = (None, None);
        for attr in pieces {
            match attr.to_ascii_lowercase().as_str() {
                "asc" | "desc" if desc.is_none() => desc = Some(attr.eq_ignore_ascii_case("desc")),
                "nulls_first" | "nulls_last" if last.is_none() => {
                    last = Some(attr.eq_ignore_ascii_case("nulls_last"))
                }
                _ => return Err(bad()),
            }
        }
        Ok(Self {
            slot,
            desc: desc.unwrap_or(false),
            nulls_last: last.unwrap_or(false),
        })
    }

    fn compare(&self, a: &Value, b: &Value) -> Ordering {
        if a.is_null() || b.is_null() {
            let ord = b.is_null().cmp(&a.is_null());
            return if self.nulls_last { ord.reverse() } else { ord };
        }
        let ord = match (a, b) {
            (Value::Number(_), Value::Number(_)) => a.as_i64().cmp(&b.as_i64()),
            (Value::Number(_), _) => Ordering::Less,
            (_, Value::Number(_)) => Ordering::Greater,
            (Value::String(x), Value::String(y)) => x.cmp(y),
            _ => a.to_string().cmp(&b.to_string()),
        };
        if self.desc { ord.reverse() } else { ord }
    }
}

fn cell(key: &str, path: &str, fields: &Map<String, Value>) -> Value {
    let (folder, file) = path.rsplit_once('/').unwrap_or(("", path));
    let (stem, ext) = file.rsplit_once('.').unwrap_or((file, ""));
    match key {
        "path" | "file.path" => path.into(),
        "title" | "file.name" => stem.into(),
        "file.folder" => folder.into(),
        "file.ext" => ext.into(),
        _ => fields
            .get(key.strip_prefix("note.").unwrap_or(key))
            .cloned()
            .unwrap_or(Value::Null),
    }
}

fn documents(s: &Snapshot, args: &[String]) -> Result<Value> {
    let mut plan = Plan::default();
    let scope = arg(args, "--scope").unwrap_or("");
    let limit = number(args, "--limit", 100, 10_000)?;
    let offset = number(args, "--offset", 0, 100_000_000)?;
    let expr = arg(args, "--where")
        .map(|q| Expr::parse(&mut plan, q))
        .transpose()?;
    let mut sorts = Vec::new();
    if let Some(order) = arg(args, "--sort") {
        check(order.len() <= 4096)?;
        for part in order.split(',') {
            check(sorts.len() < 32)?;
            sorts.push(Sort::parse(&mut plan, part)?);
        }
    }
    let select = arg(args, "--select").unwrap_or("path,title");
    check(select.len() <= 4096)?;
    let mut columns = Vec::new();
    for name in select.split(',').map(str::trim) {
        let id = plan.slot(name)?;
        if !columns.contains(&id) {
            columns.push(id);
        }
    }

    // A requested sort or predicate applies to all ranked matches. Applying
    // the caller's page window at the dictionary would silently lose rows.
    let ranked = if let Some(q) = arg(args, "--query") {
        check(!q.trim().is_empty())?;
        Some(search::ranked(s, &mut None, q, scope, "md", s.paths.len())?)
    } else {
        None
    };
    let mut total = 0;
    let mut rows = Vec::new();
    let root = Path::new(&s.store.head.root);
    for n in 0..ranked.as_ref().map_or(s.paths.len(), Vec::len) {
        let i = ranked.as_ref().map_or(n, |list| list[n]);
        let path = s.paths.get(i).ok_or_else(bad)?;
        if !index::is(path, "md") || !reader::in_scope(path, scope) {
            continue;
        }
        let fields = if plan.fields.is_empty() {
            Map::new()
        } else {
            bases::fields(&index::body(root, path, s.stamps[i])?, &plan.fields)?
        };
        let values: Vec<_> = plan.keys.iter().map(|k| cell(k, path, &fields)).collect();
        if let Some(filter) = &expr
            && !filter.matches(&values)?
        {
            continue;
        }
        if !sorts.is_empty() || (offset..offset + limit).contains(&total) {
            rows.push(Row { path, values });
        }
        total += 1;
    }
    if !sorts.is_empty() {
        rows.sort_unstable_by(|a, b| {
            sorts
                .iter()
                .map(|k| k.compare(&a.values[k.slot], &b.values[k.slot]))
                .find(|cmp| !cmp.is_eq())
                .unwrap_or_else(|| a.path.cmp(b.path))
        });
    }
    let start = if sorts.is_empty() { 0 } else { offset };
    let page: Vec<_> = rows
        .into_iter()
        .skip(start)
        .take(limit)
        .map(|mut row| {
            Value::Object(
                columns
                    .iter()
                    .map(|&id| (plan.keys[id].clone(), row.values[id].take()))
                    .collect(),
            )
        })
        .collect();
    let names: Vec<_> = columns.iter().map(|&id| &plan.keys[id]).collect();
    Ok(
        json!({"from":"docs","total":total,"offset":offset,"limit":limit,
              "has_more":offset+page.len()<total,"columns":names,"rows":page}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sort_modifiers() {
        let mut p = Plan::default();
        let sort = Sort::parse(&mut p, "priority:DESC:nulls_last").unwrap();
        assert!(sort.compare(&json!(10), &json!(2)).is_lt());
        assert!(sort.compare(&json!(null), &json!(2)).is_gt());
        for part in ["a:asc:desc", "a:odd", "a:nulls_first:nulls_first"] {
            assert!(Sort::parse(&mut p, part).is_err());
        }
    }
}
