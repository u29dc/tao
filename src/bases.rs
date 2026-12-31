//! Small, read-only Obsidian table executor. Only values selected by a plan
//! are decoded. Unrecognized operators cannot silently broaden the results.
mod formula;
mod plan;
#[cfg(test)]
mod tests;

use crate::{
    Result, arg, bad, check,
    index::{self, Snapshot},
    number,
};
use plan::View;
use serde_json::{Map, Value, json};
use std::{borrow::Cow, cmp::Ordering, path::Path};

type Fields = Map<String, Value>;

fn text(input: &str) -> Result<String> {
    if input.starts_with('"') {
        return Ok(serde_json::from_str::<String>(input)?);
    }
    if let Some(s) = input.strip_prefix('\'') {
        let inner = s.strip_suffix('\'').ok_or_else(bad)?;
        check(!inner.replace("''", "").contains('\''))?;
        return Ok(inner.replace("''", "'"));
    }
    Ok(input.into())
}

fn scalar(s: &str) -> Result<Value> {
    match s {
        "" | "null" | "~" => Ok(Value::Null),
        "true" | "false" => Ok(Value::Bool(s == "true")),
        _ if s.starts_with(['"', '\'']) => Ok(Value::String(text(s)?)),
        _ if s.starts_with(['{', '|', '>', '&', '*', '!']) => Err(bad()),
        _ if s.starts_with('[') => Ok(Value::from(serde_json::from_str::<Vec<String>>(s)?)),
        _ => Ok(match s.parse::<i64>() {
            Ok(n) => n.into(),
            Err(_) => Value::String(s.split_once(" #").map_or(s, |(v, _)| v.trim()).into()),
        }),
    }
}

/// Shared by document queries and Base views. A leading horizontal rule
/// without a matching terminator is ordinary Markdown.
pub fn fields(body: &str, needed: &[String]) -> Result<Fields> {
    let mut out = Fields::new();
    let mut lines = body.trim_start_matches('\u{feff}').lines();
    if lines.next().map(str::trim_end) != Some("---") || needed.is_empty() {
        return Ok(out);
    }
    let mut pending: Option<&mut Value> = None;
    for line in lines.map(str::trim_end) {
        if matches!(line, "---" | "...") {
            return Ok(out);
        }
        let t = line.trim_start();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        if let Some(item) = t.strip_prefix("- ") {
            if let Some(field) = pending.as_deref_mut() {
                if field.is_null() {
                    *field = Value::Array(Vec::new());
                }
                field
                    .as_array_mut()
                    .ok_or_else(bad)?
                    .push(Value::String(text(item.trim())?));
            }
            continue;
        }
        if line.len() != t.len() {
            check(pending.is_none())?;
            continue;
        }
        pending = None;
        let Some((raw, value)) = t.split_once(':') else {
            continue;
        };
        let name = text(raw.trim())?;
        if !needed
            .iter()
            .any(|k| k == &name || k.strip_prefix("note.") == Some(&name))
        {
            continue;
        }
        let value = value.trim();
        check(!out.contains_key(&name))?;
        let field = out.entry(name).or_insert(scalar(value)?);
        if value.is_empty() {
            pending = Some(field);
        }
    }
    Ok(Fields::new())
}

fn display(v: &Value) -> Cow<'_, str> {
    match v {
        Value::Null => "".into(),
        Value::String(s) => s.as_str().into(),
        Value::Array(a) if a.is_empty() => "".into(),
        other => other.to_string().into(),
    }
}

struct Row<'a> {
    path: &'a str,
    fields: Fields,
    order: Vec<SortValue>,
}

impl Row<'_> {
    fn get(&self, name: &str) -> Value {
        let (dir, file) = self.path.rsplit_once('/').unwrap_or(("", self.path));
        let (stem, ext) = file.rsplit_once('.').unwrap_or((file, ""));
        match name {
            "file.name" | "title" => stem.into(),
            "file.path" | "path" | "file_path" => self.path.into(),
            "file.folder" | "folder" | "file_folder" => dir.into(),
            "file.ext" | "ext" | "file_ext" => ext.into(),
            _ => self
                .fields
                .get(name.strip_prefix("note.").unwrap_or(name))
                .cloned()
                .unwrap_or_default(),
        }
    }

    fn project(&self, view: &View) -> Value {
        let values: Fields = view
            .columns
            .iter()
            .map(|k| (k.clone(), self.get(k)))
            .collect();
        let mut item = json!({"file_path": self.path});
        if let Some(group) = &view.group {
            item["group"] = self.get(&group.key);
        }
        item["values"] = Value::Object(values);
        item
    }
}

// Sort once on cached typed keys. Nulls stay last in both directions.
#[derive(Eq, PartialEq, Ord, PartialOrd)]
enum SortValue {
    Integer(i64),
    Text(String),
    Null,
}

impl SortValue {
    fn new(value: Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::String(s) => Self::Text(s),
            v => v
                .as_i64()
                .map_or_else(|| Self::Text(display(&v).into_owned()), Self::Integer),
        }
    }

    fn cmp_order(&self, rhs: &Self, desc: bool) -> Ordering {
        if desc && *self != Self::Null && *rhs != Self::Null {
            rhs.cmp(self)
        } else {
            self.cmp(rhs)
        }
    }
}

fn page<'a>(
    view: &View,
    paths: &'a [String],
    read: impl Fn(usize) -> Result<String>,
    as_of: Option<&str>,
    limit: usize,
    offset: usize,
) -> Result<Value> {
    let date = as_of.map(formula::Date::parse).transpose()?;
    check(!view.formulas.dated || date.is_some())?;
    let required = view.required();
    let sorts = || view.group.iter().chain(&view.sorts);
    let ordered = view.group.is_some() || !view.sorts.is_empty();
    let mut rows: Vec<Row<'a>> = vec![];
    let mut total = 0;
    let window = offset..offset.saturating_add(limit);
    let prefix = if view.source.is_empty() {
        String::new()
    } else {
        format!("{}/", view.source)
    };
    for (i, path) in paths.iter().enumerate() {
        if !path.starts_with(&prefix) || !index::is(path, "md") {
            continue;
        }
        let mut row = Row {
            path,
            fields: fields(&read(i)?, &required)?,
            order: vec![],
        };
        if !view.filters.iter().all(|f| f.accepts(&row)) {
            continue;
        }
        for (name, expr) in &view.formulas.roots {
            let value = expr.eval(&row, date)?;
            row.fields.insert(name.clone(), value);
        }
        // Snapshot paths are already sorted. Without explicit ordering, only
        // retain the requested page, while still validating the whole set.
        if ordered || window.contains(&total) {
            row.order = sorts().map(|s| SortValue::new(row.get(&s.key))).collect();
            rows.push(row);
        }
        total += 1;
    }
    if ordered {
        rows.sort_unstable_by(|a, b| {
            for ((left, right), sort) in a.order.iter().zip(&b.order).zip(sorts()) {
                let cmp = left.cmp_order(right, sort.desc);
                if cmp != Ordering::Equal {
                    return cmp;
                }
            }
            a.path.cmp(b.path)
        });
    }
    let mut result = json!({"view_name": view.name});
    if view.formulas.dated {
        result["as_of"] = as_of.into();
    }
    result["columns"] = json!(view.columns);
    result["total"] = total.into();
    result["page_size"] = limit.into();
    result["offset"] = offset.into();
    result["has_more"] = (window.end < total).into();
    if let Some(group) = &view.group {
        result["group_by"] = group.key.clone().into();
    }
    result["rows"] = Value::Array(
        rows.iter()
            .skip(if ordered { offset } else { 0 })
            .take(limit)
            .map(|r| r.project(view))
            .collect(),
    );
    Ok(result)
}

pub fn schema(body: &str) -> Result<Value> {
    let mut views = vec![];
    for plan in plan::parse(body)? {
        let columns: Vec<_> = plan.columns.iter().map(|k| json!({"name": k})).collect();
        let mut item = json!({"name": plan.name, "kind":"table", "source":plan.source, "columns": columns, "executable": true});
        if plan.formulas.dated {
            item["requires_as_of"] = true.into();
        }
        views.push(item);
    }
    Ok(json!({"views":views}))
}

pub fn run(s: &Snapshot, args: &[String]) -> Result<Value> {
    let path = if args.first().is_some_and(|a| a == "query") {
        arg(args, "--from").and_then(|v| v.strip_prefix("base:"))
    } else {
        arg(args, "--path-or-id")
    }
    .ok_or_else(bad)?;
    check(path.ends_with(".base"))?;
    let id = crate::reader::find_id(&s.paths, path)?;
    let read = |i: usize| index::body(Path::new(&s.store.head.root), &s.paths[i], s.stamps[i]);
    let body = read(id)?;
    if args.get(1).is_some_and(|s| s == "schema") {
        return schema(&body);
    }
    let plans = plan::parse(&body)?;
    let name = arg(args, "--view-name").unwrap_or_default();
    let view = plans
        .iter()
        .find(|v| v.name == name || (name.is_empty() && plans.len() == 1))
        .ok_or_else(bad)?;
    page(
        view,
        &s.paths,
        read,
        arg(args, "--as-of"),
        number(args, "--limit", 100, 10000)?,
        number(args, "--offset", 0, 100_000_000)?,
    )
}
