//! Only the table subset is executable. Layout options are accepted solely
//! where they cannot affect the selected documents or their ordering.
use super::{Row, bad, check, display, formula::Formulas, text};
use crate::Result;
use std::{collections::BTreeSet, sync::Arc};

#[derive(Default, Clone)]
pub(super) struct View {
    pub name: String,
    pub source: String,
    pub columns: Vec<String>,
    pub filters: Vec<Filter>,
    pub sorts: Vec<Sort>,
    pub group: Option<Sort>,
    pub formulas: Arc<Formulas>,
    table: bool,
}

#[derive(Default, Clone)]
pub(super) struct Sort {
    pub key: String,
    pub desc: bool,
}

#[derive(Clone, Default)]
pub(super) struct Filter {
    key: String,
    op: String,
    value: Option<String>,
}

impl Filter {
    pub fn accepts(&self, row: &Row<'_>) -> bool {
        let value = row.get(&self.key);
        let v = display(&value);
        let expected = self.value.as_deref().unwrap_or_default();
        match self.op.as_str() {
            "eq" => v == expected,
            "ne" => v != expected,
            "prefix" => v.starts_with(expected),
            "not_prefix" => !v.starts_with(expected),
            "empty" => v.is_empty(),
            "present" => !v.is_empty(),
            _ => false,
        }
    }

    fn set(&mut self, field: &str, raw: &str) -> Result<()> {
        match field {
            "op" if self.op.is_empty() => {
                self.op = match text(raw)?.as_str() {
                    "=" | "eq" => "eq",
                    "neq" | "not_eq" | "!=" | "ne" => "ne",
                    "starts_with" | "prefix" => "prefix",
                    "not_starts_with" | "not_prefix" => "not_prefix",
                    "is_empty" | "empty" => "empty",
                    "present" => "present",
                    _ => return Err(bad()),
                }
                .into();
            }
            "value" if self.value.is_none() && !raw.is_empty() => self.value = Some(text(raw)?),
            _ => return Err(bad()),
        }
        Ok(())
    }
}

pub(super) fn key(input: &str) -> Result<String> {
    let k = text(input)?;
    check(
        !k.is_empty()
            && k.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')),
    )?;
    if k.contains('.') {
        check(
            k.starts_with("note.")
                || k.starts_with("formula.")
                || matches!(
                    k.as_str(),
                    "file.name" | "file.path" | "file.ext" | "file.folder"
                ),
        )?;
    }
    Ok(k)
}

fn literal(input: &str) -> Result<String> {
    check(input.starts_with(['\'', '"']))?;
    text(input)
}

fn descending(value: &str) -> Result<bool> {
    check(value.eq_ignore_ascii_case("asc") || value.eq_ignore_ascii_case("desc"))?;
    Ok(value.eq_ignore_ascii_case("desc"))
}

fn pair(input: &str) -> Result<(&str, &str)> {
    let (k, v) = input.split_once(':').ok_or_else(bad)?;
    Ok((k, v.trim()))
}

fn child(path: &str, parent: &str) -> bool {
    path.strip_prefix(parent)
        .is_some_and(|r| r.is_empty() || r.starts_with('/'))
}

impl View {
    pub fn required(&self) -> Vec<String> {
        let mut names = self.formulas.fields.clone();
        names.extend(self.columns.iter().cloned());
        names.extend(self.group.iter().chain(&self.sorts).map(|s| s.key.clone()));
        names.extend(self.filters.iter().map(|f| f.key.clone()));
        names.into_iter().collect()
    }

    fn restrict(&mut self, folder: String) -> Result<()> {
        check(
            folder == "."
                || (!folder.contains('\0')
                    && folder.split('/').all(|s| !matches!(s, "" | "." | ".."))),
        )?;
        if self.source.is_empty() || child(&folder, &self.source) {
            self.source = folder;
            Ok(())
        } else {
            check(child(&self.source, &folder))
        }
    }

    fn rule(&mut self, raw: &str) -> Result<()> {
        let original = text(raw)?;
        if let Some(f) = original
            .strip_prefix("file.inFolder(")
            .and_then(|s| s.strip_suffix(')'))
        {
            return self.restrict(literal(f.trim())?);
        }
        let inverse = original.starts_with('!');
        let s = original.strip_prefix('!').unwrap_or(&original);
        let (field, op, value) = if let Some(k) = s.strip_suffix(".isEmpty()") {
            (k, if inverse { "present" } else { "empty" }, String::new())
        } else if let Some((k, arg)) = s
            .strip_suffix(')')
            .and_then(|s| s.split_once(".startsWith("))
        {
            (
                k,
                if inverse { "not_prefix" } else { "prefix" },
                literal(arg.trim())?,
            )
        } else {
            check(!inverse)?;
            let pos = s.find(['!', '=']).ok_or_else(bad)?;
            let (left, rest) = s.split_at(pos);
            let (op, right) = if let Some(rhs) = rest.strip_prefix("==") {
                ("eq", rhs.trim())
            } else {
                ("ne", rest.strip_prefix("!=").ok_or_else(bad)?.trim())
            };
            check(
                right.starts_with(['\'', '"'])
                    || matches!(right, "true" | "false")
                    || right.parse::<i64>().is_ok(),
            )?;
            (left.trim(), op, text(right)?)
        };
        self.filters.push(Filter {
            key: key(field)?,
            op: op.into(),
            value: Some(value),
        });
        Ok(())
    }

    fn finish(&self) -> Result<()> {
        check(self.table && !self.name.is_empty() && !self.columns.is_empty())?;
        for prop in self.columns.iter().chain(self.sorts.iter().map(|s| &s.key)) {
            check(!prop.starts_with("formula.") || self.formulas.roots.contains_key(prop))?;
        }
        if let Some(group) = &self.group {
            check(!group.key.is_empty() && !group.key.starts_with("formula."))?;
        }
        for f in &self.filters {
            check(!f.key.starts_with("formula.") && !f.op.is_empty())?;
            check(f.value.is_some() || matches!(f.op.as_str(), "empty" | "present"))?;
        }
        Ok(())
    }

    fn section(&mut self, name: &str, value: &str) -> Result<()> {
        match name {
            "name" => self.name = text(value)?,
            "type" => self.table = text(value)? == "table",
            "source" => self.restrict(text(value)?)?,
            "groupBy" if value.is_empty() => self.group = Some(Sort::default()),
            "sort" | "sorts" | "order" | "columns" | "columnSize" | "filters"
                if value.is_empty() => {}
            _ => return Err(bad()),
        }
        Ok(())
    }

    fn item(&mut self, section: &str, indent: usize, line: &str) -> Result<()> {
        let item = line.strip_prefix("- ").map(str::trim);
        match section {
            "columnSize" => {
                let (k, v) = pair(line)?;
                check(indent == 6 && !k.is_empty() && v.parse::<u64>().is_ok())
            }
            "order" | "columns" => {
                let prop = key(item.ok_or_else(bad)?)?;
                check(indent == 6 && !self.columns.contains(&prop) && self.columns.len() < 4096)?;
                self.columns.push(prop);
                Ok(())
            }
            "groupBy" => {
                check(indent == 6 && item.is_none())?;
                let group = self.group.as_mut().ok_or_else(bad)?;
                match pair(line)? {
                    ("property", v) if group.key.is_empty() => group.key = key(v)?,
                    ("direction", v) => group.desc = descending(v)?,
                    _ => return Err(bad()),
                }
                Ok(())
            }
            "sort" | "sorts" => {
                let (k, v) = pair(item.unwrap_or(line))?;
                match (indent, item, k) {
                    (6, Some(_), "key" | "property") => self.sorts.push(Sort {
                        key: key(v)?,
                        desc: false,
                    }),
                    (8, None, "direction") => {
                        self.sorts.last_mut().ok_or_else(bad)?.desc = descending(v)?
                    }
                    _ => return Err(bad()),
                }
                Ok(())
            }
            "filters" => {
                match (indent, item) {
                    (6, None) if line == "and:" => (),
                    (6, Some(v)) if v.starts_with("key:") => {
                        self.filters.push(Filter {
                            key: key(pair(v)?.1)?,
                            ..Default::default()
                        });
                    }
                    (6 | 8, Some(v)) => self.rule(v)?,
                    (8, None) => {
                        let (k, v) = pair(line)?;
                        self.filters.last_mut().ok_or_else(bad)?.set(k, v)?;
                    }
                    _ => return Err(bad()),
                }
                Ok(())
            }
            _ => Err(bad()),
        }
    }
}

fn flush(root: &mut View, formula: &mut Option<(String, String)>) -> Result<()> {
    if let Some((key, code)) = formula.take() {
        Arc::get_mut(&mut root.formulas)
            .ok_or_else(bad)?
            .define(key, &code)?;
    }
    Ok(())
}

pub(super) fn parse(body: &str) -> Result<Vec<View>> {
    check(crate::validation::diagnose(body, true).is_empty())?;
    let mut root = View::default();
    let mut views: Vec<View> = Vec::new();
    let mut section = "";
    let mut current = "";
    let mut formula: Option<(String, String)> = None;
    let mut conjunction = false;
    for raw in body.trim_start_matches('\u{feff}').lines() {
        let indent = raw.len() - raw.trim_start().len();
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if indent == 0 {
            check(section != "views:" && matches!(line, "views:" | "formulas:" | "filters:"))?;
            flush(&mut root, &mut formula)?;
            section = line;
            conjunction = false;
            continue;
        }
        match section {
            "formulas:" if indent == 2 => {
                flush(&mut root, &mut formula)?;
                let (name, value) = pair(line)?;
                let expression = if matches!(value, "|" | "|-" | ">" | ">-") {
                    String::new()
                } else {
                    text(value)?
                };
                formula = Some((key(name)?, expression));
            }
            "formulas:" if indent >= 4 => {
                let (_, code) = formula.as_mut().ok_or_else(bad)?;
                check(code.len() + line.len() < 16384)?;
                code.push(' ');
                code.push_str(line);
            }
            "filters:" if indent == 2 && line == "and:" => conjunction = true,
            "filters:" if conjunction && indent == 4 => {
                root.rule(line.strip_prefix("- ").ok_or_else(bad)?)?
            }
            "views:" => {
                let line = if indent == 2 {
                    check(views.len() < 256)?;
                    views.push(root.clone());
                    line.strip_prefix("- ").ok_or_else(bad)?.trim()
                } else {
                    check(indent >= 4)?;
                    line
                };
                let view = views.last_mut().ok_or_else(bad)?;
                if indent <= 4 {
                    let (name, v) = pair(line)?;
                    current = name;
                    view.section(name, v)?;
                } else {
                    view.item(current, indent, line)?;
                }
            }
            _ => return Err(bad()),
        }
    }
    check(!views.is_empty())?;
    let mut names = BTreeSet::new();
    for view in &views {
        view.finish()?;
        check(names.insert(&view.name))?;
    }
    Ok(views)
}
