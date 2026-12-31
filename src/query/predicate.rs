//! Bounded, short-circuiting expression grammar. Collected field names let
//! path-only projections skip document bodies altogether.
use crate::{Result, bad, check};
use serde_json::Value;
use std::borrow::Cow;

#[derive(Default)]
pub(super) struct Plan {
    pub keys: Vec<String>,
    pub fields: Vec<String>,
}

fn ident(x: u8) -> bool {
    x.is_ascii_alphanumeric() || matches!(x, b'_' | b'.' | b'-')
}

impl Plan {
    pub fn slot(&mut self, key: &str) -> Result<usize> {
        if let Some(i) = self.keys.iter().position(|k| k == key) {
            return Ok(i);
        }
        check(
            !key.is_empty() && key.len() <= 256 && key.bytes().all(ident) && self.keys.len() < 128,
        )?;
        match key {
            "path" | "title" | "file.path" | "file.name" | "file.ext" | "file.folder" => {}
            "file_id" | "matched_in" | "indexed_at" => return Err(bad()),
            _ => {
                let field = key.strip_prefix("note.").unwrap_or(key);
                check(!field.is_empty() && !field.contains('.'))?;
                self.fields.push(field.into());
            }
        }
        self.keys.push(key.into());
        Ok(self.keys.len() - 1)
    }
}

pub(super) enum Expr {
    Not(Box<Self>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Test(usize, String, Value),
}

fn plain(value: &Value) -> Cow<'_, str> {
    value
        .as_str()
        .map_or_else(|| Cow::Owned(value.to_string()), Cow::Borrowed)
}

impl Expr {
    pub fn parse(p: &mut Plan, s: &str) -> Result<Self> {
        check(s.len() <= 16384)?;
        let mut parser = Parser {
            rest: s,
            remaining: 128,
            plan: p,
        };
        let tree = parser.expression(0)?;
        check(parser.rest.trim_ascii().is_empty())?;
        Ok(tree)
    }
    pub fn matches(&self, row: &[Value]) -> Result<bool> {
        let (col, op, y) = match self {
            Self::Not(e) => return Ok(!e.matches(row)?),
            Self::And(a, b) => return Ok(a.matches(row)? && b.matches(row)?),
            Self::Or(a, b) => return Ok(a.matches(row)? || b.matches(row)?),
            Self::Test(col, op, y) => (*col, op.as_str(), y),
        };
        let x = &row[col];
        match op {
            "==" => return Ok(x == y),
            "!=" => return Ok(x != y),
            _ if x.is_null() || y.is_null() => return Ok(false),
            "contains" => {
                let needle = y.as_str().ok_or_else(bad)?;
                if let Some(list) = x.as_array() {
                    for item in list {
                        if item
                            .as_str()
                            .ok_or_else(bad)?
                            .to_lowercase()
                            .contains(needle)
                        {
                            return Ok(true);
                        }
                    }
                    return Ok(false);
                }
                return Ok(plain(x).to_lowercase().contains(needle));
            }
            _ if x.is_array() => return Err(bad()),
            "startswith" | "starts_with" => return Ok(plain(x).starts_with(plain(y).as_ref())),
            "endswith" | "ends_with" => return Ok(plain(x).ends_with(plain(y).as_ref())),
            _ => {}
        }
        let cmp = match (x, y) {
            (Value::String(a), Value::String(b)) => a.cmp(b),
            _ => x
                .as_i64()
                .ok_or_else(bad)?
                .cmp(&y.as_i64().ok_or_else(bad)?),
        };
        match op {
            ">" => Ok(cmp.is_gt()),
            "<" => Ok(cmp.is_lt()),
            ">=" => Ok(cmp.is_ge()),
            "<=" => Ok(cmp.is_le()),
            _ => Err(bad()),
        }
    }
}

struct Parser<'a, 'p> {
    rest: &'a str,
    remaining: usize,
    plan: &'p mut Plan,
}
impl<'a> Parser<'a, '_> {
    fn charge(&mut self) -> Result<()> {
        self.remaining = self.remaining.checked_sub(1).ok_or_else(bad)?;
        Ok(())
    }
    fn take(&mut self, token: &str) -> bool {
        self.rest = self.rest.trim_ascii_start();
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            true
        } else {
            false
        }
    }
    fn word(&mut self) -> Result<&'a str> {
        let rest = self.rest.trim_ascii_start();
        let count = rest.bytes().take_while(|&x| ident(x)).count();
        check(count > 0)?;
        self.rest = &rest[count..];
        Ok(&rest[..count])
    }
    fn keyword(&mut self, s: &str) -> bool {
        let old = self.rest;
        if self.word().is_ok_and(|w| w.eq_ignore_ascii_case(s)) {
            return true;
        }
        self.rest = old;
        false
    }
    fn expression(&mut self, depth: usize) -> Result<Expr> {
        let mut item = self.group(depth)?;
        while self.keyword("or") {
            self.charge()?;
            item = Expr::Or(Box::new(item), Box::new(self.group(depth)?));
        }
        Ok(item)
    }
    fn group(&mut self, depth: usize) -> Result<Expr> {
        let mut item = self.atom(depth)?;
        while self.keyword("and") {
            self.charge()?;
            item = Expr::And(Box::new(item), Box::new(self.atom(depth)?));
        }
        Ok(item)
    }
    fn atom(&mut self, depth: usize) -> Result<Expr> {
        check(depth < 24)?;
        if self.take("(") {
            let e = self.expression(depth + 1)?;
            check(self.take(")"))?;
            return Ok(e);
        }
        self.charge()?;
        if self.keyword("not") {
            return Ok(Expr::Not(Box::new(self.atom(depth + 1)?)));
        }
        let key = self.word()?;
        let slot = self.plan.slot(key)?;
        let op = if let Some(op) = ["==", "!=", ">=", "<=", ">", "<"]
            .into_iter()
            .find(|s| self.take(s))
        {
            op.into()
        } else {
            let op = self.word()?.to_ascii_lowercase();
            check(matches!(
                &*op,
                "contains" | "startswith" | "starts_with" | "endswith" | "ends_with"
            ))?;
            op
        };
        let mut literal = self.literal()?;
        if op.as_bytes()[0].is_ascii_alphabetic() {
            check(!literal.is_null())?;
        }
        if op == "contains" {
            literal = Value::String(plain(&literal).to_lowercase());
        }
        Ok(Expr::Test(slot, op, literal))
    }
    fn literal(&mut self) -> Result<Value> {
        self.rest = self.rest.trim_ascii_start();
        let original = self.rest;
        if let Some(&quote @ (b'"' | b'\'')) = original.as_bytes().first() {
            let mut escaped = false;
            for (i, b) in original.bytes().enumerate().skip(1) {
                if escaped {
                    check(quote == b'"' || b == quote || b == b'\\')?;
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == quote {
                    self.rest = &original[i + 1..];
                    return if quote == b'"' {
                        Ok(Value::String(serde_json::from_str(&original[..=i])?))
                    } else {
                        Ok(Value::String(
                            original[1..i].replace("\\'", "'").replace("\\\\", "\\"),
                        ))
                    };
                }
            }
            return Err(bad());
        }
        match self.word()?.to_ascii_lowercase().as_str() {
            "true" => Ok(true.into()),
            "false" => Ok(false.into()),
            "null" => Ok(Value::Null),
            n => Ok(n.parse::<i64>().map_err(|_| bad())?.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn typed_short_circuit() {
        let mut p = Plan::default();
        let e = Expr::parse(
            &mut p,
            "title == 'A' OR (priority > 2 and not done == true) AND refs contains 'CAFÉ'",
        )
        .unwrap();
        assert_eq!(p.fields, ["priority", "done", "refs"]);
        assert!(
            e.matches(&[json!("A"), json!("two"), json!(false), json!([])])
                .unwrap()
        );
        assert!(
            e.matches(&[json!("B"), json!("two"), json!(false), json!([])])
                .is_err()
        );
        assert!(
            e.matches(&[json!("B"), json!(5), json!(false), json!(["Café"])])
                .unwrap()
        );
        assert!(
            !e.matches(&[json!("B"), json!(5), json!(true), json!(["café"])])
                .unwrap()
        );
    }
    #[test]
    fn malformed_queries() {
        for s in [
            "",
            "title starts 'A'",
            "title == 'A' or",
            "done",
            "path contains null",
            "a >= 4.3",
            "(done== false",
            "title === 'x'",
            "title == 'a' extra",
            "file_id == 3",
            "x > 'a\\x'",
        ] {
            assert!(Expr::parse(&mut Plan::default(), s).is_err(), "{s}");
        }
        for s in [
            "not ".repeat(24) + "x == 1",
            "x == 1 or ".repeat(65) + "x == 1",
        ] {
            assert!(Expr::parse(&mut Plan::default(), &s).is_err());
        }
    }
}
