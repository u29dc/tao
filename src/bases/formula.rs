//! Bounded formulas with no property traversal, dynamic calls, cycles or clock.
//! Validate the whole expression up front and evaluate only the chosen branch.
use super::{Row, Value, bad, check, display, plan::key, scalar, text};
use crate::Result;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
pub(super) struct Date(i32);

impl Date {
    // Proleptic Gregorian ordinal, with 0000-01-01 at day zero.
    fn year_start(y: i32) -> i32 {
        365 * y + (y + 3).div_euclid(4) - (y + 99).div_euclid(100) + (y + 399).div_euclid(400)
    }

    fn month_lengths(y: i32) -> [i32; 12] {
        let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
        [
            31,
            28 + i32::from(leap),
            31,
            30,
            31,
            30,
            31,
            31,
            30,
            31,
            30,
            31,
        ]
    }

    pub fn parse(raw: &str) -> Result<Self> {
        check(
            raw.len() == 10
                && raw.bytes().enumerate().all(|(i, b)| {
                    if matches!(i, 4 | 7) {
                        b == b'-'
                    } else {
                        b.is_ascii_digit()
                    }
                }),
        )?;
        let year = raw[..4].parse::<i32>().map_err(|_| bad())?;
        let month = raw[5..7].parse::<usize>().map_err(|_| bad())?;
        let day = raw[8..].parse::<i32>().map_err(|_| bad())?;
        let lengths = Self::month_lengths(year);
        check((1..=12).contains(&month) && (1..=lengths[month - 1]).contains(&day))?;
        Ok(Self(
            Self::year_start(year) + lengths[..month - 1].iter().sum::<i32>() + day - 1,
        ))
    }

    pub fn shift(self, by: i32) -> Result<String> {
        let ordinal = self.0.checked_add(by).ok_or_else(bad)?;
        // A four-digit input year plus or minus at most 10,000 years.
        check((Self::year_start(-10_000)..Self::year_start(20_000)).contains(&ordinal))?;
        let (mut year, mut high) = (-10_000_i32, 20_000_i32);
        while high - year > 1 {
            let test = (year + high) / 2;
            if Self::year_start(test) > ordinal {
                high = test;
            } else {
                year = test;
            }
        }
        let mut day = ordinal - Self::year_start(year) + 1;
        for (index, length) in Self::month_lengths(year).into_iter().enumerate() {
            if day <= length {
                let sign = if year < 0 { "-" } else { "" };
                return Ok(format!("{sign}{:04}-{:02}-{day:02}", year.abs(), index + 1));
            }
            day -= length;
        }
        Err(bad())
    }
}

#[derive(Default)]
pub(super) struct Formulas {
    pub roots: BTreeMap<String, Expr>,
    pub fields: BTreeSet<String>,
    pub dated: bool,
    nodes: usize,
}

pub(super) enum Expr {
    If(Box<[Expr; 3]>),
    Not(Box<Expr>),
    Scalar(Value),
    Field(String),
    Empty(String),
    Day(i32),
    Compare(&'static str, Box<[Expr; 2]>),
}

fn truth(value: &Value) -> Result<bool> {
    match value {
        Value::Bool(v) => Ok(*v),
        Value::Null => Ok(false),
        _ => Err(bad()),
    }
}

impl Expr {
    pub fn eval(&self, row: &Row<'_>, date: Option<Date>) -> Result<Value> {
        match self {
            Self::If(args) => {
                let yes = truth(&args[0].eval(row, date)?)?;
                args[if yes { 1 } else { 2 }].eval(row, date)
            }
            Self::Not(v) => Ok((!truth(&v.eval(row, date)?)?).into()),
            Self::Scalar(s) => Ok(s.clone()),
            Self::Field(k) => Ok(row.get(k)),
            Self::Empty(k) => Ok(display(&row.get(k)).is_empty().into()),
            Self::Day(by) => Ok(date.ok_or_else(bad)?.shift(*by)?.into()),
            Self::Compare(op, args) => {
                let a = args[0].eval(row, date)?;
                let b = args[1].eval(row, date)?;
                match *op {
                    "==" => return Ok((a == b).into()),
                    "!=" => return Ok((a != b).into()),
                    _ if a.is_null() || b.is_null() => return Ok(false.into()),
                    _ => (),
                }
                if args.iter().any(|e| matches!(e, Self::Day(_))) {
                    Date::parse(a.as_str().ok_or_else(bad)?)?;
                    Date::parse(b.as_str().ok_or_else(bad)?)?;
                }
                let order = match (&a, &b) {
                    (Value::String(a), Value::String(b)) => a.cmp(b),
                    _ => a
                        .as_i64()
                        .ok_or_else(bad)?
                        .cmp(&b.as_i64().ok_or_else(bad)?),
                };
                Ok(match *op {
                    ">" => order.is_gt(),
                    "<" => order.is_lt(),
                    ">=" => order.is_ge(),
                    "<=" => order.is_le(),
                    _ => return Err(bad()),
                }
                .into())
            }
        }
    }
}

impl Formulas {
    pub fn define(&mut self, name: String, code: &str) -> Result<()> {
        check(!name.contains('.') && code.len() <= 16384 && self.roots.len() < 32)?;
        let mut parser = Parser {
            rest: code,
            formulas: self,
        };
        let expr = parser.expression(0)?;
        check(parser.rest.trim().is_empty())?;
        check(self.roots.insert(format!("formula.{name}"), expr).is_none())
    }
}

struct Parser<'a, 'p> {
    rest: &'a str,
    formulas: &'p mut Formulas,
}

impl Parser<'_, '_> {
    fn take(&mut self, token: &str) -> bool {
        self.rest = self.rest.trim_start();
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            true
        } else {
            false
        }
    }

    fn quoted(&mut self) -> Result<String> {
        self.rest = self.rest.trim_start();
        let bytes = self.rest.as_bytes();
        let quote = *bytes.first().ok_or_else(bad)?;
        check(matches!(quote, b'"' | b'\''))?;
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == quote {
                let (value, rest) = self.rest.split_at(i + 1);
                self.rest = rest;
                return text(value);
            }
            if quote == b'"' && bytes[i] == b'\\' {
                i += 1;
            }
            i += 1;
        }
        Err(bad())
    }

    fn count(&mut self) -> Result<()> {
        self.formulas.nodes += 1;
        check(self.formulas.nodes <= 512)
    }

    fn atom(&mut self, depth: usize) -> Result<Expr> {
        check(depth < 32)?;
        self.count()?;
        if self.take("!") {
            return Ok(Expr::Not(Box::new(self.atom(depth + 1)?)));
        }
        if self.take("if(") {
            let condition = self.expression(depth + 1)?;
            check(self.take(","))?;
            let yes = self.expression(depth + 1)?;
            check(self.take(","))?;
            let no = self.expression(depth + 1)?;
            check(self.take(")"))?;
            return Ok(Expr::If(Box::new([condition, yes, no])));
        }
        if self.take("today()") {
            self.formulas.dated = true;
            let minus = self.take("-");
            let days = if minus || self.take("+") {
                let duration = self.quoted()?;
                let n = duration
                    .strip_suffix('d')
                    .ok_or_else(bad)?
                    .parse::<u32>()
                    .map_err(|_| bad())?;
                check(n <= 3_652_425)?;
                if minus { -(n as i32) } else { n as i32 }
            } else {
                0
            };
            return Ok(Expr::Day(days));
        }
        if self.rest.starts_with(['"', '\'']) {
            return Ok(Expr::Scalar(self.quoted()?.into()));
        }
        let n = self
            .rest
            .bytes()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.'))
            .count();
        check(n > 0)?;
        let (token, rest) = self.rest.split_at(n);
        self.rest = rest;
        if token.as_bytes()[0].is_ascii_digit() {
            return Ok(Expr::Scalar(
                token.parse::<i64>().map_err(|_| bad())?.into(),
            ));
        }
        if matches!(token, "true" | "false" | "null") {
            return Ok(Expr::Scalar(scalar(token)?));
        }
        let blank = token.strip_suffix(".isEmpty");
        if blank.is_some() {
            check(self.take("()"))?;
        }
        let field = key(blank.unwrap_or(token))?;
        check(!field.starts_with("formula."))?;
        self.formulas.fields.insert(field.clone());
        Ok(if blank.is_some() {
            Expr::Empty(field)
        } else {
            Expr::Field(field)
        })
    }

    fn expression(&mut self, depth: usize) -> Result<Expr> {
        let left = self.atom(depth)?;
        for op in ["==", "!=", ">=", "<=", ">", "<"] {
            if self.take(op) {
                self.count()?;
                return Ok(Expr::Compare(op, Box::new([left, self.atom(depth)?])));
            }
        }
        Ok(left)
    }
}
