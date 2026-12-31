//! TOON 0.7 layout. Keep the first row's column order and only tabulate
//! objects with the same nested keys and primitive leaves throughout.
use crate::{Result, bad, check};
use serde_json::Value;
use std::fmt::Write;

fn numeric(value: &str) -> bool {
    fn unsigned(s: &str) -> &str {
        s.strip_prefix(['+', '-']).unwrap_or(s)
    }
    fn digits(s: &str) -> bool {
        !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
    }
    let v = unsigned(value);
    let mantissa = if let Some((before, exp)) = v.split_once(['e', 'E']) {
        if !digits(unsigned(exp)) {
            return false;
        }
        before
    } else {
        v
    };
    mantissa.split_once('.').map_or_else(
        || digits(mantissa),
        |(before, after)| digits(before) && digits(after),
    )
}

fn string(out: &mut String, s: &str, key: bool) {
    let bare = !s.is_empty()
        && if key {
            s.bytes().enumerate().all(|(i, b)| {
                b == b'_' || b.is_ascii_alphabetic() || i > 0 && (b == b'.' || b.is_ascii_digit())
            })
        } else {
            !s.starts_with([' ', '-', '#'])
                && !s.ends_with(' ')
                && !matches!(s, "true" | "false" | "null")
                && !numeric(s)
                && !s.bytes().any(|b| b < 32 || b":\"\\,[]{}".contains(&b))
        };
    if bare && !(out.is_empty() && s.starts_with('\u{feff}')) {
        out.push_str(s);
        return;
    }
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn scalar(out: &mut String, v: &Value) {
    match v {
        Value::String(s) => string(out, s, false),
        Value::Number(n) if n.is_f64() => {
            let num = n.as_f64().unwrap_or_default();
            if num == 0.0 {
                out.push('0')
            } else {
                let _ = write!(out, "{num}");
            }
        }
        _ => out.push_str(&v.to_string()),
    }
}

fn compatible(template: &Value, row: &Value, depth: usize) -> bool {
    let (Some(a), Some(b)) = (template.as_object(), row.as_object()) else {
        return false;
    };
    depth <= 32
        && !a.is_empty()
        && a.len() <= 128
        && a.len() == b.len()
        && a.iter().all(|(key, x)| {
            b.get(key).is_some_and(|y| {
                if x.is_object() {
                    compatible(x, y, depth + 1)
                } else {
                    !x.is_array() && !y.is_array() && !y.is_object()
                }
            })
        })
}

fn cells(out: &mut String, template: &Value, row: Option<&Value>) -> Result<()> {
    for (i, (k, v)) in template.as_object().ok_or_else(bad)?.iter().enumerate() {
        if i > 0 {
            out.push(',')
        }
        if row.is_none() {
            string(out, k, true)
        }
        let cell = row.and_then(|r| r.get(k));
        if v.is_object() {
            if row.is_none() {
                out.push('{')
            }
            cells(out, v, cell)?;
            if row.is_none() {
                out.push('}')
            }
        } else if let Some(val) = cell {
            scalar(out, val);
        }
    }
    Ok(())
}

fn indent(out: &mut String, level: usize) {
    for _ in 0..level {
        out.push_str("  ")
    }
}
fn table(out: &mut String, v: &Value, depth: usize) -> Result<bool> {
    let (n, first, keyed) = match v {
        Value::Array(a) if !a.is_empty() && a.iter().all(|r| compatible(&a[0], r, 0)) => {
            (a.len(), &a[0], false)
        }
        Value::Object(m) if m.len() >= 2 => {
            let first = m.values().next().ok_or_else(bad)?;
            if !m.values().all(|r| compatible(first, r, 0)) {
                return Ok(false);
            }
            (m.len(), first, true)
        }
        _ => return Ok(false),
    };
    let _ = write!(out, "[{n}{}]{{", if keyed { ":" } else { "" });
    cells(out, first, None)?;
    out.push_str("}:\n");
    if let Some(m) = v.as_object() {
        for (k, row) in m {
            indent(out, depth + 1);
            string(out, k, true);
            out.push_str(": ");
            cells(out, first, Some(row))?;
            out.push('\n');
        }
    } else if let Some(a) = v.as_array() {
        for row in a {
            indent(out, depth + 1);
            cells(out, first, Some(row))?;
            out.push('\n');
        }
    }
    Ok(true)
}

#[derive(PartialEq)]
enum Place {
    Root,
    Field,
    Item,
}

fn emit(out: &mut String, v: &Value, depth: usize, place: Place) -> Result<()> {
    check(depth <= 64)?;
    if place != Place::Item && table(out, v, depth)? {
        return Ok(());
    }
    match v {
        Value::Object(m) => {
            if place == Place::Field {
                out.push_str(":\n")
            }
            let level = if place == Place::Root {
                depth
            } else {
                depth + 1
            };
            for (i, (key, value)) in m.iter().enumerate() {
                if i > 0 || place != Place::Item {
                    indent(out, level);
                }
                string(out, key, true);
                emit(out, value, level, Place::Field)?;
            }
        }
        Value::Array(a) if a.is_empty() => {
            if place == Place::Field {
                out.push_str(": ")
            }
            out.push_str(if place == Place::Item {
                "[0]:\n"
            } else {
                "[]\n"
            });
        }
        Value::Array(a) => {
            let _ = write!(out, "[{}]:", a.len());
            if a.iter().all(|x| !x.is_array() && !x.is_object()) {
                for (i, item) in a.iter().enumerate() {
                    out.push(if i == 0 { ' ' } else { ',' });
                    scalar(out, item);
                }
                out.push('\n');
            } else {
                out.push('\n');
                for item in a {
                    indent(out, depth + 1);
                    if item.as_object().is_some_and(|m| m.is_empty()) {
                        out.push_str("-\n");
                    } else {
                        out.push_str("- ");
                        emit(out, item, depth + 1, Place::Item)?;
                    }
                }
            }
        }
        _ => {
            if place == Place::Field {
                out.push_str(": ")
            }
            scalar(out, v);
            out.push('\n');
        }
    }
    Ok(())
}

pub fn render(value: &Value) -> Result<String> {
    let mut out = String::new();
    emit(&mut out, value, 0, Place::Root)?;
    if out.is_empty() {
        out.push('\n')
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn shape_and_envelope() {
        let v = json!({"ok":true,"data":{"total":2,"items":[{"path":"Start.md"},{"path":"Z, example.md"}]}});
        assert_eq!(
            render(&v).unwrap(),
            "ok: true\ndata:\n  total: 2\n  items[2]{path}:\n    Start.md\n    \"Z, example.md\"\n"
        );
        let v = json!({"rows":[{"name":"A","n":{"a":1,"b":2}},{"n":{"b":4,"a":3},"name":"B"}]});
        assert_eq!(
            render(&v).unwrap(),
            "rows[2]{name,n{a,b}}:\n  A,1,2\n  B,3,4\n"
        );
        assert_eq!(
            render(&json!({"a":{"x":true},"b":{"x":null}})).unwrap(),
            "[2:]{x}:\n  a: true\n  b: null\n"
        );
    }
    #[test]
    fn lists_and_scalars() {
        assert_eq!(render(&json!({"rows":[[],null,{},[false,true],{"nested":[{"x":4}],"done":true}],"none":[]})).unwrap(),
        "rows[5]:\n  - [0]:\n  - null\n  -\n  - [2]: false,true\n  - nested[1]{x}:\n      4\n    done: true\nnone: []\n");
        assert_eq!(
            render(&json!([
                0.0,
                -0.0,
                15.0,
                1e-7,
                -3.4e4,
                0.44,
                u64::MAX,
                "1e-7"
            ]))
            .unwrap(),
            "[8]: 0,0,15,0.0000001,-34000,0.44,18446744073709551615,\"1e-7\"\n"
        );
        assert_eq!(
            render(&json!(["\u{8}\u{c}", "-x", "#c", "true", "05", "é"])).unwrap(),
            "[6]: \"\\u0008\\u000c\",\"-x\",\"#c\",\"true\",\"05\",é\n"
        );
    }
}
