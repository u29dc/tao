//! Structural validation for Markdown frontmatter and Base view declarations.
//! No tags, includes, expressions or links are evaluated. Read from disk so a
//! newly edited source can be checked without waiting for a fresh snapshot.
use crate::{Result, arg, bad, check, flag, index, number, reader, scan};
use serde_json::{Value, json};
use std::{collections::HashSet, path::Path};

const MAX_BYTES: usize = 1 << 20;
const MAX_ERRORS: usize = 16;
const MAX_NEST: usize = 64;

pub fn run(root: &Path, args: &[String]) -> Result<Value> {
    let limit = number(args, "--limit", 100, 10_000)?;
    let recursive = flag(args, "--recursive");
    let mut scope = arg(args, "--path");
    let mut tokens = args.iter().skip(1);
    while let Some(token) = tokens.next() {
        match token.as_str() {
            "--recursive" => {}
            "--path" | "--limit" => {
                tokens.next().ok_or_else(bad)?;
            }
            _ => {
                check(scope.is_none() && !token.starts_with("--"))?;
                scope = Some(token);
            }
        }
    }
    let scope = match scope {
        None | Some(".") => "",
        Some(s) => {
            let relative = s.strip_suffix('/').unwrap_or(s);
            check(
                !relative
                    .split('/')
                    .any(|part| matches!(part, "" | "." | "..")),
            )?;
            relative
        }
    };
    let (paths, stamps) = scan::scan(root)?;
    let (mut checked, mut invalid) = (0, 0);
    let mut diagnostics = Vec::new();
    for (path, stamp) in paths.into_iter().zip(stamps) {
        if !reader::in_scope(&path, scope) {
            continue;
        }
        if path != scope && !recursive && path.rsplit_once('/').map_or("", |(dir, _)| dir) != scope
        {
            continue;
        }
        let base = index::is(&path, "base");
        if !base && !index::is(&path, "md") {
            continue;
        }
        let body = index::body(root, &path, stamp)?;
        let errors = diagnose(&body, base);
        checked += 1;
        if !errors.is_empty() {
            invalid += 1;
            if diagnostics.len() < limit {
                diagnostics.push(json!({"path":path,"errors":errors}));
            }
        }
    }
    check(checked > 0)?;
    Ok(json!({"checked":checked,"invalid":invalid,"diagnostics":diagnostics}))
}

fn scalar(text: &str) -> &str {
    let s = text.trim_ascii();
    if s.len() >= 2 && s.starts_with(['\'', '"']) && s.as_bytes().first() == s.as_bytes().last() {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

#[derive(Default)]
struct Issues {
    entries: Vec<String>,
    line: usize,
}
impl Issues {
    fn error(&mut self, message: &str) {
        if self.entries.len() < MAX_ERRORS {
            self.entries.push(format!("line {}: {message}", self.line));
        }
    }
}

#[derive(Default)]
struct Flow {
    quote: u8,
    stack: Vec<u8>,
    opened: usize,
}
impl Flow {
    fn open(&self) -> bool {
        self.quote != 0 || !self.stack.is_empty()
    }

    /// Recognize a delimiter only where a value can start. Apostrophes in
    /// plain text, colons in URLs and quoted comment markers are content.
    fn split<'a>(&mut self, text: &'a str, issues: &mut Issues) -> Option<(&'a str, &'a str)> {
        let continued = self.open();
        let mut colon = None;
        let mut entry = true;
        let d = text.as_bytes();
        let mut i = 0;
        while i < d.len() {
            let c = d[i];
            if self.quote != 0 {
                if (c == b'\\' && self.quote == b'"')
                    || (c == b'\'' && self.quote == c && d.get(i + 1) == Some(&c))
                {
                    i += 1;
                } else if c == self.quote {
                    self.quote = 0;
                }
            } else {
                match c {
                    b'#' if i == 0 || d[i - 1].is_ascii_whitespace() => break,
                    b':' if d.get(i + 1).is_none_or(u8::is_ascii_whitespace) => {
                        if self.stack.is_empty() {
                            colon.get_or_insert(i);
                        }
                        entry = true;
                    }
                    b'\'' | b'"' if entry => {
                        if !self.open() {
                            self.opened = issues.line;
                        }
                        self.quote = c;
                        entry = false;
                    }
                    b'[' | b'{' if entry => {
                        if self.stack.len() >= MAX_NEST {
                            issues.error("YAML nesting exceeds 64 levels");
                            return None;
                        }
                        if !self.open() {
                            self.opened = issues.line;
                        }
                        self.stack.push(if c == b'[' { b']' } else { b'}' });
                    }
                    b'}' | b']' if entry || !self.stack.is_empty() => {
                        if self.stack.pop() != Some(c) {
                            issues.error("mismatched YAML bracket");
                        }
                        entry = false;
                    }
                    b',' if !self.stack.is_empty() => entry = true,
                    b' ' | b'\t' => {}
                    _ => entry = false,
                }
            }
            i += 1;
        }
        if continued {
            return None;
        }
        let line = &text[..i.min(d.len())];
        Some(if let Some(pos) = colon {
            (scalar(&line[..pos]), line[pos + 1..].trim_ascii())
        } else {
            ("", line.trim_ascii())
        })
    }
}

#[derive(Default)]
struct Views<'a> {
    active: bool,
    indent: Option<usize>,
    field: Option<usize>,
    count: usize,
    names: HashSet<String>,
    fields: HashSet<&'a str>,
}

fn view_type(value: &str, issues: &mut Issues) {
    if !scalar(value).eq_ignore_ascii_case("table") {
        issues.error("unsupported Base view type, expected table");
    }
}

impl<'a> Views<'a> {
    fn inline(&mut self, value: &str, issues: &mut Issues) {
        let Some(inner) = value.strip_prefix('[').and_then(|x| x.strip_suffix(']')) else {
            issues.error("views must be a sequence of Base views");
            return;
        };
        if inner.trim_start().starts_with('{') {
            issues.error("inline Base view mappings require block style for validation");
            return;
        }
        for name in inner.split(',').filter(|entry| !scalar(entry).is_empty()) {
            self.count += 1;
            view_type(name, issues);
        }
    }
    fn row(
        &mut self,
        indent: usize,
        position: usize,
        key: &'a str,
        value: &str,
        issues: &mut Issues,
    ) {
        let item = position > indent;
        if !item && indent == 0 {
            self.active = key == "views";
            if self.active && !value.is_empty() {
                self.inline(value, issues);
                self.active = false;
            }
            return;
        }
        if !self.active {
            return;
        }
        if self.indent.is_none_or(|n| indent <= n) {
            if !item || self.indent.is_some_and(|n| n != indent) {
                issues.error("expected a list item under views");
                return;
            }
            self.indent = Some(indent);
            self.field = (!value.is_empty() || !key.is_empty()).then_some(position);
            self.count += 1;
            self.fields.clear();
            if key.is_empty() && !value.is_empty() {
                view_type(value, issues);
                return;
            }
        }
        if key.is_empty() {
            return;
        }
        if *self.field.get_or_insert(position) != position {
            if key == "direction"
                && !matches!(scalar(value).to_ascii_lowercase().as_str(), "asc" | "desc")
            {
                issues.error("invalid sort direction, expected asc or desc");
            }
            return;
        }
        let canonical = match key {
            "order" => "columns",
            "sort" => "sorts",
            "groupBy" => "group_by",
            other => other,
        };
        if !self.fields.insert(canonical) {
            issues.error("duplicate or conflicting Base view field");
        }
        if key == "type" {
            view_type(value, issues);
        }
        if key == "name" {
            let name = scalar(value).trim().to_ascii_lowercase();
            if name.is_empty() {
                issues.error("empty Base view name");
            } else if !self.names.insert(name) {
                issues.error("duplicate Base view name");
            }
        }
    }
}

pub fn diagnose(body: &str, base: bool) -> Vec<String> {
    let text = &body[..body.floor_char_boundary(body.len().min(MAX_BYTES))];
    let mut lines = text.trim_start_matches('\u{feff}').lines().enumerate();
    if !base
        && lines
            .next()
            .is_none_or(|(_, row)| row.trim_ascii_end() != "---")
    {
        return Vec::new();
    }
    let mut issues = Issues {
        line: 1,
        ..Default::default()
    };
    let mut keys = HashSet::new();
    let mut views = Views::default();
    let mut flow = Flow::default();
    let mut literal = None;
    let mut closed = base;
    for (i, raw) in lines {
        if issues.entries.len() >= MAX_ERRORS {
            break;
        }
        issues.line = i + 1;
        let raw = raw.trim_ascii_end();
        if !base && matches!(raw, "---" | "...") {
            closed = true;
            break;
        }
        let row = raw.trim_start_matches(' ');
        let indent = raw.len() - row.len();
        if row.is_empty() || row.starts_with('#') || literal.is_some_and(|n| indent > n) {
            continue;
        }
        literal = None;
        if row.starts_with('\t') {
            issues.error("tab in YAML indentation");
        }
        let item = row == "-" || row.starts_with("- ") || row.starts_with("-\t");
        let text = if item {
            row[1..].trim_ascii_start()
        } else {
            row
        };
        let Some((key, value)) = flow.split(text, &mut issues) else {
            continue;
        };
        if value.starts_with(['|', '>']) {
            literal = Some(indent);
        }
        if indent == 0 && !item {
            if key.is_empty() {
                issues.error("expected a YAML key and colon");
            } else if !keys.insert(key) {
                issues.error("duplicate top-level key");
            }
        } else if keys.is_empty() {
            issues.error("expected top-level YAML mapping");
        }
        if base {
            views.row(indent, raw.len() - text.len(), key, value, &mut issues);
        }
    }
    if (!closed || base) && body.len() > MAX_BYTES {
        issues.error("metadata exceeds 1 MiB validation limit");
    } else if !closed {
        issues.error("missing closing frontmatter delimiter");
    }
    if flow.open() {
        issues.line = flow.opened;
        issues.error("unterminated YAML quote or flow collection");
    }
    if base && views.count == 0 {
        issues.line = 1;
        issues.error("Base requires at least one view under views");
    }
    issues.entries
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn markdown_headers_only() {
        for s in [
            "# Title\n---\nnot a header",
            "\u{feff}---\r\nname: X\r\n...\r\n",
            "---\nup: \"[[A|B]]\"\nitems: [a, 'b,c'] # [\nlinks:\n  - '[[B]]'\ntitle: a child's record\n---\n",
            "---\nitems: [\n  a, \"[x\"]\nbody: |-\n  unmatched [\n---",
        ] {
            assert!(diagnose(s, false).is_empty(), "{s}");
        }
        for s in [
            "---\nname: X\n",
            "---\n- list\n---",
            "---\nplain\n---",
            "---\na: X\n'a': Y\n---",
            "---\nlabels:\n\t- bad\n---",
            "---\nlabels: [a}\n---",
        ] {
            assert!(!diagnose(s, false).is_empty(), "{s}");
        }
        assert_eq!(
            diagnose("---\na: X\nb: [a, b\n---", false),
            ["line 3: unterminated YAML quote or flow collection"]
        );
    }

    #[test]
    fn base_declarations() {
        for s in [
            "views: [table]",
            "views:\n- table\n- name: Another\n  columns: [title]",
            "filters:\n  and:\n    - file.inFolder(\"Notes\")\nviews:\n  - type: table\n    name: Table\n    sort:\n      - property: priority\n        direction: DESC",
        ] {
            assert!(diagnose(s, true).is_empty(), "{s}");
        }
        for s in [
            "views: []",
            "views: table",
            "views:\n- type: timeline",
            "views:\n  - name: A\n  - name: 'a'",
            "views:\n  - type: table\n    sort: []\n    sorts: []",
            "views:\n  - type: table\n    sort:\n      - key: x\n        direction: up",
            "filters:\n  and: []",
        ] {
            assert!(!diagnose(s, true).is_empty(), "{s}");
        }
    }

    #[test]
    fn diagnostics_are_bounded() {
        assert_eq!(
            diagnose(&format!("---\n{}---", "bad\n".repeat(100)), false).len(),
            16
        );
        assert!(
            diagnose(&format!("---\nx: {}\n---", "[".repeat(500)), false)[0].contains("nesting")
        );
        let large = "🚗".repeat(MAX_BYTES / 4);
        assert!(diagnose(&format!("---\nx: {large}\n---"), false)[0].contains("limit"));
        assert!(diagnose(&format!("---\nx: fine\n---\n{large}"), false).is_empty());
    }
}
