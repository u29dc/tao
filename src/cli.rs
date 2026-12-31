//! Parse arguments once, before opening files. Never silently widen a query.
use crate::{Result, bad, check};
use serde_json::{Value, json};

pub const HELP: &str = include_str!("help.txt");
const COMMANDS: &[&str] = &[
    "tools",
    "health",
    "config show",
    "vault open",
    "vault reindex",
    "vault preflight",
    "search",
    "doc read",
    "doc list",
    "files list",
    "graph links",
    "graph evidence",
    "graph neighborhood",
    "graph walk",
    "graph path",
    "graph related",
    "graph audit",
    "task list",
    "meta aliases",
    "meta tags",
    "meta properties",
    "meta headings",
    "base list",
    "base schema",
    "base view",
    "validate",
    "query",
    "serve",
    "vault refresh",
];
pub fn tools() -> Value {
    json!({"commands":COMMANDS, "help":HELP,"version":env!("CARGO_PKG_VERSION"),"processors":["markdown","base","canvas","text","pdf","image_ocr_on_request","inventory"],"vault_writes":false})
}
// A literal filename can look like a switch. Consume each value exactly once.
fn options(args: &[String]) -> impl Iterator<Item = (&str, Option<&str>)> {
    let mut tokens = args.iter().skip_while(|v| !v.starts_with("--"));
    std::iter::from_fn(move || {
        let key = tokens.next()?.as_str();
        let val = if switch(key) {
            None
        } else {
            Some(tokens.next()?.as_str())
        };
        Some((key, val))
    })
}
pub fn flag(args: &[String], key: &str) -> bool {
    options(args).any(|(k, _)| k == key)
}
pub fn arg<'a>(args: &'a [String], key: &str) -> Option<&'a str> {
    options(args).find(|(k, _)| *k == key)?.1
}
pub fn number(args: &[String], key: &str, default: usize, max: usize) -> Result<usize> {
    let Some(v) = arg(args, key) else {
        return Ok(default);
    };
    check(!v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))?;
    let n = v.parse().map_err(|_| bad())?;
    check(n <= max)?;
    Ok(n)
}
#[derive(Default)]
pub struct Request {
    pub args: Vec<String>,
    pub root: Option<String>,
    pub index: Option<String>,
    pub toon: bool,
}
fn switch(k: &str) -> bool {
    matches!(
        k,
        "--no-pii"
            | "--include-pii"
            | "--recursive"
            | "--retry-failed"
            | "--ocr"
            | "--context"
            | "--evidence"
            | "--snippets"
            | "--force"
            | "--dry-run"
            | "--include-non-md"
    )
}
impl Request {
    pub fn parse(args: Vec<String>, session: bool) -> Result<Self> {
        check(args.len() <= 96)?;
        let mut req = Self::default();
        let mut opts = Vec::new();
        let mut keys = Vec::new();
        let mut rest = args.into_iter();
        while let Some(mut val) = rest.next() {
            if !val.starts_with("--") {
                req.args.push(val);
                continue;
            }
            if val == "--page-size" {
                val = "--limit".into()
            }
            match val.as_str() {
                "--toon" => {
                    check(!session && !req.toon)?;
                    req.toon = true;
                }
                "--vault-root" | "--index" => {
                    let slot = if val == "--vault-root" {
                        &mut req.root
                    } else {
                        &mut req.index
                    };
                    check(!session && slot.is_none())?;
                    let path = rest.next().ok_or_else(bad)?;
                    check(!path.is_empty() && !path.starts_with("--"))?;
                    *slot = Some(path);
                }
                _ => {
                    check(!keys.contains(&val))?;
                    keys.push(val.clone());
                    let valued = !switch(&val);
                    let literal = matches!(val.as_str(), "--path" | "--from" | "--to");
                    opts.push(val);
                    if valued {
                        let value = rest.next().ok_or_else(bad)?;
                        check(literal || !value.starts_with("--"))?;
                        opts.push(value);
                    }
                }
            }
        }
        let positional = req.args.len();
        check((1..=2).contains(&positional))?;
        req.args.extend(opts);
        let a = &req.args;
        let cmd = a[0].as_str();
        let sub = if positional == 2 { a[1].as_str() } else { "" };
        if matches!(cmd, "search" | "validate") {
            if cmd == "search" {
                check(
                    usize::from(positional == 2)
                        + usize::from(flag(a, "--query"))
                        + usize::from(flag(a, "--path"))
                        == 1,
                )?;
            } else {
                check(positional == 1 || !flag(a, "--path"))?
            }
        } else if !matches!(cmd, "dump" | "dump-terms") {
            check(COMMANDS.contains(&a[..positional].join(" ").as_str()))?;
        } else {
            check(!session && positional == 1)?;
        }
        if session {
            check(
                !(matches!(cmd, "serve" | "config")
                    || cmd == "vault" && matches!(sub, "reindex" | "refresh")),
            )?;
        }
        check(!req.toon || !matches!(cmd, "serve" | "dump" | "dump-terms"))?;
        let kind = arg(a, "--kind").unwrap_or("");
        let from = arg(a, "--from").unwrap_or("");
        let base_view =
            cmd == "base" && sub == "view" || cmd == "query" && from.starts_with("base:");
        let list = sub == "list" && matches!(cmd, "doc" | "base" | "files");
        let meta = matches!(cmd, "meta" | "task");
        let graph = cmd == "graph";
        let audit = graph && sub == "audit";
        let near = graph && sub == "neighborhood";
        let search = cmd == "search";
        let query = cmd == "query";
        let read = cmd == "doc" && sub == "read";
        for k in keys {
            check(match k.as_str() {
                "--no-pii" => search && !flag(a, "--include-pii") && !flag(a, "--snippets"),
                "--include-pii" => search && !flag(a, "--no-pii"),
                "--force" | "--retry-failed" | "--pdf-pages" | "--ocr-pages" | "--ocr-mode"
                | "--dry-run" => cmd == "vault" && sub == "reindex",
                "--view-name" | "--as-of" => base_view,
                "--path-or-id" => base_view || cmd == "base" && sub == "schema",
                "--path" => {
                    graph && !matches!(sub, "audit" | "path")
                        || read
                        || search
                        || cmd == "validate"
                        || query && from == "graph"
                        || cmd == "vault" && sub == "refresh"
                }
                "--from" => {
                    near || graph && sub == "path"
                        || query
                        || audit && matches!(kind, "health" | "unreachable")
                }
                "--to" => near || graph && sub == "path",
                "--depth" => near || search && flag(a, "--context") || graph && sub == "walk",
                "--direction" => graph && matches!(sub, "walk" | "links" | "path"),
                "--scope" => {
                    near || list
                        || meta
                        || search
                        || audit
                        || query && from != "graph" && !base_view
                }
                "--where" | "--sort" | "--select" => {
                    query && from == "docs" && arg(a, &k).is_some_and(|v| !v.trim().is_empty())
                }
                "--query" => meta || search || query && from != "graph" && !base_view,
                "--limit" | "--offset" => {
                    base_view
                        || list
                        || meta
                        || search
                        || graph && sub != "path"
                        || query
                        || if k == "--limit" {
                            cmd == "validate"
                        } else {
                            read
                        }
                }
                "--kind" => {
                    search && matches!(kind, "all" | "docs" | "files")
                        || graph && matches!(sub, "evidence" | "audit")
                }
                "--include-non-md" => audit,
                "--only" => {
                    audit
                        && !flag(a, "--include-non-md")
                        && !matches!(
                            kind,
                            "bridges" | "articulation" | "missing_text" | "ocr_partial"
                        )
                        && matches!(arg(a, "--only"), Some("notes" | "attachments" | "all"))
                }
                "--evidence" => near || graph && sub == "path",
                "--snippets" => search && !flag(a, "--path"),
                "--context" => search,
                "--ext" => {
                    cmd == "files"
                        || search
                            && (kind != "docs"
                                || arg(a, "--ext").is_some_and(|v| {
                                    v.trim_start_matches('.').eq_ignore_ascii_case("md")
                                }))
                }
                "--state" => {
                    (cmd == "task" || query && matches!(from, "task" | "tasks"))
                        && matches!(arg(a, "--state"), Some("open" | "done" | "all"))
                }
                "--recursive" => cmd == "validate",
                "--max-bytes" | "--ocr" | "--page" | "--pages" | "--revision" => read,
                _ => false,
            })?;
        }
        number(a, "--limit", 100, 10000)?;
        number(a, "--offset", 0, 100_000_000)?;
        Ok(req)
    }
}
