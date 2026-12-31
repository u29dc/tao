#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp(pub [u64; 4]);
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Eq, Hash)]
pub struct Pdf {
    pub text: String,
    pub ocr: Vec<String>,
    pub links: Vec<String>,
    pub truncated: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Link {
    pub target: String,
    pub fragment: String,
    pub offset: u32,
    pub line: u32,
    pub wiki: bool,
    pub embed: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Hit {
    pub to: Option<u32>,
    pub status: String,
    pub candidates: u32,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Note {
    pub aliases: Vec<String>,
    pub anchors: Vec<String>,
    pub links: Vec<Link>,
    pub meta: String,
}
mod graph;
mod index;
mod pages;
mod parse;
mod pdf;
mod resolve;
mod scan;
mod store;
mod terms;
use index::Snapshot;
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, Read, Write},
    path::{Path, PathBuf},
};
type Result<T> = io::Result<T>;
fn bad() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid argument, index or changing file",
    )
}
fn check(ok: bool) -> Result<()> {
    if ok { Ok(()) } else { Err(bad()) }
}
fn dump(s: &Snapshot) -> Result<()> {
    let graph = s.graph()?;
    let evidence = s.evidence()?;
    let mut pages = pages::Pages::open(&s.store)?;
    let mut out = io::BufWriter::new(io::stdout().lock());
    for (i, p) in s.paths.iter().enumerate() {
        let hits = &evidence[i].1;
        let issues: Vec<_> = hits
            .iter()
            .filter(|h| index::issue(h))
            .map(|h| &h.status)
            .collect();
        let pdf = pages.get(i)?;
        let row = json!({"path":p,"out":graph.out[i],"incoming":graph.incoming[i],"stamp":s.stamps[i],"issues":issues,"evidence_count":hits.len(),"pdf":pdf});
        serde_json::to_writer(&mut out, &row)?;
        out.write_all(b"\n")?;
    }
    out.flush()
}
mod bases;
mod cli;
mod query;
mod reader;
mod search;
mod toon;
mod validation;
use cli::{Request, arg, flag, number};
use std::os::unix::fs::MetadataExt;

struct Session {
    s: Snapshot,
    graph: Option<graph::Graph>,
    dictionary: Option<Vec<u8>>,
}

impl Session {
    fn open(root: &Path, path: &Path) -> Result<Self> {
        let s = Snapshot::open(root, path)?;
        check(index::control(root)? == s.store.head.control)?;
        Ok(Self {
            s,
            graph: None,
            dictionary: None,
        })
    }
    fn run(&mut self, args: &[String]) -> Result<Value> {
        let s = &self.s;
        let root = Path::new(&s.store.head.root);
        match (
            args[0].as_str(),
            args.get(1).map(String::as_str).unwrap_or(""),
        ) {
            ("tools", _) => Ok(cli::tools()),
            ("health", _) | ("vault", "open") => index::status(s),
            ("vault", "preflight") => {
                let (paths, stamps) = scan::scan(root)?;
                Ok(
                    json!({"current":paths==s.paths && stamps==s.stamps && index::control(root)?==s.store.head.control,"files_total":paths.len()}),
                )
            }
            ("search", _) => search::run(s, &mut self.dictionary, args),
            ("graph", _) => {
                if self.graph.is_none() {
                    self.graph = Some(s.graph()?);
                }
                graph::run(s, self.graph.as_ref().ok_or_else(bad)?, args)
            }
            ("base", "schema" | "view") => bases::run(s, args),
            ("base" | "doc" | "files" | "task" | "meta", _) => reader::run(s, args),
            ("query", _) => query::run(s, args),
            ("validate", _) => validation::run(root, args),
            _ => Err(bad()),
        }
    }
}
fn envelope(v: Result<Value>) -> Value {
    match v {
        Ok(v) => json!({"ok":true,"data":v}),
        Err(e) => json!({"ok":false,"error":e.to_string()}),
    }
}
fn revisions(path: &Path) -> Result<(Stamp, Option<Stamp>)> {
    let delta = store::sibling(path, ".delta");
    Ok((
        scan::stamp(path)?,
        delta
            .try_exists()?
            .then(|| scan::stamp(&delta))
            .transpose()?,
    ))
}
fn serve(root: &Path, path: &Path) -> Result<()> {
    let mut stamp = revisions(path)?;
    let mut session = Session::open(root, path)?;
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut buf = Vec::new();
    const LINE: u64 = 1 << 20;
    loop {
        buf.clear();
        if (&mut input).take(LINE + 1).read_until(b'\n', &mut buf)? == 0 {
            break;
        }
        if buf.len() > LINE as usize && buf.last() != Some(&b'\n') {
            input.skip_until(b'\n')?;
        }
        let result = (|| -> Result<Value> {
            check(buf.len() <= LINE as usize)?;
            let req = Request::parse(serde_json::from_slice(&buf)?, true)?;
            let current = revisions(path)?;
            if current != stamp {
                session = Session::open(root, path)?;
                stamp = current;
            }
            check(index::control(root)? == session.s.store.head.control)?;
            session.run(&req.args)
        })();
        serde_json::to_writer(&mut output, &envelope(result))?;
        writeln!(output)?;
        output.flush()?;
    }
    Ok(())
}
fn private_path(root: &Path, path: &Path, writing: bool) -> Result<PathBuf> {
    let parent = path.parent().ok_or_else(bad)?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    }
    .canonicalize()?;
    check(!parent.starts_with(root))?;
    if writing {
        let r = root.metadata()?;
        for ancestor in parent.ancestors() {
            let a = ancestor.metadata()?;
            check((r.dev(), r.ino()) != (a.dev(), a.ino()))?;
        }
    }
    Ok(parent.join(path.file_name().ok_or_else(bad)?))
}
fn execute(req: Request) -> Result<Option<Value>> {
    let a = &req.args;
    let cmd = (a[0].as_str(), a.get(1).map(String::as_str).unwrap_or(""));
    if cmd.0 == "tools" {
        return Ok(Some(cli::tools()));
    }
    let root = req
        .root
        .or_else(|| std::env::var("TAO_VAULT_ROOT").ok())
        .unwrap_or_else(|| ".".into());
    let root = Path::new(&root).canonicalize()?;
    check(root.is_dir())?;
    if cmd.0 == "validate" {
        return validation::run(&root, a).map(Some);
    }
    let path = req
        .index
        .or_else(|| std::env::var("TAO_INDEX").ok())
        .or_else(|| std::env::var("TAO_BLOOD_INDEX").ok())
        .ok_or_else(bad)?;
    let path = private_path(
        &root,
        Path::new(&path),
        matches!(cmd, ("vault", "reindex" | "refresh")),
    )?;
    let value = match cmd {
        ("config", "show") => json!({"vault_root":root,"index":path}),
        ("vault", "reindex") => index::build(&root, &path, a)?,
        ("vault", "refresh") => index::refresh(&root, &path, arg(a, "--path").ok_or_else(bad)?)?,
        ("serve", _) => {
            serve(&root, &path)?;
            return Ok(None);
        }
        _ => {
            let mut session = Session::open(&root, &path)?;
            match cmd.0 {
                "dump" => {
                    dump(&session.s)?;
                    return Ok(None);
                }
                "dump-terms" => {
                    check(session.s.edits.is_empty())?;
                    let t = session.s.store.read(store::TERMS)?;
                    io::stdout().lock().write_all(&terms::unpack(&t)?)?;
                    return Ok(None);
                }
                _ => session.run(a)?,
            }
        }
    };
    Ok(Some(value))
}
fn run() -> Result<()> {
    let a = std::env::args_os()
        .skip(1)
        .map(|v| v.into_string().map_err(|_| bad()))
        .collect::<Result<Vec<_>>>()?;
    if a.is_empty() || a == ["--help"] {
        return io::stdout().write_all(cli::HELP.as_bytes());
    }
    if a == ["--version"] {
        return writeln!(io::stdout(), "tao {}", env!("CARGO_PKG_VERSION"));
    }
    let req = Request::parse(a, false)?;
    let human = req.toon;
    if let Some(value) = execute(req)? {
        let mut out = io::stdout().lock();
        let data = envelope(Ok(value));
        if human {
            out.write_all(toon::render(&data)?.as_bytes())?;
        } else {
            serde_json::to_writer(&mut out, &data)?;
            writeln!(out)?;
        }
    }
    Ok(())
}
fn main() {
    if let Err(err) = run() {
        if err.kind() == io::ErrorKind::BrokenPipe {
            return;
        }
        let _ = writeln!(io::stdout(), "{}", envelope(Err(err)));
        std::process::exit(2)
    }
}
