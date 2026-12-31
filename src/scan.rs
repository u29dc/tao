//! Physical, read-only inventory. Directory work is shared, files stay local to
//! each worker until a single lexical sort fixes the document IDs.
use crate::Stamp;
use std::fs::{self, Metadata, OpenOptions};
use std::io::{self, ErrorKind, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::sync::{Condvar, Mutex};
use std::thread;

const MAX_RULE_BYTES: usize = 1 << 20;
const MAX_NAMES: usize = 1 << 28;
const MAX_ENTRIES: usize = 1_000_000;
const LANES: usize = 10;

#[cfg(target_os = "macos")]
const NOFOLLOW: i32 = libc::O_NOFOLLOW_ANY;
#[cfg(not(target_os = "macos"))]
const NOFOLLOW: i32 = libc::O_NOFOLLOW;

fn invalid() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        "invalid or oversized vault inventory",
    )
}

pub fn stamp(path: &Path) -> io::Result<Stamp> {
    revision(fs::symlink_metadata(path)?)
}

pub fn revision(m: Metadata) -> io::Result<Stamp> {
    if !m.is_file() {
        return Err(invalid());
    }
    let ns =
        |s: i64, n: i64| (s as i128 * 1_000_000_000 + n as i128).clamp(0, u64::MAX as i128) as u64;
    Ok(Stamp([
        m.len(),
        m.ino(),
        ns(m.mtime(), m.mtime_nsec()),
        ns(m.ctime(), m.ctime_nsec()),
    ]))
}

struct Rule {
    pattern: String,
    mode: Mode,
    leaf: bool,
    dir: bool,
    include: bool,
}

enum Mode {
    Exact,
    Prefix,
    Suffix,
    Glob,
}

fn rules(root: &Path) -> io::Result<Vec<Rule>> {
    let path = root.join(".taoignore");
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    if !file.metadata()?.is_file() {
        return Err(invalid());
    }
    let mut body = String::new();
    file.take(MAX_RULE_BYTES as u64 + 1)
        .read_to_string(&mut body)?;
    if body.len() > MAX_RULE_BYTES {
        return Err(invalid());
    }
    parse_rules(&body)
}

// Expand innermost alternatives first. Bound intermediate products too, so a
// small policy cannot grow exponentially during parsing.
fn variants(raw: &str) -> io::Result<Vec<String>> {
    let mut stack = vec![raw.to_owned()];
    let mut done = vec![];
    let mut budget = MAX_RULE_BYTES;
    'next: while let Some(s) = stack.pop() {
        let mut class = false;
        let mut start = None;
        let mut commas = vec![];
        let mut chars = s.char_indices();
        while let Some((i, c)) = chars.next() {
            match c {
                '\\' => {
                    chars.next().ok_or_else(invalid)?;
                }
                '[' => class = true,
                ']' => class = false,
                '{' if !class => {
                    start = Some(i);
                    commas.clear();
                }
                ',' if !class && start.is_some() => commas.push(i),
                '}' if !class => {
                    let open = start.ok_or_else(invalid)?;
                    let mut lo = open + 1;
                    commas.push(i);
                    for end in commas {
                        if stack.len() + done.len() >= 1024 {
                            return Err(invalid());
                        }
                        let len = open + (end - lo) + (s.len() - i - 1);
                        budget = budget.checked_sub(len).ok_or_else(invalid)?;
                        stack.push([&s[..open], &s[lo..end], &s[i + 1..]].concat());
                        lo = end + 1;
                    }
                    continue 'next;
                }
                _ => {}
            }
        }
        if start.is_some() {
            return Err(invalid());
        }
        done.push(s);
    }
    Ok(done)
}

fn parse_rules(body: &str) -> io::Result<Vec<Rule>> {
    let mut out = Vec::new();
    let mut budget = 16 * MAX_RULE_BYTES;
    let simple = |s: &str| !s.contains(['*', '?', '[', '\\']);
    for mut s in body.lines().filter(|s| !s.starts_with('#')) {
        while let Some(left) = s.strip_suffix(' ') {
            if left.bytes().rev().take_while(|&c| c == b'\\').count() % 2 == 1 {
                break;
            }
            s = left;
        }
        let include = s.starts_with('!');
        s = s.strip_prefix('!').unwrap_or(s);
        let anchored = s.starts_with('/');
        s = s.strip_prefix('/').unwrap_or(s);
        let dir = s.ends_with('/');
        if dir {
            s = &s[..s.len() - 1];
            s = s.strip_suffix('\\').unwrap_or(s);
        }
        if s.is_empty() {
            continue;
        }
        for mut pattern in variants(s)? {
            budget = budget.checked_sub(pattern.len() + 64).ok_or_else(invalid)?;
            if out.len() >= 65536 {
                return Err(invalid());
            }
            let mut leaf = !anchored && !pattern.contains('/');
            if pattern
                .strip_prefix("**/")
                .is_some_and(|tail| !tail.contains('/'))
            {
                pattern.drain(..3);
                leaf = true;
            }
            let mode = if simple(&pattern) {
                Mode::Exact
            } else if leaf && pattern.strip_prefix('*').is_some_and(simple) {
                pattern.remove(0);
                Mode::Suffix
            } else if leaf && pattern.strip_suffix('*').is_some_and(simple) {
                pattern.pop();
                Mode::Prefix
            } else {
                Mode::Glob
            };
            out.push(Rule {
                pattern,
                mode,
                leaf,
                dir,
                include,
            });
        }
    }
    Ok(out)
}

fn ignored(rules: &[Rule], path: &str, name: &str, dir: bool) -> bool {
    for rule in rules.iter().rev() {
        if rule.dir && !dir {
            continue;
        }
        let target = if rule.leaf { name } else { path };
        let pattern = &rule.pattern;
        if match rule.mode {
            Mode::Exact => pattern == target,
            Mode::Prefix => target.starts_with(pattern),
            Mode::Suffix => target.ends_with(pattern),
            Mode::Glob => glob(pattern.as_bytes(), target.as_bytes()),
        } {
            return !rule.include;
        }
    }
    false
}

fn class(p: &[u8], b: u8) -> Option<usize> {
    let neg = matches!(p.get(1), Some(b'!' | b'^'));
    let start = 1 + usize::from(neg);
    let mut i = start;
    let mut hit = false;
    while i < p.len() {
        if p[i] == b']' && i > start {
            return (neg != hit).then_some(i + 1);
        }
        if p[i] == b'\\' && i + 1 < p.len() {
            i += 1;
        }
        let lo = p[i];
        i += 1;
        if i + 1 < p.len() && p[i] == b'-' && p[i + 1] != b']' {
            i += 1;
            if p[i] == b'\\' && i + 1 < p.len() {
                i += 1;
            }
            hit |= (lo..=p[i]).contains(&b);
            i += 1;
        } else {
            hit |= b == lo;
        }
    }
    (b == b'[').then_some(1)
}

// A star can retry byte by byte inside its component. A **/ can only retry
// at the next slash. Both cursors only advance, with no recursion.
fn glob(p: &[u8], s: &[u8]) -> bool {
    let (mut i, mut j) = (0, 0);
    let (mut star, mut tree) = (None, None);
    while i < p.len() || j < s.len() {
        if p.get(i) == Some(&b'*') {
            if i == 0 || p[i - 1] == b'/' {
                if &p[i..] == b"**" {
                    return true;
                }
                if p[i..].starts_with(b"**/") {
                    i += 3;
                    tree = Some((i, j));
                    star = None;
                    continue;
                }
            }
            i += 1;
            star = Some((i, j));
            continue;
        }
        if let (Some(&x), Some(&y)) = (p.get(i), s.get(j)) {
            let step = match x {
                b'\\' => (p.get(i + 1) == Some(&y)).then_some(2),
                b'[' if y != b'/' => class(&p[i..], y),
                _ => (x == y || (x == b'?' && y != b'/')).then_some(1),
            };
            if let Some(width) = step {
                if y == b'/' {
                    star = None;
                }
                i += width;
                j += 1;
                continue;
            }
        }
        if let Some((resume, at)) = star
            && at < s.len()
            && s[at] != b'/'
        {
            i = resume;
            j = at + 1;
            star = Some((i, j));
        } else if let Some((resume, at)) = tree {
            let Some(end) = s[at..].iter().position(|&b| b == b'/') else {
                return false;
            };
            i = resume;
            j = at + end + 1;
            tree = Some((i, j));
            star = None;
        } else {
            return false;
        }
    }
    true
}

struct Queue {
    dirs: Vec<String>,
    active: usize,
    entries: usize,
    bytes: usize,
    failed: bool,
}

type Row = (String, Stamp);
fn list(
    root: &Path,
    dir: &str,
    rules: &[Rule],
    rows: &mut Vec<Row>,
    subdirs: &mut Vec<String>,
) -> io::Result<usize> {
    let path = root.join(dir);
    // Reject replaced ancestors on Darwin. Keep the directory open until the
    // listing is complete so a removed inode cannot be reused during the scan.
    let folder = OpenOptions::new()
        .read(true)
        .custom_flags(NOFOLLOW | libc::O_DIRECTORY | libc::O_NONBLOCK)
        .open(&path)?;
    let mut bytes = 0;
    for (index, item) in fs::read_dir(&path)?.enumerate() {
        if index >= MAX_ENTRIES {
            return Err(invalid());
        }
        let entry = item?;
        let kind = entry.file_type()?;
        if !(kind.is_file() || kind.is_dir()) {
            continue;
        }
        let name = entry.file_name().into_string().map_err(|_| invalid())?;
        if matches!(name.as_str(), ".git" | ".obsidian" | ".tao")
            || (dir.is_empty() && name == ".taoignore")
        {
            continue;
        }
        let rel = if dir.is_empty() {
            name.clone()
        } else {
            [dir, "/", &name].concat()
        };
        if ignored(rules, &rel, &name, kind.is_dir()) {
            continue;
        }
        bytes += rel.len();
        if bytes > MAX_NAMES {
            return Err(invalid());
        }
        if kind.is_dir() {
            subdirs.push(rel);
        } else {
            rows.push((rel, revision(entry.metadata()?)?));
        }
    }
    let opened = folder.metadata()?;
    let current = path.symlink_metadata()?;
    if (opened.dev(), opened.ino()) != (current.dev(), current.ino()) {
        return Err(invalid());
    }
    Ok(bytes)
}

fn walk(root: &Path, rules: &[Rule], queue: &Mutex<Queue>, wake: &Condvar) -> io::Result<Vec<Row>> {
    let mut rows = Vec::new();
    let mut subdirs = Vec::new();
    let mut q = queue.lock().unwrap();
    loop {
        if q.failed || (q.dirs.is_empty() && q.active == 0) {
            break;
        }
        let Some(dir) = q.dirs.pop() else {
            q = wake.wait(q).unwrap();
            continue;
        };
        q.active += 1;
        drop(q);
        let start = rows.len();
        let result = list(root, &dir, rules, &mut rows, &mut subdirs);
        q = queue.lock().unwrap();
        q.active -= 1;
        q.entries += rows.len() - start + subdirs.len();
        q.bytes += result.as_ref().copied().unwrap_or(0);
        if result.is_err() || q.entries > MAX_ENTRIES || q.bytes > MAX_NAMES {
            q.failed = true;
            wake.notify_all();
            return Err(result.err().unwrap_or_else(invalid));
        }
        if !subdirs.is_empty() {
            q.dirs.append(&mut subdirs);
            wake.notify_all();
        }
    }
    wake.notify_all();
    Ok(rows)
}

pub fn scan(root: &Path) -> io::Result<(Vec<String>, Vec<Stamp>)> {
    scan_with(root, LANES)
}

fn scan_with(root: &Path, threads: usize) -> io::Result<(Vec<String>, Vec<Stamp>)> {
    if !root.symlink_metadata()?.is_dir() {
        return Err(invalid());
    }
    let rules = &rules(root)?;
    let queue = &Mutex::new(Queue {
        dirs: vec![String::new()],
        active: 0,
        entries: 0,
        bytes: 0,
        failed: false,
    });
    let wake = &Condvar::new();
    let mut rows = thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(threads);
        for _ in 1..threads {
            let Ok(job) =
                thread::Builder::new().spawn_scoped(scope, || walk(root, rules, queue, wake))
            else {
                break;
            };
            jobs.push(job);
        }
        let mut rows = walk(root, rules, queue, wake)?;
        for job in jobs {
            rows.append(&mut job.join().map_err(|_| invalid())??);
        }
        Ok::<_, io::Error>(rows)
    })?;
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(invalid());
    }
    Ok(rows.into_iter().unzip())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignore_precedence() {
        let rules = parse_rules("# comment\n*.md\n!keep.md\n/tmp/\n**/bin/\nother/a?.[ch]\n**/*.cache\n\\!note\n\\#foo\n* {one,two}   \nlogs/{old,tmp}/**\n").unwrap();
        for name in [
            "dir/a.md",
            "other/a3.c",
            "x.cache",
            "!note",
            "#foo",
            "name one",
            "logs/tmp/output.txt",
        ] {
            assert!(ignored(
                &rules,
                name,
                name.rsplit('/').next().unwrap(),
                false
            ));
        }
        assert!(!ignored(&rules, "dir/keep.md", "keep.md", false));
        assert!(!ignored(&rules, "tmp", "tmp", false));
        assert!(ignored(&rules, "tmp", "tmp", true));
        assert!(!ignored(&rules, "dir/tmp", "tmp", true));
        assert!(ignored(&rules, "a/b/bin", "bin", true));
        assert!(!ignored(&rules, "deep/other/a3.h", "a3.h", false));
        for bad in [
            "{old,tmp",
            "foo}",
            "bad\\",
            "{a,b}{c,d}{e,f}{g,h}{i,j}{k,l}{m,n}{o,p}{q,r}{s,t}{u,v}",
        ] {
            assert!(parse_rules(bad).is_err());
        }
    }

    #[test]
    fn components() {
        assert!(glob(b"a/**/z", b"a/z"));
        assert!(glob(b"a/**/z", b"a/b/c/z"));
        assert!(glob(b"a/**/b/**/x*.md", b"a/b/b/x.md"));
        assert!(!glob(b"a/*/z", b"a/z"));
        assert!(!glob(b"a/*/z", b"a/b/c/z"));
        assert!(glob(b"files/**", b"files/a/b"));
        assert!(!glob(b"files/**", b"files"));
        assert!(glob(b"*a*b*c", b"ababc"));
        assert!(glob(b"a[!x-y]?", b"azz"));
        assert!(!glob(b"a[!x-y]?", b"ayz"));
        assert!(glob(b"file[", b"file["));
    }

    #[test]
    fn physical_files_only() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let tmp = std::env::temp_dir()
            .canonicalize()?
            .join(format!("tao-scan-{}", std::process::id()));
        fs::create_dir(&tmp)?;
        let result = (|| {
            for dir in [".git", "x/.obsidian", "y/.tao", "skip", "z", "a"] {
                fs::create_dir_all(tmp.join(dir))?;
                fs::write(tmp.join(dir).join("b.md"), "sample")?;
            }
            fs::write(tmp.join(".taoignore"), "skip/\n!skip/b.md\n")?;
            fs::write(tmp.join("a/.taoignore"), "*.md")?;
            symlink(&tmp, tmp.join("z/loop"))?;
            symlink(tmp.join("z/b.md"), tmp.join("other.md"))?;
            let (paths, stamps) = scan(&tmp)?;
            assert_eq!(paths, ["a/.taoignore", "a/b.md", "z/b.md"]);
            assert_eq!(stamps.len(), paths.len());
            for (i, path) in paths.iter().enumerate() {
                assert_eq!(stamp(&tmp.join(path))?, stamps[i]);
            }
            assert!(stamp(&tmp.join("other.md")).is_err());
            fs::remove_file(tmp.join(".taoignore"))?;
            symlink(tmp.join("a/.taoignore"), tmp.join(".taoignore"))?;
            assert!(scan(&tmp).is_err());
            Ok(())
        })();
        fs::remove_dir_all(tmp)?;
        result
    }
}
