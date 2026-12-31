//! Black-box snapshots and CLI behaviour. Every fixture is disposable.
use serde_json::Value;
use std::{
    fs,
    os::unix::fs::symlink,
    path::PathBuf,
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
};
struct Vault {
    dir: PathBuf,
}
static NEXT: AtomicUsize = AtomicUsize::new(0);
impl Vault {
    fn new() -> Self {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "tao-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        fs::create_dir(dir.join("vault")).unwrap();
        Self { dir }
    }
    fn note(&self, path: &str, contents: &str) {
        fs::write(self.dir.join("vault").join(path), contents).unwrap()
    }
    fn ask(&self, index: &str, cmd: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_tao"))
            .arg("--vault-root")
            .arg(self.dir.join("vault"))
            .arg("--index")
            .arg(self.dir.join(index))
            .args(cmd)
            .output()
            .unwrap()
    }
    fn run(&self, cmd: &[&str]) -> Value {
        let o = self.ask("a", cmd);
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
        let v: Value = serde_json::from_slice(&o.stdout).unwrap();
        assert_eq!(v["ok"], true);
        v["data"].clone()
    }
    fn build(&self) {
        self.run(&["vault", "reindex", "--ocr-mode", "off"]);
    }
}
impl Drop for Vault {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.dir).unwrap();
    }
}
#[test]
fn published_edit_matches_clean_build() {
    let v = Vault::new();
    v.note("A.md", "# First\n[[B]] redapple redapple\n");
    v.note("B.md", "Body");
    v.note("C.md", "Body");
    v.build();
    let path = v.dir.join("a");
    let old = fs::read(&path).unwrap();
    assert_eq!(v.run(&["vault", "reindex"])["mode"], "unchanged");
    v.note("A.md", "# First\n[[C]] greenpear\n");
    assert_eq!(
        v.run(&["vault", "refresh", "--path", "A.md"])["mode"],
        "event_delta"
    );
    assert_eq!(old, fs::read(&path).unwrap());
    assert_eq!(
        v.run(&["search", "redapple"])["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(v.run(&["search", "greenpear"])["items"][0]["path"], "A.md");
    assert_eq!(
        v.run(&[
            "graph",
            "links",
            "--path",
            "C.md",
            "--direction",
            "incoming"
        ])["total"],
        1
    );
    assert_eq!(
        v.run(&[
            "graph",
            "links",
            "--path",
            "B.md",
            "--direction",
            "incoming"
        ])["total"],
        0
    );
    let edit = v.ask("a", &["dump"]);
    assert!(edit.status.success());
    v.build();
    v.run(&["vault", "reindex", "--force"]);
    let fresh = v.ask("a", &["dump"]);
    assert!(fresh.status.success());
    assert_eq!(edit.stdout, fresh.stdout);
    assert!(!v.dir.join("a.delta").exists());
}
#[test]
fn changed_namespace_rebuilds_inbound_links() {
    let v = Vault::new();
    v.note("A.md", "[[Title#T]]");
    v.note("B.md", "---\naliases: [Title]\n---\n# T");
    v.build();
    assert_eq!(v.run(&["graph", "audit"])["total"], 0);
    v.note("B.md", "---\naliases: [Title]\n---\n# Changed");
    assert_eq!(
        v.run(&["vault", "refresh", "--path", "B.md"])["mode"],
        "off"
    );
    assert_eq!(
        v.run(&["graph", "audit"])["items"][0]["status"],
        "bad_anchor"
    );
    v.note("C.md", "---\naliases: [Title]\n---\n# T");
    v.build();
    assert_eq!(
        v.run(&["graph", "audit"])["items"][0]["status"],
        "ambiguous"
    );
    v.note(".taoignore", "C.md\n");
    v.build();
    assert_eq!(
        v.run(&["graph", "audit"])["items"][0]["status"],
        "bad_anchor"
    );
}
#[test]
fn malformed_input_preserves_last_good_snapshot() {
    let v = Vault::new();
    v.note("valid.md", "hi");
    v.build();
    let original = fs::read(v.dir.join("a")).unwrap();
    fs::write(v.dir.join("vault/valid.md"), [255, 254]).unwrap();
    assert!(!v.ask("a", &["vault", "reindex"]).status.success());
    assert_eq!(fs::read(v.dir.join("a")).unwrap(), original);
    v.note("valid.md", "restored");
    assert!(v.ask("a", &["vault", "reindex"]).status.success());
    let mut overlay = fs::read(v.dir.join("a.delta")).unwrap();
    *overlay.last_mut().unwrap() ^= 1;
    fs::write(v.dir.join("a.delta"), overlay).unwrap();
    assert!(!v.ask("a", &["health"]).status.success());
}
#[test]
fn refuse_foreign_and_truncated_files() {
    let v = Vault::new();
    v.note("a.md", "Hello");
    v.build();
    let bytes = fs::read(v.dir.join("a")).unwrap();
    for end in [0, 1, 7, 16, bytes.len() - 1] {
        fs::write(v.dir.join("short"), &bytes[..end]).unwrap();
        assert!(
            !v.ask("short", &["vault", "reindex", "--force"])
                .status
                .success()
        );
        assert_eq!(fs::read(v.dir.join("short")).unwrap(), &bytes[..end]);
    }
    fs::write(v.dir.join("x.delta"), "unrelated").unwrap();
    assert!(!v.ask("x", &["vault", "reindex"]).status.success());
    assert_eq!(fs::read(v.dir.join("x.delta")).unwrap(), b"unrelated");
    assert!(
        !v.ask("vault/forbidden", &["vault", "reindex"])
            .status
            .success()
    );
    assert!(!v.dir.join("vault/forbidden").exists());
}
#[test]
fn no_follow_and_durable_replacement() {
    let v = Vault::new();
    v.note("x.md", "hi");
    v.build();
    v.note("x.md", "now different");
    assert_eq!(
        v.run(&["doc", "read", "--path", "x.md"])["index_current"],
        false
    );
    symlink(v.dir.join("a"), v.dir.join("vault/note.md")).unwrap();
    v.build();
    assert_eq!(v.run(&["health"])["files"], 1);
    let a = v.dir.join("a");
    symlink(&a, v.dir.join("other")).unwrap();
    assert!(
        !v.ask("other", &["vault", "reindex", "--force"])
            .status
            .success()
    );
}

#[test]
fn refuse_invalid_filters_and_stale_visibility() {
    let v = Vault::new();
    v.note("Private.md", "secret");
    v.build();
    assert_eq!(
        v.run(&["search", "secret", "--scope", "Other"])["items"],
        serde_json::json!([])
    );
    assert_eq!(v.run(&["vault", "reindex", "--dry-run"])["dry_run"], true);
    for args in [
        &["search", "secret", "--no-pii", "--snippets"][..],
        &["search", "secret", "--unknown", "Other"],
        &["graph", "audit", "--kind", "invalid"],
        &["vault", "reindex", "--ocr-mode", "invalid"],
        &["dump", "--limit", "1"],
        &["search", "secret", "--limit", "1", "--limit", "10"],
    ] {
        let reply = v.ask("a", args);
        assert_eq!(reply.status.code(), Some(2));
        assert_eq!(
            serde_json::from_slice::<Value>(&reply.stdout).unwrap()["ok"],
            false
        );
    }
    v.note(".taoignore", "Private.md\n");
    assert!(!v.ask("a", &["search", "secret"]).status.success());
    v.build();
    assert_eq!(v.run(&["health"])["files"], 0);
}

#[test]
fn watch_publications_reload_sessions_and_recheck_exclusions() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::Stdio;
    let v = Vault::new();
    v.note("A.md", "firstword");
    v.build();
    let mut child = Command::new(env!("CARGO_BIN_EXE_tao"))
        .arg("--vault-root")
        .arg(v.dir.join("vault"))
        .arg("--index")
        .arg(v.dir.join("a"))
        .arg("serve")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut ask = |q: &str| -> Value {
        writeln!(child.stdin.as_mut().unwrap(), "{q}").unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let search = r#"["search","firstword"]"#;
    assert_eq!(ask(search)["data"]["items"][0]["path"], "A.md");
    v.note("A.md", "secondword");
    assert_eq!(v.run(&["vault", "reindex"])["mode"], "delta");
    assert!(ask(search)["data"]["items"].as_array().unwrap().is_empty());
    assert_eq!(
        ask(r#"["search","secondword"]"#)["data"]["items"][0]["path"],
        "A.md"
    );
    assert!(!v.ask("a", &["dump-terms"]).status.success());
    v.note(".taoignore", "A.md\n");
    assert_eq!(ask(search)["ok"], false);
    v.build();
    assert_eq!(ask(r#"["health"]"#)["data"]["files"], 0);
    child.stdin.take();
    assert!(child.wait().unwrap().success());
}

#[test]
fn literal_paths_do_not_enable_flags() {
    let v = Vault::new();
    v.note("--ocr", "Hello");
    v.note("--no-pii.md", "[[--ocr]]");
    v.build();
    assert_eq!(
        v.run(&[
            "graph",
            "links",
            "--path",
            "--ocr",
            "--direction",
            "incoming"
        ])["total"],
        1
    );
    assert_eq!(
        v.run(&["search", "--path", "--ocr"])["items"][0]["path"],
        "--ocr"
    );
}
