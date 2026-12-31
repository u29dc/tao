use super::*;

fn render(src: &str, date: Option<&str>, docs: &[(&str, &str)], offset: usize) -> Result<Value> {
    let plans = plan::parse(src)?;
    let paths = docs.iter().map(|(p, _)| p.to_string()).collect::<Vec<_>>();
    page(
        &plans[0],
        &paths,
        |i| Ok(docs[i].1.to_string()),
        date,
        10,
        offset,
    )
}

#[test]
fn classic_projection_sorts_before_pagination() {
    let src = "views:\n  - name: Active\n    type: table\n    source: notes/projects\n    filters:\n      - key: status\n        op: eq\n        value: active\n    sorts:\n      - key: priority\n        direction: desc\n    columns:\n      - title\n      - priority\n      - owner\n";
    let docs = [
        (
            "notes/projects/a.md",
            "---\nstatus: active\npriority: 2\n---",
        ),
        (
            "notes/projects/b.md",
            "---\nstatus: active\npriority: 10\n---",
        ),
        (
            "notes/projects/c.md",
            "---\nstatus: retired\npriority: 100\n---",
        ),
        (
            "notes/projects2/d.md",
            "---\nstatus: active\npriority: 30\n---",
        ),
        ("notes/projects/e.md", "---\nstatus: active\n---"),
    ];
    let result = render(src, None, &docs, 0).unwrap();
    assert_eq!(result["total"], 3);
    assert_eq!(
        result["rows"][0]["values"],
        json!({"title":"b","priority":10,"owner":null})
    );
    assert_eq!(result["rows"][2]["values"]["priority"], Value::Null);
    assert_eq!(
        render(src, None, &docs, 1).unwrap()["rows"][0]["values"]["title"],
        "a"
    );
}

#[test]
fn grouped_lists_and_namespaced_fields() {
    let src = r#"filters:
  and:
    - file.inFolder("notes")
    - "!date.isEmpty()"
    - '!file.name.startsWith("index_")'
    - status != "Archived"
    - file.ext == "md"
views:
  - type: table
    name: Table
    groupBy:
      property: kind
      direction: ASC
    order:
      - file.name
      - note.title
      - refs
    sort:
      - property: date
        direction: DESC
    columnSize:
      file.name: 120
"#;
    let note = "---\ndate: \"2026-02-01\"\nstatus: Open\nkind: Contact\ntitle: 'My note'\nrefs:\n  - \"[[alpha]]\"\n  - \"[[beta]]\"\n---\n";
    let result = render(
        src,
        None,
        &[
            ("notes/a.md", note),
            ("notes/index_main.md", note),
            ("notes/missing.md", "---\nstatus: Open\n---\n"),
            (
                "notes/old.md",
                "---\ndate: 2026-03-01\nstatus: Archived\n---\n",
            ),
        ],
        0,
    )
    .unwrap();
    assert_eq!(result["total"], 1);
    assert_eq!(result["group_by"], "kind");
    assert_eq!(
        result["rows"][0],
        json!({"file_path":"notes/a.md","group":"Contact","values":{"file.name":"a","note.title":"My note","refs":["[[alpha]]","[[beta]]"]}})
    );
}

#[test]
fn date_expressions_are_lazy_and_deterministic() {
    let src = r#"formulas:
  bucket: |-
    if(when.isEmpty(), "absent", if(!flag, "off",
    if(when >= today() - '1d', if(priority >= 2, "high", "low"), "old")))
  next: today() + '2d'
views:
  - type: table
    name: Table
    order:
      - file.name
      - formula.bucket
      - formula.next
    sort:
      - property: formula.bucket
        direction: ASC
"#;
    let docs = [
        (
            "1.md",
            "---\nflag: true\nwhen: 2024-02-29\npriority: 2\n---",
        ),
        ("2.md", "---\nflag: true\nwhen: 2024-02-28\n---"),
        ("3.md", "---\nflag: false\nwhen: invalid\n---"),
        ("4.md", "---\nwhen: []\n---"),
    ];
    assert_eq!(schema(src).unwrap()["views"][0]["requires_as_of"], true);
    assert!(render(src, None, &docs, 0).is_err());
    assert!(render(src, Some("2025-02-29"), &docs, 0).is_err());
    let result = render(src, Some("2024-03-01"), &docs, 0).unwrap();
    for (i, expected) in ["absent", "high", "off", "old"].iter().enumerate() {
        let values = &result["rows"][i]["values"];
        assert_eq!(values["formula.bucket"], *expected);
        assert_eq!(values["formula.next"], "2024-03-03");
    }
}

#[test]
fn impossible_dates_never_roll_over() {
    use formula::Date;
    for (date, days, target) in [
        ("0000-01-01", 1, "0000-01-02"),
        ("1900-02-28", 1, "1900-03-01"),
        ("2000-03-01", -1, "2000-02-29"),
        ("2024-01-01", -1, "2023-12-31"),
        ("9999-12-31", -1, "9999-12-30"),
    ] {
        assert_eq!(Date::parse(date).unwrap().shift(days).unwrap(), target);
    }
    assert_eq!(
        Date::parse("0000-01-01").unwrap().shift(-1).unwrap(),
        "-0001-12-31"
    );
    assert_eq!(
        Date::parse("9999-12-31").unwrap().shift(1).unwrap(),
        "10000-01-01"
    );
    for invalid in [
        "2024-02-30",
        "2024-00-01",
        "1999-02-29",
        "2025-01-00",
        "bad",
        "2024-不-01",
    ] {
        assert!(Date::parse(invalid).is_err());
    }
}

#[test]
fn unsupported_syntax_never_silently_broadens_a_view() {
    let src = "views:\n  - type: table\n    name: T\n    order:\n      - file.name\n";
    for prefix in [
        "filters:\n  or:\n    - file.ext == \"md\"\n",
        "filters:\n  and:\n    - file.inFolder(untrusted)\n",
        "filters:\n  and:\n    - status != \"old\" || title == \"root\"\n",
    ] {
        assert!(schema(&format!("{prefix}{src}")).is_err());
    }
    for suffix in [
        "  - type: table\n    name: T\n    order:\n      - title\n",
        "    filters:\n      - key: title\n        op: eq\n",
        "    source: ../outside\n",
    ] {
        assert!(schema(&format!("{src}{suffix}")).is_err());
    }
    assert!(schema(&src.replace("table", "timeline")).is_err());
    assert!(schema(&src.replace("file.name", "formula.nope")).is_err());
    for bad in [
        "other()",
        "formula.bucket",
        "today() - '1month'",
        "today() + '99999999999999d'",
        "if(false, unknown(), true)",
        "if(true, 1)",
        "x || y",
        "x + y",
        "today() trailing",
        "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!x",
    ] {
        assert!(
            schema(&format!("formulas:\n  bucket: {bad}\n{src}")).is_err(),
            "{bad}"
        );
    }
}

#[test]
fn typed_bools_do_not_coerce_strings() {
    let src = "formulas:\n  ok: if(kind == \"review\", !refs.isEmpty(), count != 0)\nviews:\n  - type: table\n    name: Table\n    order:\n      - formula.ok\n";
    let result = render(
        src,
        None,
        &[
            ("a.md", "---\nkind: review\nrefs: [\"test\"]\n---"),
            ("b.md", "---\nkind: other\ncount: 0\n---"),
            ("c.md", "---\nkind: other\ncount: '0'\n---"),
        ],
        0,
    )
    .unwrap();
    assert_eq!(result["rows"][0]["values"]["formula.ok"], true);
    assert_eq!(result["rows"][1]["values"]["formula.ok"], false);
    assert_eq!(result["rows"][2]["values"]["formula.ok"], true);
}

#[test]
fn shared_frontmatter_handles_bom_lists_and_conflicts() {
    let needed = ["note.title", "refs", "done", "priority"].map(String::from);
    let note = "\u{feff}---\r\ntitle: 'Project ''X'''\r\ndone: false\r\npriority: 21\r\nrefs:\r\n  - \"[[A]]\"\r\n  - '[[B]]'\r\nunneeded: |\r\n  text\r\n...\r\n";
    let values = fields(note, &needed).unwrap();
    assert_eq!(values["title"], "Project 'X'");
    assert_eq!(values["refs"], json!(["[[A]]", "[[B]]"]));
    assert_eq!(values["done"], false);
    assert_eq!(values["priority"], 21);
    assert!(!values.contains_key("unneeded"));
    assert!(fields("---\ntitle: first\ntitle: second\n---", &needed).is_err());
    assert!(fields("---\nrefs: [broken\n---", &needed).is_err());
    assert!(fields("---\npriority: 3\n", &needed).unwrap().is_empty());
}
