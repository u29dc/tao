use super::*;

fn md(body: &str) -> Note {
    parse("Example.MD", body)
}
fn targets(body: &str) -> Vec<String> {
    md(body).links.into_iter().map(|l| l.target).collect()
}

#[test]
fn aliases_headers_and_coordinates() {
    let doc = "\u{feff}---\r\naliases: [A, 'B, C', \"#D\"]\r\nup: \"[[Parent#Title]]\" # [[Wrong]]\r\n...\r\né ![[picture#page=2\\|label]]\r\n[[#^here]]";
    let n = md(doc);
    assert_eq!(n.aliases, ["A", "B, C", "#D"]);
    assert_eq!(n.links.len(), 3);
    assert_eq!(n.links[0].fragment, "Title");
    assert!(n.links[1].embed && n.links[1].wiki);
    assert_eq!(n.links[1].offset as usize, doc.find('!').unwrap());
    assert_eq!(n.links[1].line, 5);
    assert_eq!(n.links[1].fragment, "page=2");
    assert_eq!(n.links[2].target, "");
    assert_eq!(n.links[2].fragment, "^here");
    assert_eq!(
        md("---\naliases:\n - Mary Jane\n - 'Will''s'\n---").aliases,
        ["Mary Jane", "Will's"]
    );
    assert!(md("---\nalias: missing close\n").aliases.is_empty());
}

#[test]
fn suppress_inert_regions() {
    let doc = "\\[[no]] `[[no]]` <!-- [[no]]\n--> [[yes]] %% [[no]]\n%%\n~~~\n[[no]]\n~~~\n    [[no]]\n[ref](a%20b.pdf#page=1)";
    assert_eq!(targets(doc), ["yes", "a%20b.pdf"]);
    assert_eq!(
        targets(
            "`` [[hidden]]\n` [[hidden]] `` [[visible]]\n\n` [[unmatched]]\n\\[skip](x)\n<https://example.invalid/path>"
        ),
        ["visible", "unmatched", "https://example.invalid/path"]
    );
    assert_eq!(
        targets(
            "[^a]: context\n    [[inside]]\n- ```md\n  [[ignored]]\n  ```\n``` [[code]] ``` [[outside]]"
        ),
        ["inside", "outside"]
    );
    assert_eq!(
        targets("[[Note|📌 [v2]]] [[Note#B\\|part \\[a\\]]] [[broken|oops [[ok]]"),
        ["Note", "Note", "ok"]
    );
}

#[test]
fn inline_reference_footnote_and_nested_image() {
    assert_eq!(
        targets("[![figure][fig] `![sample](fake)`](report.md)\n[fig]: <map 2.png>"),
        ["report.md", "map 2.png"]
    );
    assert_eq!(
        targets(
            "![diagram](<Pictures/file name.png> \"title\") [A [nested]](ref(v2).md#here)\n[one][ID] [id][] [id]\n[id]: <a b.pdf> 'Title'\n[id]: ignored.md\n"
        ),
        [
            "Pictures/file name.png",
            "ref(v2).md",
            "a b.pdf",
            "a b.pdf",
            "a b.pdf"
        ]
    );
    assert_eq!(
        targets("[![figure](a.png)](A (draft).md) [file](x&amp;y.pdf) [label](b.md (title))"),
        ["A (draft).md", "a.png", "x&y.pdf", "b.md"]
    );
    assert_eq!(
        targets(
            "A[^1] [manual]\n[^1]: Author, [source](original.md) [[Other]].\n[manual]: <Manual v1.pdf>"
        ),
        ["Manual v1.pdf", "original.md", "Other"]
    );
    assert_eq!(
        targets(
            "[text](a description in prose) [abbr](explanation of e.g. a term)\n[foo]: prose with [[real]] links\n[foo] [a](Folder/File Name) [b](Some File.pdf#page=1) [c](<Note Name>)"
        ),
        ["real", "Folder/File Name", "Some File.pdf", "Note Name"]
    );
}

#[test]
fn metadata_retains_visible_anchor_task_and_tag() {
    let n = md(
        "---\ntitle: test\ntags: [foo, bar]\n---\n# Über - Plan ##\ntext ^foo\n%%\n# Hidden\n%%\n~~~\n# Hidden\n~~~\nTwo\n---\n- [ ] #tag/sub #foo\n1) [x] task\n## [Check](x) [[a|guest]]\n[link](#fragment) #İstanbul、 #日本語. #123\n",
    );
    assert_eq!(n.anchors, ["über-plan", "^foo", "two", "check-guest"]);
    for record in [
        "p\ttitle",
        "h\t13\t2\tTwo",
        "x\t15\topen\t#tag/sub #foo",
        "x\t16\tdone\ttask",
        "t\tİstanbul",
        "t\t日本語",
        "t\tbar",
    ] {
        assert!(n.meta.lines().any(|r| r == record), "{record} missing");
    }
    assert!(!n.meta.contains("fragment"));
    assert!(!n.meta.contains("123"));
}

#[test]
fn canvas_uses_json_offsets_and_ignores_extra_fields() {
    let doc = r##"{
"nodes":[{"type":"text","text":"\ud83d\ude00\n[[Résumé#Here|hi]] \"\u00e9\" ![X](asset.png) `[[hidden]]`"},{"type":"file","file":"α.md","subpath":"#^id"},{"type":"link","url":"https://example.invalid/a#frag"},{"type":"group","background":"fig.png"}],"edges":[{"id":"[[not a link]]"}]}"##;
    let n = canvas(doc).unwrap();
    for (i, prefix) in ["[[Résumé", "![X]", "α.md", "https://", "fig.png"]
        .iter()
        .enumerate()
    {
        assert_eq!(n.links[i].offset as usize, doc.find(prefix).unwrap());
        assert_eq!(n.links[i].line, 2);
    }
    assert_eq!(n.links.len(), 5);
    assert_eq!(n.links[2].target, "/α.md");
    assert_eq!(n.links[2].fragment, "^id");
    assert!(n.links[4].embed && n.links[4].wiki);
    assert!(canvas(r#"{"nodes":[{"type":"file"}]}"#).is_none());
    assert!(canvas(r#"{"nodes":[]}{}"#).is_none());
    assert!(parse("input.txt", "[[ignored]]").links.is_empty());
    assert_eq!(parse("input.base", "[[seen]]").links.len(), 1);
}

#[test]
fn malformed_input_recovers_without_splitting_unicode() {
    let mut s = "[x](a ".repeat(2048);
    s.push_str("[[ok]] [real](a.md)\n");
    s.push_str(&"[p".repeat(2048));
    s.push_str("[[still-ok]]\n");
    assert_eq!(targets(&s), ["ok", "a.md", "still-ok"]);
    assert_eq!(
        targets(
            "🤝 [[unfinished\r\n[link](broken\n[valid](file%23part.md#heading) [[]] [[empty|]] [oops](<🧭)"
        ),
        ["file%23part.md", "empty"]
    );
    let mut bits = 123_u32;
    for _ in 0..1000 {
        let mut body = String::new();
        for _ in 0..100 {
            bits = bits.wrapping_mul(1664525).wrapping_add(1013904223);
            body.push_str(
                [
                    "\n", "[[", "]]", "\\", "`", "a", "🤝", "<", "%%", "![", "](", "#", "(", ")",
                    "|", "é",
                ][(bits >> 28) as usize],
            );
        }
        for link in md(&body).links {
            assert!(body.is_char_boundary(link.offset as usize))
        }
    }
}
