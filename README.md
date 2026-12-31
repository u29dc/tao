# Tao

Read a vault, search its attachments and trace connections back to the source. Tao is a read-only CLI written in Blood. Its local index holds search terms, graph edges, evidence, file revisions and cached PDF text. All processing stays on the machine.

[Build and install](#build-and-install) · [Background updates](#updates-and-compatibility) · [Agent guide](AGENTS.md)

## Explore

Use `tao` after installation. The examples use the checkout launcher `./tao`. Inspect `./tao config show` first to check the vault and snapshot.

```sh
./tao tools
./tao health
./tao vault preflight
./tao search "architecture" --scope Notes --limit 6 --snippets --context
./tao graph related --path "Notes/Overview.md" --limit 5
./tao graph path --from "Notes/A.md" --to "Notes/B.md" --evidence
./tao graph neighborhood --from "Notes/A.md" --to "Notes/B.md" --evidence
./tao graph audit --kind bridges --limit 10
./tao doc read --path "Notes/Overview.md" --max-bytes 8192
./tao --toon task list --state open --limit 8
```

Commands return a JSON envelope with `ok` and either `data` or `error`. Add `--toon` for human inspection. For repeated work, keep one `serve` process open and write one JSON argument array per line. Each nonempty line receives one JSON response. Pipeline independent requests to avoid round trips.

```sh
./tao serve <<'REQUESTS'
["health"]
["search","architecture","--limit","5","--snippets"]
["graph","audit","--kind","unresolved","--limit","10"]
["task","list","--state","open","--limit","8"]
REQUESTS
```

Sessions hold a single snapshot. `vault preflight` detects inventory and revision changes. The reader checks for index replacement and ignore-rule changes between input chunks. When stale, let the watcher finish or run `vault reindex` separately, then restart the reader. Keep requests under 1 MiB. Root switches, reindexing and TOON output are unavailable within a session.

## Build and install

Use a checkout outside the vault. The full build targets Apple Silicon macOS with Xcode Command Line Tools. Bootstrap verifies a pinned Blood 0.0.28 archive before extraction into `.local/bin`. Use Python 3.11 or newer for verification and installation.

```sh
brew install poppler qpdf tesseract ruff shellcheck
make bootstrap
make -j3
make verify
```

`make verify` runs type and lint checks, release and integration tests, guard mode, AddressSanitizer, UndefinedBehaviorSanitizer, Python and shell checks, and macOS signature checks. Without a local Poppler development library only the portable PDF path is built. The macOS installer requires all three binaries.

```sh
V="/absolute/path/to/your/vault"
I="$PWD/.local/vault.idx"
./tao --vault-root "$V" --index "$I" vault reindex --pdf-pages 512 --ocr-pages 512
./tao --vault-root "$V" --index "$I" vault preflight
python3 -B scripts/install.py install --vault-root "$V" --index "$I"
python3 -B scripts/install.py watch
"$HOME/.tools/tao/tao" health
```

Point a PATH wrapper at `$HOME/.tools/tao/tao` or add its directory to PATH. Keep the launcher alongside its `build` and `.local` directories. The installer checks signatures, ownership and freshness. When migrating an older installation, back it up, stop its daemon and add `--replace` to the install command. On upgrades use `--index "$HOME/.tools/tao/.local/vault.idx"` to retain the current snapshot, then restart the service with `watch`. Use `status` or `unwatch` to inspect or disable the login agent.

Explicit `--vault-root` and `--index` take precedence. The launcher reads `TAO_VAULT_ROOT` and `TAO_INDEX`, falling back to `.local/vault-root` and `.local/vault.idx`. Other roots receive separate hashed snapshot filenames if no index is specified. The core binary accepts `TAO_BLOOD_INDEX` for direct invocation.

## Retrieval

| Purpose | Commands and semantics |
| --- | --- |
| Search | `search WORDS` intersects terms. Names rank above directories, then body text. Tokens of at least three UTF-8 bytes also match prefixes. Use `*` for shorter prefixes. `--scope` respects directory boundaries. `--ext` filters before pagination. |
| Inspect hits | `--snippets` adds a source window with a Markdown line or PDF page. Path-only hits may have no snippet. `--context --depth 2` adds bounded nearby paths. |
| Read | `doc read --path FILE` returns up to 64 KiB by default. Continue with `--offset NEXT --revision REV`. Offsets are UTF-8 bytes. A changed file reports `index_current:false` and rejects old revisions. The per-request maximum is 4 MiB. Text source files are bounded at 64 MiB. |
| Browse | `files list` covers all regular indexed files. `doc list` restricts to Markdown. `--limit` defaults to 100 and accepts up to 10,000. |
| Follow | `graph links`, `walk` and `path` support incoming, outgoing and both directions. `path --evidence` returns a source occurrence per hop in its original direction. |
| Discover | `graph evidence --path FILE` shows occurrences, syntax and offsets. `related` suggests unlinked two-hop candidates and discounts common hubs. `neighborhood` explores around a seed or a path between two files. |
| Audit | `graph audit --kind unresolved` includes missing targets, ties and bad anchors. `components`, `scc`, `floating`, `inbound-scope` and `orphans` describe connectivity. `bridges` and `articulation` locate edges or files whose removal would split a weak component. |
| Metadata | `meta tags`, `aliases`, `properties` and `headings`. `task list --state open` supports scope, text filtering and pagination. |
| Bases | `base list`, `base schema --path-or-id PATH` and `base view --path-or-id PATH --view-name NAME`. Pass `--as-of YYYY-MM-DD` when the schema reports `requires_as_of`. |
| Query | `query --from docs --where 'path contains "Notes/"' --sort title:asc --select path,title`. Other sources include files, task, graph, meta:tags, meta:aliases, meta:properties and base:PATH. |
| Validate | `validate . --recursive` checks structural frontmatter and Base conventions directly on disk. Check `invalid`. |

## Find broken paths and islands

```sh
./tao graph audit --kind health --from "Home.md" --only notes
./tao graph audit --kind unreachable --from "Home.md" --limit 10000
./tao graph audit --kind disconnected --only all
./tao graph audit --kind no_incoming --scope Notes
./tao graph audit --kind deadends --only notes
./tao graph audit --kind unresolved
```

Use the full vault-relative path of your home note. The health report shows totals and three examples per group. Use `--limit 0` for counts only. Select any group by name and page with `--limit` and `--offset` to see every item. `--scope` and `--only notes|attachments|all` select results after traversal. An incoming link from another folder still counts.

- **Floating** files have no neighbours. **Disconnected** files fall outside the largest weakly connected component. A group of notes can refer to each other yet be disconnected.
- **Unreachable** files have no directed path from the chosen entry note. Even a single weak component can contain many of these. Start by checking whether a missing index link would restore a whole branch.
- **No incoming** finds files with no backlink from another file. **Dead ends** have no outgoing link to another file. An imported source can be a legitimate leaf. Find its parent with `graph links --path FILE --direction incoming`. Self-links alone do not count.
- **Unresolved** covers missing destinations, ambiguous matches and bad anchors. Review PDF annotations separately with `--kind pdf_reference`. Tao never edits source files.

## PDF and image coverage

New indexes default to `--pdf-pages 0`. Explicit PDF reads still work. A full configuration indexes up to 512 pages per document. `--ocr-pages N` selects pages 1 through N within the native window. Blank pages within the window go to OCR, including scans among text pages. The macOS worker also checks suspicious text layers. For example, a scanned page with just a digital page number keeps the number and gains a separate searchable OCR layer. Limits and mode persist across refreshes.

Tao reads a subset of classic PDFs directly in Blood. For other layouts and scans, a local Objective-C++ worker uses Poppler for text, Core Graphics for page drawing and annotations, and Apple Vision for English OCR. Tao retries a failed Vision request once, up to two retries per PDF. If a whole scan returns empty, Tao retries the selected pages with local Tesseract. The portable reader also uses Tesseract. Image OCR runs only on request. PDF actions and URLs are never executed.

```sh
./tao doc read --path "Source.pdf" --page 14 --pages 3
./tao doc read --path "Source.pdf" --page 14 --ocr
./tao doc read --path "Scan.png" --ocr
./tao graph audit --kind missing_text
./tao graph audit --kind ocr_partial
./tao graph audit --kind unreadable
```

`needs_ocr` counts wholly blank native windows. `ocr_indexed` counts documents with some recognised text. `missing_text` includes unreadable PDFs. `ocr_partial` finds blank pages beyond the attempted recognition window. `partial_pdf` covers truncated processing. Verify figures against originals.

### Preview a vault quickly

`accurate` is the default. On macOS the optional `quick` profile trades transcription fidelity for speed. Use it for discovery in a separate index. Its results can miss names and amounts even where a page has text. Search hits involving cached OCR and reads of cached quick text carry `quick_ocr:true`. Use the source PDF for decisions.

```sh
./tao --vault-root "$V" --index "$PWD/.local/quick.idx" vault reindex --pdf-pages 512 --ocr-pages 512 --ocr-mode quick
./tao --vault-root "$V" --index "$PWD/.local/quick.idx" search "invoice" --snippets
```

Switching modes reprocesses PDFs. Omit the flag to keep the snapshot's current mode. Quick requires the local macOS worker and a positive OCR window. The portable reader has a single OCR policy.

## Updates and compatibility

- `./tao watch` runs in the foreground. The login agent runs it in the background. Events trigger a debounced rescan after files settle. A periodic sweep catches missed events.
- An exclusive writer rechecks size, identity, change and modification times, and inventory before atomic publication. Updates reuse unchanged records and remap IDs, then resolve connections against current paths and aliases. `--retry-failed` retries missing, truncated or incomplete PDF extractions while retaining successful records. `--force` bypasses re-use.
- The scanner respects root `.taoignore` rules and skips symlinks and internal directories. Snapshots contain private material. Keep them outside the vault and only open trusted local indexes. `--no-pii` restricts snippets but cannot anonymise filenames or arbitrary content.
- `src/processors.blood` owns the adapter registry. The native helpers handle macOS events and page processing. Adding a format requires an explicit adapter and tests. Vault files cannot register executables.
- Former Rust clients should check fields and flags against `tools`. This release implements a subset of the document query language and Base interpreter. It replaces the socket daemon with `serve` over standard input and output. The original SQLite database remains separate.
