use serde::Serialize;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GlobalFlag {
    pub(crate) name: &'static str,
    pub(crate) description: &'static str,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ToolParameter {
    pub(crate) name: &'static str,
    #[serde(rename = "type")]
    pub(crate) type_name: &'static str,
    pub(crate) required: bool,
    pub(crate) description: &'static str,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ToolDefinition {
    pub(crate) name: &'static str,
    command: &'static str,
    category: &'static str,
    description: &'static str,
    parameters: &'static [ToolParameter],
    pub(crate) output_fields: &'static [&'static str],
    output_schema: &'static str,
    input_schema: &'static str,
    idempotent: bool,
    rate_limit: Option<&'static str>,
    example: &'static str,
    stability: Stability,
}

const GLOBAL_FLAGS: &[GlobalFlag] = &[
    GlobalFlag {
        name: "--toon",
        description: "Emit Toon instead of the default JSON envelope.",
    },
    GlobalFlag {
        name: "--execution-mode",
        description: "auto, direct, or required-daemon; default auto.",
    },
    GlobalFlag {
        name: "--timeout-ms",
        description: "Request deadline including queued work; default 120000 milliseconds.",
    },
    GlobalFlag {
        name: "--continuation",
        description: "Bind a paged read to the prior response token; reject changed query, scope, policy or publication.",
    },
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Stability {
    Stable,
    Operational,
}

// One declaration per parameter. Reuse the same metadata across every command.
macro_rules! parameters {
    ($($id:ident: $required:literal, $name:literal, $kind:literal, $description:literal;)*) => {
        $(const $id: ToolParameter = ToolParameter {
            name: $name, type_name: $kind, required: $required, description: $description,
        };)*
    };
}

parameters! {
    // Identifier, required, CLI name, type, description.
    TOOL_NAME: false, "name", "string",
        "Dotted tool name to inspect, for example `doc.read`.";
    VAULT_ROOT: false, "vault_root", "string",
        "Absolute vault root path. Falls back to config or env defaults.";
    DB_PATH: false, "db_path", "string",
        "Absolute sqlite database override path.";
    PATH: true, "path", "string",
        "Vault-relative normalized source path.";
    VALIDATE_PATH: true, "path", "string",
        "File or folder path to validate, either vault-relative or absolute under the vault root.";
    QUERY_PATH: false, "path", "string",
        "Optional vault-relative note path for graph query scopes.";
    DRY_RUN: false, "dry_run", "boolean",
        "Validate the operation and return the intended action without writing state.";
    DEEP: false, "deep", "boolean",
        "Scan the vault filesystem to report precise reconciliation drift.";
    RECURSIVE: false, "recursive", "boolean",
        "Validate supported files under nested folders.";
    PATH_OR_ID: true, "path_or_id", "string",
        "Base id or normalized base file path.";
    VIEW_NAME: true, "view_name", "string",
        "Base table view name.";
    QUERY_VIEW_NAME: false, "view_name", "string",
        "Optional base table view name when `--from base:<id-or-path>` is used.";
    PAGE: false, "page", "integer",
        "One-based page number.";
    PAGE_SIZE: false, "page_size", "integer",
        "Page size for paged base views.";
    LIMIT: false, "limit", "integer",
        "Maximum number of rows to return.";
    OFFSET: false, "offset", "integer",
        "Zero-based row offset.";
    OPTIONAL_SCOPE: false, "scope", "string",
        "Vault-relative folder or file prefix for inbound-scope audits.";
    AUDIT_KIND: true, "kind", "string",
        "Graph audit kind: unresolved|deadends|orphans|floating|components|inbound-scope.";
    INCLUDE_MARKDOWN: false, "include_markdown", "boolean",
        "Include markdown files in a scoped inbound audit.";
    INCLUDE_NON_MD: false, "include_non_md", "boolean",
        "Include non-markdown files in a scoped inbound audit.";
    EXCLUDE_PREFIX: false, "exclude_prefix", "string[]",
        "Repeatable path prefixes to exclude from a scoped audit.";
    DEPTH: false, "depth", "integer",
        "Maximum traversal depth.";
    INCLUDE_UNRESOLVED: false, "include_unresolved", "boolean",
        "Include unresolved links in graph traversal output.";
    INCLUDE_FOLDERS: false, "include_folders", "boolean",
        "Include folder overlay edges in graph traversal output.";
    SAMPLE_SIZE: false, "sample_size", "integer",
        "Number of members to sample when full members are not requested.";
    COMPONENT_MODE: false, "mode", "string",
        "Graph component mode: `weak` or `strong`.";
    INCLUDE_MEMBERS: false, "include_members", "boolean",
        "Return the full member list for each component.";
    DIRECTION: false, "direction", "string",
        "Graph neighbor direction: `all`, `outgoing`, or `incoming`.";
    FROM: true, "from", "string",
        "Start note path or query scope selector, depending on the command.";
    TO: true, "to", "string",
        "End note path.";
    MAX_DEPTH: false, "max_depth", "integer",
        "Maximum shortest-path traversal depth.";
    MAX_NODES: false, "max_nodes", "integer",
        "Maximum explored nodes before aborting path search.";
    STATE: false, "state", "string",
        "Task state filter or target state, depending on the command.";
    QUERY: false, "query", "string",
        "Free-text filter or search query.";
    SEARCH_KIND: false, "kind", "string",
        "Search kind: auto|all|docs|files|bases|properties|tasks|graph.";
    EXT: false, "ext", "string[]",
        "Extension filter, repeatable or comma-separated.";
    CONTEXT: false, "context", "boolean",
        "Include bounded graph/context expansion.";
    INCLUDE_CONTENT: false, "include_content", "boolean",
        "Include bounded note body excerpts.";
    NO_PII: false, "no_pii", "boolean",
        "Redact local frontmatter and property values.";
    SELECT: false, "select", "string",
        "Comma-separated docs projection columns.";
    WHERE: false, "where", "string",
        "Typed filter expression.";
    SORT: false, "sort", "string",
        "Comma-separated multi-key sort expression.";
    EXPLAIN: false, "explain", "boolean",
        "Return logical and physical plan metadata.";
    EXECUTE: false, "execute", "boolean",
        "Execute rows when used with `--explain`.";
    SOCKET: false, "socket", "string",
        "Explicit unix domain socket path for the warm daemon.";
    FOREGROUND: false, "foreground", "boolean",
        "Run the daemon in the foreground.";
    STARTUP_TIMEOUT_MS: false, "startup_timeout_ms", "integer",
        "Maximum wait time for background daemon startup.";
    SOCKET_DIR: false, "socket_dir", "string",
        "Directory used to discover managed daemon sockets.";
    REVISION: false, "revision", "string",
        "Continuation revision returned by the first content window; required for continuation.";
    WAIT_CONTENT: false, "wait_content_ms", "integer",
        "Wait for local PDF extraction within this time budget; default 0 reports pending work.";
}

// Expand schema URIs at compile time instead of allocating strings per serialization.
macro_rules! tool {
    ($name:literal, $category:literal, $command:literal,
     $description:literal, params: $params:expr, output: $fields:expr,
     idempotent: $idempotent:literal, stability: $stability:ident, example: $example:literal) => {
        ToolDefinition {
            name: $name,
            category: $category,
            command: $command,
            description: $description,
            parameters: &$params,
            output_fields: &$fields,
            output_schema: concat!("tao://schemas/cli/", $name, "/output/v1"),
            input_schema: concat!("tao://schemas/cli/", $name, "/input/v1"),
            idempotent: $idempotent,
            rate_limit: None,
            example: $example,
            stability: Stability::$stability,
        }
    };
}

const TOOLS: &[ToolDefinition] = &[
    tool! {
        "config.show", "system", "tao config show",
        "Return effective configuration values and the inputs that selected them.",
        params: [VAULT_ROOT, DB_PATH],
        output: [
            "vault_root", "data_dir", "db_path", "case_policy", "sources", "inputs", "precedence",
        ],
        idempotent: true, stability: Stable,
        example: "tao config show --vault-root /abs/vault"
    },
    tool! {
        "base.list", "base", "tao base list",
        "List indexed base definitions.",
        params: [VAULT_ROOT, DB_PATH],
        output: ["items", "invalid", "total", "valid_total", "invalid_total"],
        idempotent: true, stability: Stable,
        example: "tao base list --vault-root /abs/vault"
    },
    tool! {
        "base.schema", "base", "tao base schema --path-or-id <value>",
        "Return one base schema contract.",
        params: [VAULT_ROOT, DB_PATH, PATH_OR_ID],
        output: ["base_id", "file_path", "views"],
        idempotent: true, stability: Stable,
        example: "tao base schema --vault-root /abs/vault --path-or-id views/projects.base"
    },
    tool! {
        "base.view", "base", "tao base view --path-or-id <value> --view-name <value>",
        "Query one base table view.",
        params: [VAULT_ROOT, DB_PATH, PATH_OR_ID, VIEW_NAME, PAGE, PAGE_SIZE],
        output: [
            "base_id", "file_path", "view_name", "page", "page_size", "total", "has_more",
            "columns", "sorts", "grouping", "relation_diagnostics", "execution", "rows",
        ],
        idempotent: true, stability: Stable,
        example: "tao base view --vault-root /abs/vault --path-or-id views/projects.base --view-name ActiveProjects"
    },
    tool! {
        "doc.list", "doc", "tao doc list",
        "List a bounded window of indexed Markdown notes.",
        params: [VAULT_ROOT, DB_PATH, LIMIT, OFFSET],
        output: ["items", "total", "offset", "next_offset"],
        idempotent: true, stability: Stable,
        example: "tao doc list --vault-root /abs/vault"
    },
    tool! {
        "doc.read", "doc", "tao doc read --path <value>",
        "Read bounded indexed Markdown/TXT/PDF content or an asset inventory record.",
        params: [VAULT_ROOT, DB_PATH, PATH, LIMIT, OFFSET, REVISION],
        output: [
            "path", "format", "file_group", "desired_revision", "served_revision",
            "continuation_revision", "stale", "coverage", "availability", "extractor_identity",
            "desired_extractor_identity", "total_segments", "offset", "all_indexed_text_returned",
            "metadata", "diagnostics", "original", "segments", "next_offset",
        ],
        idempotent: true, stability: Stable,
        example: "tao doc read --vault-root /abs/vault --path notes/today.md"
    },
    tool! {
        "graph.links", "graph", "tao graph links --path <value>",
        "Canonical one-hop graph link window for a note.",
        params: [VAULT_ROOT, DB_PATH, PATH, DIRECTION, LIMIT, OFFSET],
        output: [
            "path", "direction", "representation", "complete", "items", "total", "limit", "offset",
        ],
        idempotent: true, stability: Stable,
        example: "tao graph links --vault-root /abs/vault --path notes/root.md --direction all"
    },
    tool! {
        "graph.audit", "graph", "tao graph audit --kind <value>",
        "Canonical graph-quality audit window for unresolved links, structural isolates, components, or scoped inbound coverage.",
        params: [
            VAULT_ROOT, DB_PATH, AUDIT_KIND, OPTIONAL_SCOPE, INCLUDE_MARKDOWN, INCLUDE_NON_MD,
            EXCLUDE_PREFIX, INCLUDE_MEMBERS, SAMPLE_SIZE, COMPONENT_MODE, LIMIT, OFFSET,
        ],
        output: [
            "kind", "items", "total", "limit", "offset", "scope", "mode", "total_files",
            "linked_files", "unlinked_files", "include_markdown", "include_non_md",
            "exclude_prefixes", "total_floating", "notes_count", "attachments_count", "domain",
            "complete", "include_members", "sample_size",
        ],
        idempotent: true, stability: Stable,
        example: "tao graph audit --vault-root /abs/vault --kind unresolved --limit 20"
    },
    tool! {
        "graph.path", "graph", "tao graph path --from <value> --to <value>",
        "Return the shortest path between two notes.",
        params: [VAULT_ROOT, DB_PATH, FROM, TO, MAX_DEPTH, MAX_NODES],
        output: [
            "from", "to", "found", "max_depth", "max_nodes", "explored_nodes", "examined_edges",
            "complete", "truncation_reason", "edge_count", "path",
        ],
        idempotent: true, stability: Stable,
        example: "tao graph path --vault-root /abs/vault --from notes/a.md --to notes/b.md"
    },
    tool! {
        "graph.walk", "graph", "tao graph walk --path <value>",
        "Walk graph neighbors from one root note.",
        params: [VAULT_ROOT, DB_PATH, PATH, DEPTH, LIMIT, INCLUDE_UNRESOLVED, INCLUDE_FOLDERS],
        output: [
            "path", "depth", "include_folders", "total", "items", "returned", "limit", "complete",
            "truncation_reason", "examined_edges", "discovered_nodes",
        ],
        idempotent: true, stability: Stable,
        example: "tao graph walk --vault-root /abs/vault --path notes/root.md --depth 2"
    },
    tool! {
        "health", "system", "tao health",
        "Return a fast vault health snapshot with actionable checks and runtime state.",
        params: [VAULT_ROOT, DB_PATH, DEEP],
        output: ["status", "checks", "stats", "runtime", "vault_root", "db_path"],
        idempotent: true, stability: Stable,
        example: "tao health --vault-root /abs/vault"
    },
    tool! {
        "meta.aliases", "meta", "tao meta aliases",
        "Aggregate aliases across a vault window.",
        params: [VAULT_ROOT, DB_PATH, LIMIT, OFFSET],
        output: ["items", "total", "limit", "offset"],
        idempotent: true, stability: Stable,
        example: "tao meta aliases --vault-root /abs/vault"
    },
    tool! {
        "meta.properties", "meta", "tao meta properties",
        "Aggregate property keys across a vault window.",
        params: [VAULT_ROOT, DB_PATH, LIMIT, OFFSET],
        output: ["items", "total", "limit", "offset"],
        idempotent: true, stability: Stable,
        example: "tao meta properties --vault-root /abs/vault"
    },
    tool! {
        "meta.tags", "meta", "tao meta tags",
        "Aggregate tags across a vault window.",
        params: [VAULT_ROOT, DB_PATH, LIMIT, OFFSET],
        output: ["items", "total", "limit", "offset"],
        idempotent: true, stability: Stable,
        example: "tao meta tags --vault-root /abs/vault"
    },
    tool! {
        "query.run", "query", "tao query --from <scope>",
        "Run the unified read query entrypoint across docs, graph, task, meta, or base scopes.",
        params: [
            VAULT_ROOT, DB_PATH, FROM, QUERY, QUERY_PATH, QUERY_VIEW_NAME, SELECT, WHERE, SORT,
            EXPLAIN, EXECUTE, LIMIT, OFFSET,
        ],
        output: [
            "from", "items", "rows", "columns", "total", "limit", "offset", "logical_plan",
            "physical_plan", "explain", "base_id", "file_path", "view_name", "path",
            "outgoing_total", "backlinks_total", "outgoing", "backlinks", "kind",
        ],
        idempotent: true, stability: Stable,
        example: "tao query --vault-root /abs/vault --from docs --query project --limit 20"
    },
    tool! {
        "search.run", "search", "tao search <query>",
        "Run graph-aware indexed vault search across docs, files, bases, properties, tasks, and links.",
        params: [
            VAULT_ROOT, DB_PATH, QUERY, QUERY_PATH, SEARCH_KIND, OPTIONAL_SCOPE, EXT, CONTEXT,
            DEPTH, LIMIT, INCLUDE_CONTENT, NO_PII,
        ],
        output: [
            "query", "mode", "candidates", "files", "docs", "properties", "tasks", "graph",
            "context", "total", "limit", "content_truncated", "content_coverage",
        ],
        idempotent: true, stability: Stable,
        example: "tao search invoice --vault-root /abs/vault --kind files --scope WORK/012-FINANCE --limit 10"
    },
    tool! {
        "task.list", "task", "tao task list",
        "List extracted markdown tasks.",
        params: [VAULT_ROOT, DB_PATH, STATE, QUERY, LIMIT, OFFSET],
        output: ["items", "total", "limit", "offset"],
        idempotent: true, stability: Stable,
        example: "tao task list --vault-root /abs/vault --state open"
    },
    tool! {
        "validate", "validate", "tao validate <path>",
        "Validate markdown frontmatter, base files, or supported files in a folder.",
        params: [VAULT_ROOT, DB_PATH, VALIDATE_PATH, RECURSIVE],
        output: [
            "path", "mode", "recursive", "files_checked", "valid", "invalid", "unsupported",
            "diagnostics", "coverage",
        ],
        idempotent: true, stability: Stable,
        example: "tao validate notes/today.md --vault-root /abs/vault"
    },
    tool! {
        "tools", "system", "tao tools [name] [--toon]",
        "Return the public tool registry catalog or one tool definition.",
        params: [TOOL_NAME],
        output: [
            "version", "outputFormats", "defaultOutputFormat", "tools", "tool", "globalFlags",
            "schemas",
        ],
        idempotent: true, stability: Stable,
        example: "tao tools graph.walk"
    },
    tool! {
        "vault.daemon.start", "vault", "tao vault daemon start",
        "Ensure the background warm runtime exists for one vault; normal commands may also auto-start it implicitly.",
        params: [SOCKET, VAULT_ROOT, DB_PATH, FOREGROUND, STARTUP_TIMEOUT_MS],
        output: ["socket", "started", "already_running", "pid", "foreground", "stopped"],
        idempotent: false, stability: Operational,
        example: "tao vault daemon start --vault-root /abs/vault"
    },
    tool! {
        "vault.daemon.status", "vault", "tao vault daemon status",
        "Return background warm-runtime status for inspection and troubleshooting.",
        params: [SOCKET, VAULT_ROOT, DB_PATH],
        output: [
            "socket", "running", "state", "uptime_ms", "cached_connections", "cached_kernels",
            "cached_results",
        ],
        idempotent: true, stability: Operational,
        example: "tao vault daemon status --vault-root /abs/vault"
    },
    tool! {
        "vault.daemon.stop", "vault", "tao vault daemon stop",
        "Stop one background warm runtime; later normal commands may auto-start it again.",
        params: [SOCKET, VAULT_ROOT, DB_PATH],
        output: ["socket", "stopped", "running"],
        idempotent: false, stability: Operational,
        example: "tao vault daemon stop --vault-root /abs/vault"
    },
    tool! {
        "vault.daemon.stop_all", "vault", "tao vault daemon stop-all",
        "Stop all managed background runtimes and prune stale socket files; later normal commands may auto-start again.",
        params: [SOCKET_DIR],
        output: [
            "socket_dir", "discovered_sockets", "running_before_stop", "stopped", "pruned_stale",
            "failed",
        ],
        idempotent: false, stability: Operational,
        example: "tao vault daemon stop-all"
    },
    tool! {
        "vault.open", "vault", "tao vault open",
        "Open one vault path and initialize sqlite state.",
        params: [VAULT_ROOT, DB_PATH],
        output: ["vault_root", "db_path", "db_ready", "migrations_applied"],
        idempotent: true, stability: Stable,
        example: "tao vault open --vault-root /abs/vault"
    },
    tool! {
        "vault.preflight", "vault", "tao vault preflight",
        "Validate migration state and checksums before startup migration apply.",
        params: [VAULT_ROOT, DB_PATH],
        output: [
            "database_exists", "migrations_table_exists", "known_migrations", "applied_migrations",
            "pending_migrations",
        ],
        idempotent: true, stability: Stable,
        example: "tao vault preflight --vault-root /abs/vault"
    },
    tool! {
        "vault.reindex", "vault", "tao vault reindex",
        "Run smart reindex and refresh index totals.",
        params: [VAULT_ROOT, DB_PATH, DRY_RUN, WAIT_CONTENT],
        output: [
            "mode", "reason", "dry_run", "scan_mode", "would_write", "indexed_files",
            "markdown_files", "links_total", "unresolved_links", "properties_total", "bases_total",
            "search_segments_total", "search_aliases_total", "search_index_stale",
            "would_rebuild_search_index", "search_segments_rebuilt", "search_corpus_refresh",
            "content", "index_complete", "content_complete", "drift_paths", "batches_applied",
            "upserted_files", "removed_files",
        ],
        idempotent: false, stability: Stable,
        example: "tao vault reindex --vault-root /abs/vault"
    },
];

pub(crate) fn global_flags() -> &'static [GlobalFlag] {
    GLOBAL_FLAGS
}

pub(crate) fn public_tools_catalog() -> Vec<ToolDefinition> {
    let mut tools: Vec<_> = TOOLS
        .iter()
        .copied()
        .filter(|tool| tool.stability == Stability::Stable)
        .collect();
    tools.sort_unstable_by_key(|tool| (tool.category, tool.name));
    tools
}

pub(crate) fn tool_detail(name: &str) -> Option<ToolDefinition> {
    TOOLS.iter().copied().find(|tool| tool.name == name)
}

#[path = "registry_schemas.rs"]
mod schemas;
#[cfg(test)]
pub(crate) use schemas::assert_schema_types;
pub(crate) use schemas::tool_schemas;
