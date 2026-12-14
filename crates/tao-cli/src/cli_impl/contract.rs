use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CommandResult {
    pub(crate) command: String,
    pub(crate) summary: String,
    pub(crate) args: JsonValue,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ExtractedTask {
    pub(crate) path: String,
    pub(crate) line: usize,
    pub(crate) state: String,
    pub(crate) text: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct JsonEnvelope<T: Serialize> {
    pub(crate) ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<JsonError>,
    pub(crate) meta: JsonMeta,
}

#[derive(Debug, Serialize)]
pub(crate) struct JsonError {
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) details: Option<JsonValue>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct JsonMeta {
    pub(crate) tool: String,
    pub(crate) elapsed: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) has_more: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) runtime: Option<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) continuation: Option<JsonValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExitKind {
    Success,
    Failure,
    Usage,
    Blocked,
}

impl ExitKind {
    pub(crate) fn code(self) -> i32 {
        match self {
            Self::Success => 0,
            Self::Failure => 1,
            Self::Usage | Self::Blocked => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputFormat {
    Json,
    Toon,
}

#[derive(Debug)]
pub(crate) struct ClassifiedCliError {
    pub(crate) exit_kind: ExitKind,
    pub(crate) error: JsonError,
}

#[derive(Debug)]
pub(crate) struct CliContractError {
    pub(crate) exit_kind: ExitKind,
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) hint: Option<String>,
    pub(crate) details: Option<JsonValue>,
}

#[derive(Debug)]
pub(crate) struct RunResult {
    pub(crate) exit_kind: ExitKind,
    pub(crate) stdout: Option<String>,
    pub(crate) stderr: Option<String>,
    pub(crate) clap_output: Option<ClapOutput>,
}

#[derive(Debug)]
pub(crate) enum ClapOutput {
    RootHelp,
    SubcommandHelp(Vec<String>),
    Error(clap::Error),
}

impl<T: Serialize> JsonEnvelope<T> {
    pub(crate) fn success(data: T, meta: JsonMeta) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
            meta,
        }
    }

    pub(crate) fn failure(error: JsonError, meta: JsonMeta) -> Self {
        Self {
            ok: false,
            data: None,
            error: Some(error),
            meta,
        }
    }
}

impl CliContractError {
    pub(crate) fn failure(
        code: &'static str,
        message: impl Into<String>,
        hint: impl Into<Option<String>>,
        details: Option<JsonValue>,
    ) -> Self {
        Self {
            exit_kind: ExitKind::Failure,
            code,
            message: message.into(),
            hint: hint.into(),
            details,
        }
    }

    pub(crate) fn blocked(
        code: &'static str,
        message: impl Into<String>,
        hint: impl Into<Option<String>>,
        details: Option<JsonValue>,
    ) -> Self {
        Self {
            exit_kind: ExitKind::Blocked,
            code,
            message: message.into(),
            hint: hint.into(),
            details,
        }
    }

    pub(crate) fn invalid_argument(message: impl Into<String>) -> Self {
        Self::failure(
            "invalid_argument",
            message,
            Some("check command arguments and retry".to_string()),
            None,
        )
    }

    pub(crate) fn blocked_prerequisite(message: impl Into<String>) -> Self {
        Self::blocked(
            "blocked_prerequisite",
            message,
            Some("fix the vault or database configuration and retry".to_string()),
            None,
        )
    }

    pub(crate) fn daemon_unavailable(message: impl Into<String>) -> Self {
        Self::blocked(
            "daemon_unavailable",
            message,
            Some(
                "daemon auto-start failed; check socket path permissions or override --daemon-socket"
                    .to_string(),
            ),
            None,
        )
    }

    pub(crate) fn query_parse_error(message: impl Into<String>) -> Self {
        Self::failure(
            "query_parse_error",
            message,
            Some("fix query expression syntax and retry".to_string()),
            None,
        )
    }

    pub(crate) fn query_type_mismatch(message: impl Into<String>) -> Self {
        Self::failure(
            "query_type_mismatch",
            message,
            Some(
                "compare fields with same-type literals, or use `contains` for text casting"
                    .to_string(),
            ),
            None,
        )
    }
}

impl std::fmt::Display for CliContractError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for CliContractError {}

pub(crate) fn emit_output(output: &str, to_stderr: bool) -> std::io::Result<()> {
    let mut writer: Box<dyn Write> = if to_stderr {
        Box::new(std::io::stderr().lock())
    } else {
        Box::new(std::io::stdout().lock())
    };
    let result = writer.write_all(output.as_bytes()).and_then(|()| {
        if output.ends_with('\n') {
            Ok(())
        } else {
            writer.write_all(b"\n")
        }
    });
    match result {
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        other => other,
    }
}

pub(crate) fn emit_clap_output(output: ClapOutput) {
    match output {
        ClapOutput::RootHelp => {
            let mut command = Cli::command();
            let output = command.render_help().to_string();
            let _ = emit_output(&output, false);
        }
        ClapOutput::SubcommandHelp(path) => {
            let mut args = vec!["tao".to_string()];
            args.extend(path);
            args.push("--help".to_string());
            let error = Cli::command()
                .try_get_matches_from(args)
                .expect_err("subcommand help should render clap display error");
            let _ = error.print();
        }
        ClapOutput::Error(error) => {
            let _ = error.print();
        }
    }
}

pub(crate) fn handle_parse_error(error: clap::Error, raw_args: &[OsString]) -> RunResult {
    match error.kind() {
        ClapErrorKind::DisplayHelp
        | ClapErrorKind::DisplayVersion
        | ClapErrorKind::MissingSubcommand
        | ClapErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => RunResult {
            exit_kind: ExitKind::Success,
            stdout: None,
            stderr: None,
            clap_output: Some(match error.kind() {
                ClapErrorKind::DisplayHelp | ClapErrorKind::DisplayVersion => {
                    ClapOutput::Error(error)
                }
                _ => help_output_for_missing_subcommand(raw_args).unwrap_or(ClapOutput::RootHelp),
            }),
        },
        _ => RunResult {
            exit_kind: ExitKind::Usage,
            stdout: None,
            stderr: None,
            clap_output: Some(ClapOutput::Error(error)),
        },
    }
}

fn help_output_for_missing_subcommand(raw_args: &[OsString]) -> Option<ClapOutput> {
    let mut command = Cli::command();
    let mut path = Vec::<String>::new();
    for raw in raw_args.iter().skip(1) {
        let name = raw.to_str()?;
        if name.starts_with('-') {
            continue;
        }
        let next = command.find_subcommand(name).cloned()?;
        path.push(name.to_string());
        command = next;
    }
    if path.is_empty() {
        None
    } else {
        Some(ClapOutput::SubcommandHelp(path))
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn render_error_output(error: &anyhow::Error) -> Result<String> {
    let classified = classify_cli_error(error);
    render_error_output_for_tool("tao", Duration::ZERO, &classified)
}

pub(crate) fn render_error_output_for_tool(
    tool: &str,
    elapsed: Duration,
    classified: &ClassifiedCliError,
) -> Result<String> {
    render_error_output_for_tool_with_format(tool, elapsed, classified, OutputFormat::Json)
}

pub(crate) fn render_error_output_for_tool_with_format(
    tool: &str,
    elapsed: Duration,
    classified: &ClassifiedCliError,
    output_format: OutputFormat,
) -> Result<String> {
    let envelope = JsonEnvelope::<JsonValue>::failure(
        JsonError {
            code: classified.error.code.clone(),
            message: classified.error.message.clone(),
            hint: classified.error.hint.clone(),
            details: classified.error.details.clone(),
        },
        error_meta(tool, elapsed),
    );
    render_envelope(&envelope, output_format).context("serialize error envelope")
}

pub(crate) fn fallback_render_error(
    tool: &str,
    elapsed: Duration,
    classified_error: &JsonError,
    render_message: &str,
    output_format: OutputFormat,
) -> String {
    let fallback = serde_json::json!({
        "ok": false,
        "error": {
            "code": "render_failed",
            "message": format!("failed to serialize cli envelope: {render_message}"),
            "hint": "inspect the original error payload in details and retry",
            "details": {
                "original": classified_error,
            },
        },
        "meta": error_meta(tool, elapsed),
    });

    match output_format {
        OutputFormat::Json => fallback.to_string(),
        OutputFormat::Toon => {
            toon_format::encode_default(&fallback).unwrap_or_else(|_| fallback.to_string())
        }
    }
}

pub(crate) fn classify_cli_error(error: &anyhow::Error) -> ClassifiedCliError {
    if let Some(remote) = error.downcast_ref::<super::daemon::RemoteCliError>() {
        return ClassifiedCliError {
            exit_kind: if remote.exit_code == 2 {
                ExitKind::Blocked
            } else {
                ExitKind::Failure
            },
            error: JsonError {
                code: remote.code.clone(),
                message: remote.message.clone(),
                hint: remote.hint.clone(),
                details: remote.details.clone(),
            },
        };
    }
    if let Some(contract_error) = error.downcast_ref::<CliContractError>() {
        return ClassifiedCliError {
            exit_kind: contract_error.exit_kind,
            error: JsonError {
                code: contract_error.code.to_string(),
                message: contract_error.message.clone(),
                hint: contract_error.hint.clone(),
                details: contract_error.details.clone(),
            },
        };
    }

    if error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<tao_sdk_storage::MigrationRunnerError>(),
            Some(
                tao_sdk_storage::MigrationRunnerError::UnsupportedFormat { .. }
                    | tao_sdk_storage::MigrationRunnerError::UnsupportedSchema { .. }
                    | tao_sdk_storage::MigrationRunnerError::ChecksumMismatch { .. }
            )
        )
    }) {
        return ClassifiedCliError {
            exit_kind: ExitKind::Blocked,
            error: JsonError { code: "index_rebuild_required".into(), message: format!("{error:#}"), hint: Some("Stop the old daemon, archive or remove only the configured Tao index state, then run tao vault reindex. config show identifies custom paths. Vault source files must be preserved.".into()), details: None },
        };
    }

    let message = error.to_string();
    let (exit_kind, code, hint) = (
        ExitKind::Failure,
        "command_failed",
        Some("inspect message and rerun with corrected inputs".to_string()),
    );

    ClassifiedCliError {
        exit_kind,
        error: JsonError {
            code: code.to_string(),
            message,
            hint,
            details: None,
        },
    }
}

pub(crate) fn tool_name_for_command(command: &Commands) -> String {
    match command {
        Commands::Tools(_) => "tools".to_string(),
        Commands::Health(_) => "health".to_string(),
        Commands::Config { command } => match command {
            ConfigCommands::Show(_) => "config.show".to_string(),
        },
        Commands::Doc { command } => match command {
            DocCommands::Read(_) => "doc.read".to_string(),
            DocCommands::List(_) => "doc.list".to_string(),
        },
        Commands::Base { command } => match command {
            BaseCommands::List(_) => "base.list".to_string(),
            BaseCommands::View(_) => "base.view".to_string(),
            BaseCommands::Schema(_) => "base.schema".to_string(),
        },
        Commands::Graph { command } => match command {
            GraphCommands::Links(_) => "graph.links".to_string(),
            GraphCommands::Audit(_) => "graph.audit".to_string(),
            GraphCommands::Path(_) => "graph.path".to_string(),
            GraphCommands::Walk(_) => "graph.walk".to_string(),
        },
        Commands::Meta { command } => match command {
            MetaCommands::Properties(_) => "meta.properties".to_string(),
            MetaCommands::Tags(_) => "meta.tags".to_string(),
            MetaCommands::Aliases(_) => "meta.aliases".to_string(),
        },
        Commands::Task { command } => match command {
            TaskCommands::List(_) => "task.list".to_string(),
        },
        Commands::Validate(_) => "validate".to_string(),
        Commands::Search(_) => "search.run".to_string(),
        Commands::Query(_) => "query.run".to_string(),
        Commands::Vault { command } => match command {
            VaultCommands::Open(_) => "vault.open".to_string(),
            VaultCommands::Preflight(_) => "vault.preflight".to_string(),
            VaultCommands::Reindex(_) => "vault.reindex".to_string(),
            VaultCommands::Daemon { command } => match command {
                DaemonCommands::Start(_) => "vault.daemon.start".to_string(),
                DaemonCommands::Status(_) => "vault.daemon.status".to_string(),
                DaemonCommands::Stop(_) => "vault.daemon.stop".to_string(),
                DaemonCommands::StopAll(_) => "vault.daemon.stop_all".to_string(),
            },
            VaultCommands::DaemonServe(_) => "vault.daemon.serve".to_string(),
        },
    }
}

pub(crate) fn success_meta(tool: &str, elapsed: Duration, data: &JsonValue) -> JsonMeta {
    let count = payload_count(data);
    let total = payload_total(data, count);
    JsonMeta {
        tool: tool.to_string(),
        elapsed: elapsed.as_millis(),
        count,
        total,
        has_more: payload_has_more(data, count, total),
        runtime: None,
        continuation: None,
    }
}

pub(crate) fn error_meta(tool: &str, elapsed: Duration) -> JsonMeta {
    JsonMeta {
        tool: tool.to_string(),
        elapsed: elapsed.as_millis(),
        count: None,
        total: None,
        has_more: None,
        runtime: None,
        continuation: None,
    }
}

pub(crate) fn payload_count(data: &JsonValue) -> Option<u64> {
    for key in ["candidates", "items", "rows", "tools", "checks"] {
        if let Some(items) = data.get(key).and_then(JsonValue::as_array) {
            return Some(u64::try_from(items.len()).unwrap_or(u64::MAX));
        }
    }
    None
}

pub(crate) fn payload_total(data: &JsonValue, count: Option<u64>) -> Option<u64> {
    data.get("total").and_then(JsonValue::as_u64).or_else(|| {
        if data.get("tools").is_some() || data.get("checks").is_some() {
            count
        } else {
            None
        }
    })
}

pub(crate) fn payload_has_more(
    data: &JsonValue,
    count: Option<u64>,
    total: Option<u64>,
) -> Option<bool> {
    let total = total?;
    let count = count.unwrap_or(0);

    if let Some(offset) = data.get("offset").and_then(JsonValue::as_u64) {
        return Some(offset.saturating_add(count) < total);
    }
    if let (Some(page), Some(page_size)) = (
        data.get("page").and_then(JsonValue::as_u64),
        data.get("page_size").and_then(JsonValue::as_u64),
    ) {
        return Some(page.saturating_mul(page_size) < total);
    }

    Some(count < total)
}

// Attach metadata before encoding. A response can contain millions of bytes of
// projected rows, so never parse the payload again to insert a few metadata fields.
pub(crate) struct ResponseContext<'a> {
    pub(crate) backend: &'static str,
    pub(crate) cache: &'static str,
    pub(crate) pending: bool,
    pub(crate) request_id: &'a str,
    pub(crate) continuation: Option<&'a PageContinuation>,
}

impl ResponseContext<'_> {
    pub(crate) fn render(&self, result: &CommandResult, elapsed: Duration) -> Result<String> {
        self.encode(
            &result.args,
            success_meta(&result.command, elapsed, &result.args),
        )
    }

    pub(crate) fn encode<T: Serialize>(&self, data: T, mut meta: JsonMeta) -> Result<String> {
        meta.runtime = Some(serde_json::json!({
            "backend": self.backend,
            "resultCache": self.cache,
            "refreshPending": self.pending,
            "requestId": self.request_id,
            "protocolVersion": DAEMON_PROTOCOL_VERSION,
            "buildId": env!("TAO_BUILD_ID"),
        }));
        meta.continuation = self.continuation.map(|page| serde_json::json!({
            "token": page.token, "consistency": "generation_bound", "generation": page.generation,
        }));
        let mut envelope = JsonEnvelope::success(data, meta);
        let output = render_envelope(&envelope, OutputFormat::Json)?;
        // Preserve the direct-mode limit on the original envelope excluding
        // transport metadata. Measure only the small metadata delta near the cap.
        if self.backend == "direct" && output.len() as u64 > MAX_DAEMON_RESPONSE_BYTES {
            let decorated = serde_json::to_vec(&envelope.meta)?.len();
            envelope.meta.runtime = None;
            envelope.meta.continuation = None;
            let plain = serde_json::to_vec(&envelope.meta)?.len();
            if (output.len() - decorated + plain) as u64 > MAX_DAEMON_RESPONSE_BYTES {
                return Err(runtime_error(
                    "response_too_large",
                    "response exceeds 16 MiB; request a smaller window",
                ));
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
pub(crate) fn render_output(json: bool, result: &CommandResult) -> Result<String> {
    if json {
        render_output_with_format(OutputFormat::Json, result, Duration::ZERO)
    } else {
        Ok(result.summary.clone())
    }
}

#[cfg(test)]
pub(crate) fn render_output_with_format(
    output_format: OutputFormat,
    result: &CommandResult,
    elapsed: Duration,
) -> Result<String> {
    render_envelope(
        &JsonEnvelope::success(
            &result.args,
            success_meta(&result.command, elapsed, &result.args),
        ),
        output_format,
    )
}

fn render_envelope<T: Serialize>(envelope: &T, output_format: OutputFormat) -> Result<String> {
    match output_format {
        OutputFormat::Json => serde_json::to_string(envelope).context("serialize json envelope"),
        OutputFormat::Toon => {
            toon_format::encode_default(envelope).context("serialize toon envelope")
        }
    }
}

pub(crate) fn retag_result(
    mut result: CommandResult,
    command: &str,
    summary: &str,
) -> CommandResult {
    result.command = command.to_string();
    result.summary = summary.to_string();
    result
}
