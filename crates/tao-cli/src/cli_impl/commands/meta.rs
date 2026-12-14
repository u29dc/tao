use super::super::*;
use tao_sdk_service::{
    MetadataAggregationKind as Kind, MetadataAggregationRequest, MetadataAggregationService,
};

pub(crate) fn handle(command: MetaCommands, runtime: &mut RuntimeMode) -> Result<CommandResult> {
    let (args, kind, field, command, summary) = match command {
        MetaCommands::Properties(args) => (
            args,
            Kind::Properties,
            "key",
            "meta.properties",
            "meta properties completed",
        ),
        MetaCommands::Tags(args) => (
            args,
            Kind::Tags,
            "token",
            "meta.tags",
            "meta.tags completed",
        ),
        MetaCommands::Aliases(args) => (
            args,
            Kind::Aliases,
            "token",
            "meta.aliases",
            "meta.aliases completed",
        ),
    };
    let request = MetadataAggregationRequest::new(kind, args.limit, args.offset)?;
    let resolved = args.resolve()?;
    let page = with_connection(runtime, &resolved, |connection| {
        Ok(MetadataAggregationService.aggregate(connection, request)?)
    })?;
    let items = page
        .items
        .into_iter()
        .map(|item| serde_json::json!({ (field): item.value, "total": item.total }))
        .collect::<Vec<_>>();
    Ok(CommandResult {
        command: command.to_string(),
        summary: summary.to_string(),
        args: serde_json::json!({
            "total": page.total,
            "limit": page.limit,
            "offset": page.offset,
            "items": items,
        }),
    })
}
