use serde::{Deserialize, Serialize};
use serde_json::Map as JsonMap;

/// Parsed `.base` document model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseDocument {
    /// All views defined in the `.base` file.
    pub views: Vec<BaseViewDefinition>,
}

/// One parsed view definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseViewDefinition {
    /// Stable user-facing view name.
    pub name: String,
    /// View kind.
    pub kind: BaseViewKind,
    /// Optional source path/pattern for the view.
    pub source: Option<String>,
    /// Filter clauses.
    #[serde(default)]
    pub filters: Vec<BaseFilterClause>,
    /// Additional recursive Obsidian filter, conjoined with flat predicates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_expression: Option<BaseFilterExpression>,
    /// Sort clauses.
    #[serde(default)]
    pub sorts: Vec<BaseSortClause>,
    /// Column configuration.
    #[serde(default)]
    pub columns: Vec<BaseColumnConfig>,
    /// Group-by key list.
    #[serde(default)]
    pub group_by: Vec<String>,
    /// Obsidian row grouping leaves each note in its own row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_group_by: Option<BaseSortClause>,
    /// Aggregate projection definitions.
    #[serde(default)]
    pub aggregates: Vec<BaseAggregateSpec>,
    /// Relation field definitions.
    #[serde(default)]
    pub relations: Vec<BaseRelationSpec>,
    /// Rollup field definitions.
    #[serde(default)]
    pub rollups: Vec<BaseRollupSpec>,
    /// Unknown keys preserved for forward compatibility.
    #[serde(default)]
    pub extras: JsonMap<String, serde_json::Value>,
}

/// Supported base view kinds in v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseViewKind {
    /// Table view.
    Table,
}

impl BaseViewKind {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Table => "table",
        }
    }
}

/// One filter clause in a table view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseFilterClause {
    /// Property key to filter on.
    pub key: String,
    /// Filter operator.
    pub op: BaseFilterOp,
    /// JSON value payload for the operator.
    pub value: serde_json::Value,
}

/// Boolean filter tree used by Obsidian Bases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseFilterExpression {
    All(Vec<Self>),
    Any(Vec<Self>),
    None(Vec<Self>),
    Clause(BaseFilterClause),
    InFolder(String),
}

impl BaseFilterExpression {
    /// Return scalar leaves in expression order for validation and property hydration.
    pub fn clauses(&self) -> Vec<&BaseFilterClause> {
        let mut clauses = Vec::new();
        self.collect_clauses(&mut clauses);
        clauses
    }

    fn collect_clauses<'a>(&'a self, clauses: &mut Vec<&'a BaseFilterClause>) {
        match self {
            Self::All(items) | Self::Any(items) | Self::None(items) => {
                for item in items {
                    item.collect_clauses(clauses);
                }
            }
            Self::Clause(clause) => clauses.push(clause),
            Self::InFolder(_) => {}
        }
    }
}

/// Supported filter operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseFilterOp {
    /// Equal.
    Eq,
    /// Not equal.
    NotEq,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Gte,
    /// Less than.
    Lt,
    /// Less than or equal.
    Lte,
    /// Substring/list contains.
    Contains,
    /// Any-of inclusion.
    In,
    /// Not-in inclusion.
    NotIn,
    /// Field existence check.
    Exists,
    /// Missing, null, or empty string/collection check.
    IsEmpty,
    /// String starts with prefix.
    StartsWith,
    /// String does not start with prefix.
    NotStartsWith,
    /// String ends with suffix.
    EndsWith,
}

/// One sort clause in a table view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseSortClause {
    /// Property key to sort by.
    pub key: String,
    /// Sort direction.
    pub direction: BaseSortDirection,
    /// Null ordering policy for this sort key.
    #[serde(default)]
    pub null_order: BaseNullOrder,
}

/// Supported sort directions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseSortDirection {
    /// Ascending order.
    Asc,
    /// Descending order.
    Desc,
}

/// Null ordering policy for sort operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BaseNullOrder {
    /// Place null values first.
    #[default]
    First,
    /// Place null values last.
    Last,
}

/// Column configuration in a table view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseColumnConfig {
    /// Property key rendered by the column.
    pub key: String,
    /// Optional user-facing label override.
    pub label: Option<String>,
    /// Optional width in character columns.
    pub width: Option<u16>,
    /// Hidden column marker.
    pub hidden: bool,
}

/// Aggregate projection definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseAggregateSpec {
    /// Aggregate output field alias.
    pub alias: String,
    /// Aggregate operation.
    pub op: BaseAggregateOp,
    /// Optional source key (omitted for `count`).
    pub key: Option<String>,
}

/// Supported aggregate operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseAggregateOp {
    Count,
    Sum,
    Min,
    Max,
}

/// Relation field declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseRelationSpec {
    /// Property key containing relation links.
    pub key: String,
}

/// Rollup field declaration over a relation field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseRollupSpec {
    /// Output alias.
    pub alias: String,
    /// Relation field key.
    pub relation_key: String,
    /// Target property key in related note.
    pub target_key: String,
    /// Rollup operation.
    pub op: BaseRollupOp,
}

/// Supported rollup operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseRollupOp {
    Count,
    Sum,
    Min,
    Max,
}

/// One registered base view entry with typed kind and serialized config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseViewRegistryEntry {
    /// Stable view name.
    pub name: String,
    /// View kind.
    pub kind: BaseViewKind,
    /// Normalized configuration payload.
    pub config: serde_json::Value,
}

/// Query planner request for one table view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableQueryPlanRequest {
    /// Target view name.
    pub view_name: String,
    /// One-based page number.
    pub page: u32,
    /// Page size.
    pub page_size: u32,
}

/// Compiled table query plan for one base view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableQueryPlan {
    /// View name.
    pub view_name: String,
    /// Optional path source prefix.
    pub source_prefix: Option<String>,
    /// Unique property keys required by filter/sort/column planning.
    pub required_property_keys: Vec<String>,
    /// Normalized filter predicates.
    pub filters: Vec<BaseFilterClause>,
    /// Additional recursive Obsidian filter, conjoined with flat predicates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_expression: Option<BaseFilterExpression>,
    /// Normalized sort clauses.
    pub sorts: Vec<BaseSortClause>,
    /// Normalized column list.
    pub columns: Vec<BaseColumnConfig>,
    /// Group-by key list.
    pub group_by: Vec<String>,
    /// Obsidian row grouping leaves each note in its own row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_group_by: Option<BaseSortClause>,
    /// Aggregate definitions.
    pub aggregates: Vec<BaseAggregateSpec>,
    /// Relation definitions.
    pub relations: Vec<BaseRelationSpec>,
    /// Rollup definitions.
    pub rollups: Vec<BaseRollupSpec>,
    /// Query limit.
    pub limit: usize,
    /// Query offset.
    pub offset: usize,
}
