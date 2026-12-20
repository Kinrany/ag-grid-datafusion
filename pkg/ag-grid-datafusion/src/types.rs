//! Serde wire types matching AG Grid's Server-Side Row Model (`IServerSideGetRowsRequest`)
//! and Community Infinite Row Model (`IGetRowsParams`).

use std::collections::HashMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

/// Column filters or an Advanced Filter tree sent by AG Grid (`filterModel`),
/// deserializable directly from JSON.
///
/// Supports both standard column-keyed `FilterModel` objects (`{ "<colId>": { ... } }`)
/// and AG Grid Enterprise `AdvancedFilterModel` trees (`{ "filterType": "join" | "text" | ... }`).
#[derive(Debug, Clone, PartialEq)]
pub struct FilterModel(pub(crate) FilterModelRepr);

/// Internal representation of [`FilterModel`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FilterModelRepr {
    /// Standard column-keyed filter model (`{ "<colId>": ColumnFilter }`).
    Columns(HashMap<String, ColumnFilter>),
    /// AG Grid Enterprise Advanced Filter tree (`enableAdvancedFilter: true`).
    Advanced(AdvancedFilterNode),
}

impl Default for FilterModel {
    fn default() -> Self {
        Self(FilterModelRepr::Columns(HashMap::new()))
    }
}

impl FilterModel {
    /// Creates an empty [`FilterModel`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if no filters are present (empty column map or a `join` with no conditions).
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            FilterModelRepr::Columns(map) => map.is_empty(),
            FilterModelRepr::Advanced(AdvancedFilterNode::Join(join)) => join.conditions.is_empty(),
            FilterModelRepr::Advanced(_) => false,
        }
    }
}

impl Serialize for FilterModel {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match &self.0 {
            FilterModelRepr::Columns(map) => map.serialize(serializer),
            FilterModelRepr::Advanced(node) => node.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for FilterModel {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let obj = value
            .as_object()
            .ok_or_else(|| serde::de::Error::custom("filterModel must be a JSON object"))?;

        // An AdvancedFilterModel always has a string `filterType` at the root.
        // In a standard column-keyed FilterModel, every top-level value is a JSON object
        // (even if a column is literally named "filterType").
        if obj.get("filterType").is_some_and(Value::is_string) {
            let node: AdvancedFilterNode =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            Ok(Self(FilterModelRepr::Advanced(node)))
        } else {
            let columns: HashMap<String, ColumnFilter> =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            Ok(Self(FilterModelRepr::Columns(columns)))
        }
    }
}

/// Request payload sent by AG Grid's Server-Side Row Model (`IServerSideGetRowsRequest`)
/// or Community Infinite Row Model (`IGetRowsParams`).
///
/// All SSRM-only fields default gracefully when omitted, so both Enterprise SSRM
/// requests and Community Infinite Row Model payloads deserialize cleanly.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetRowsRequest {
    /// First row index (inclusive) of the requested block.
    #[serde(default)]
    pub(crate) start_row: Option<usize>,

    /// Last row index (exclusive) of the requested block.
    #[serde(default)]
    pub(crate) end_row: Option<usize>,

    /// Columns currently grouped in order from outermost to innermost.
    #[serde(default)]
    pub(crate) row_group_cols: Vec<ColumnVO>,

    /// Columns with aggregation functions applied when grouping.
    #[serde(default)]
    pub(crate) value_cols: Vec<ColumnVO>,

    /// Columns configured for pivoting. Ignored unless `pivot_mode` is `true`.
    #[serde(default)]
    pub(crate) pivot_cols: Vec<ColumnVO>,

    /// Whether pivot mode is active.
    #[serde(default)]
    pub(crate) pivot_mode: bool,

    /// Keys identifying the currently expanded row group path.
    #[serde(default)]
    pub(crate) group_keys: Vec<GroupKey>,

    /// Column filters keyed by AG Grid `colId`.
    #[serde(default)]
    pub(crate) filter_model: Option<FilterModel>,

    /// Sort specification applied in order.
    #[serde(default)]
    pub(crate) sort_model: Vec<SortModelItem>,

    /// Whether AG Grid requested a grand total row (`IServerSideGetRowsParams.needsGrandTotal`).
    #[serde(default)]
    pub(crate) needs_grand_total: bool,
}

impl GetRowsRequest {
    /// Returns the first row index (inclusive) of the requested block, if specified.
    pub fn start_row(&self) -> Option<usize> {
        self.start_row
    }

    /// Returns the last row index (exclusive) of the requested block, if specified.
    pub fn end_row(&self) -> Option<usize> {
        self.end_row
    }

    /// Returns the column filter model sent by AG Grid, if any.
    pub fn filter_model(&self) -> Option<&FilterModel> {
        self.filter_model.as_ref()
    }

    /// Returns whether a grand total row was requested on this request.
    pub fn needs_grand_total(&self) -> bool {
        self.needs_grand_total
    }

    /// Sets whether a grand total row should be computed for this request.
    ///
    /// Useful when an HTTP endpoint accepts `needsGrandTotal` as a query parameter alongside
    /// the JSON `IServerSideGetRowsRequest` body.
    pub fn with_needs_grand_total(mut self, needs_grand_total: bool) -> Self {
        self.needs_grand_total = needs_grand_total;
        self
    }
}

/// Column value object (`ColumnVO`) used in `rowGroupCols`, `valueCols`, and `pivotCols`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ColumnVO {
    /// AG Grid column identifier.
    pub(crate) id: String,

    /// Display name shown in the grid header.
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) display_name: Option<String>,

    /// Underlying data field name, if different from `id`.
    #[serde(default)]
    pub(crate) field: Option<String>,

    /// Aggregation function name (e.g., `"sum"`, `"avg"`, `"min"`, `"max"`, `"count"`, `"first"`, `"last"`).
    #[serde(default)]
    pub(crate) agg_func: Option<String>,
}

impl ColumnVO {
    /// Returns the underlying column name (`field` if set, otherwise `id`).
    pub(crate) fn col_name(&self) -> &str {
        self.field.as_deref().unwrap_or(&self.id)
    }
}

/// A single entry in `GetRowsRequest::group_keys`.
///
/// AG Grid typically sends string keys, though custom grids may send numbers,
/// booleans, or `null` for null group buckets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum GroupKey {
    /// Null group key (represents a `NULL` group bucket).
    Null,
    /// Boolean group key.
    Bool(bool),
    /// Signed integer group key.
    Int(i64),
    /// Floating-point group key.
    Float(f64),
    /// String group key (standard AG Grid wire format).
    String(String),
}

impl From<&str> for GroupKey {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<String> for GroupKey {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<i64> for GroupKey {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<f64> for GroupKey {
    fn from(value: f64) -> Self {
        Self::Float(value)
    }
}

impl From<bool> for GroupKey {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

/// A single sort clause in `GetRowsRequest::sort_model`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SortModelItem {
    /// AG Grid column identifier to sort by.
    pub(crate) col_id: String,

    /// Sort direction (`"asc"` or `"desc"`).
    pub(crate) sort: SortDirection,

    /// Optional sort type metadata (e.g., `"absolute"`).
    #[serde(rename = "type", default)]
    #[allow(dead_code)]
    pub(crate) sort_type: Option<String>,
}

/// Sort direction for a [`SortModelItem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum SortDirection {
    /// Ascending order.
    Asc,
    /// Descending order.
    Desc,
}

/// Logical combinator for combined column filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum LogicalOperator {
    /// Both / all conditions must match.
    And,
    /// At least one condition must match.
    Or,
}

/// A filter model for a single column in `GetRowsRequest::filter_model`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum ColumnFilter {
    /// Combined filter with `operator` (`AND` / `OR`) and `conditions` (or legacy `condition1`/`condition2`).
    Combined(CombinedColumnFilter),
    /// AG Grid Multi filter (`filterType: "multi"`, `filterModels: [...]`).
    Multi(MultiColumnFilter),
    /// AG Grid Set filter (`filterType: "set"`, `values: [...]`).
    Set(SetColumnFilter),
    /// A single simple column filter (`text`, `number`, `bigint`, `date`, `boolean`).
    Simple(SimpleColumnFilter),
}

/// Combined filter joining multiple [`SimpleColumnFilter`] conditions with `AND` or `OR`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CombinedColumnFilter {
    /// Filter type string (e.g., `"text"`, `"number"`, `"date"`).
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) filter_type: Option<String>,

    /// Logical operator combining conditions (`AND` or `OR`).
    pub(crate) operator: LogicalOperator,

    /// Conditions to combine (AG Grid v30+ format).
    #[serde(default)]
    pub(crate) conditions: Vec<SimpleColumnFilter>,
}

/// AG Grid Multi filter wrapping multiple sub-filters for the same column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MultiColumnFilter {
    /// Sub-filter models; `None` entries represent inactive child filters.
    #[serde(default)]
    pub(crate) filter_models: Option<Vec<Option<ColumnFilter>>>,
}

/// AG Grid Set filter matching a discrete list of allowed values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SetColumnFilter {
    /// Allowed values (`None` represents SQL `NULL`).
    pub(crate) values: Vec<Option<String>>,
}

/// A single condition filter for text, numeric, date, or boolean columns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "filterType", rename_all = "camelCase")]
pub(crate) enum SimpleColumnFilter {
    /// Text filter (`filterType: "text"`).
    Text(TextFilterModel),
    /// Number filter (`filterType: "number"`).
    Number(NumberFilterModel),
    /// BigInt filter (`filterType: "bigint"`).
    #[serde(rename = "bigint")]
    BigInt(BigIntFilterModel),
    /// Date filter (`filterType: "date"`).
    Date(DateFilterModel),
    /// Boolean filter (`filterType: "boolean"`).
    Boolean(BooleanFilterModel),
}

/// AG Grid text filter condition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TextFilterModel {
    /// Comparison operator (`equals`, `notEqual`, `contains`, `notContains`,
    /// `startsWith`, `endsWith`, `blank`, `notBlank`, `empty`).
    #[serde(rename = "type")]
    pub(crate) filter_op: TextFilterOp,

    /// Primary operand string.
    #[serde(default)]
    pub(crate) filter: Option<String>,

    /// Secondary operand string (unused by standard text ops, retained for compatibility).
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) filter_to: Option<String>,
}

/// Operators supported by [`TextFilterModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum TextFilterOp {
    Equals,
    NotEqual,
    Contains,
    NotContains,
    StartsWith,
    EndsWith,
    Blank,
    NotBlank,
    Empty,
}

/// AG Grid number filter condition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NumberFilterModel {
    /// Comparison operator.
    #[serde(rename = "type")]
    pub(crate) filter_op: NumberFilterOp,

    /// Primary numeric operand.
    #[serde(default)]
    pub(crate) filter: Option<f64>,

    /// Upper bound operand for `inRange`.
    #[serde(default)]
    pub(crate) filter_to: Option<f64>,
}

/// AG Grid bigint filter condition (values serialized as strings or integers on the wire).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BigIntFilterModel {
    /// Comparison operator.
    #[serde(rename = "type")]
    pub(crate) filter_op: NumberFilterOp,

    /// Primary integer operand.
    #[serde(default, deserialize_with = "deserialize_opt_i64_or_string")]
    pub(crate) filter: Option<i64>,

    /// Upper bound integer operand for `inRange`.
    #[serde(default, deserialize_with = "deserialize_opt_i64_or_string")]
    pub(crate) filter_to: Option<i64>,
}

/// Operators supported by [`NumberFilterModel`] and [`BigIntFilterModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum NumberFilterOp {
    Equals,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    InRange,
    Blank,
    NotBlank,
    Empty,
}

/// AG Grid date filter condition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DateFilterModel {
    /// Comparison operator.
    #[serde(rename = "type")]
    pub(crate) filter_op: DateFilterOp,

    /// Primary date string (typically `"YYYY-MM-DD HH:mm:ss"` or `"YYYY-MM-DD"`).
    #[serde(default)]
    pub(crate) date_from: Option<String>,

    /// Upper bound date string for `inRange`.
    #[serde(default)]
    pub(crate) date_to: Option<String>,
}

/// Operators supported by [`DateFilterModel`], including all 22 built-in relative date presets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum DateFilterOp {
    Equals,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    InRange,
    Blank,
    NotBlank,
    Empty,
    // Named & relative date presets
    Today,
    Yesterday,
    Tomorrow,
    ThisWeek,
    LastWeek,
    NextWeek,
    ThisMonth,
    LastMonth,
    NextMonth,
    ThisQuarter,
    LastQuarter,
    NextQuarter,
    ThisYear,
    LastYear,
    NextYear,
    YearToDate,
    Last7Days,
    Last30Days,
    Last90Days,
    Last6Months,
    Last12Months,
    Last24Months,
}

/// A node in AG Grid Enterprise's Advanced Filter tree (`AdvancedFilterModel`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "filterType", rename_all = "camelCase")]
pub(crate) enum AdvancedFilterNode {
    /// Logical `AND` / `OR` join node combining child filter nodes.
    Join(JoinAdvancedFilter),
    /// Text column advanced filter (`filterType: "text"`).
    Text(TextAdvancedFilter),
    /// Object column advanced filter (`filterType: "object"`), evaluated with text operators.
    Object(TextAdvancedFilter),
    /// Number column advanced filter (`filterType: "number"`).
    Number(NumberAdvancedFilter),
    /// BigInt column advanced filter (`filterType: "bigint"`).
    #[serde(rename = "bigint")]
    BigInt(BigIntAdvancedFilter),
    /// Date column advanced filter (`filterType: "date"`).
    Date(DateAdvancedFilter),
    /// Date string column advanced filter (`filterType: "dateString"`).
    DateString(DateAdvancedFilter),
    /// Date-time column advanced filter (`filterType: "dateTime"`).
    DateTime(DateAdvancedFilter),
    /// Date-time string column advanced filter (`filterType: "dateTimeString"`).
    DateTimeString(DateAdvancedFilter),
    /// Boolean column advanced filter (`filterType: "boolean"`).
    Boolean(BooleanAdvancedFilter),
    /// Set column advanced filter (`filterType: "set"`).
    Set(SetAdvancedFilter),
}

/// Join node in an [`AdvancedFilterNode`] tree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct JoinAdvancedFilter {
    /// Logical combinator (`"AND"` or `"OR"`).
    #[serde(rename = "type")]
    pub(crate) join_type: LogicalOperator,
    /// Child filter nodes.
    #[serde(default)]
    pub(crate) conditions: Vec<AdvancedFilterNode>,
}

/// Text / Object column node in an [`AdvancedFilterNode`] tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TextAdvancedFilter {
    /// Target AG Grid column identifier.
    pub(crate) col_id: String,
    /// Comparison operator.
    #[serde(rename = "type")]
    pub(crate) filter_op: TextFilterOp,
    /// Operand string (required for non-blank operators).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) filter: Option<String>,
}

/// Number column node in an [`AdvancedFilterNode`] tree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NumberAdvancedFilter {
    /// Target AG Grid column identifier.
    pub(crate) col_id: String,
    /// Comparison operator.
    #[serde(rename = "type")]
    pub(crate) filter_op: NumberFilterOp,
    /// Numeric operand (required for non-blank operators).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) filter: Option<f64>,
}

/// BigInt column node in an [`AdvancedFilterNode`] tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BigIntAdvancedFilter {
    /// Target AG Grid column identifier.
    pub(crate) col_id: String,
    /// Comparison operator.
    #[serde(rename = "type")]
    pub(crate) filter_op: NumberFilterOp,
    /// Integer operand parsed from either a JSON string or number.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_i64_or_string"
    )]
    pub(crate) filter: Option<i64>,
}

/// Date / DateString / DateTime / DateTimeString column node in an [`AdvancedFilterNode`] tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DateAdvancedFilter {
    /// Target AG Grid column identifier.
    pub(crate) col_id: String,
    /// Comparison operator (including relative date presets).
    #[serde(rename = "type")]
    pub(crate) filter_op: DateFilterOp,
    /// Primary date/dateTime operand (`"filter"` in AG Grid Advanced Filter, with `"dateFrom"` alias).
    #[serde(default, alias = "dateFrom", skip_serializing_if = "Option::is_none")]
    pub(crate) filter: Option<String>,
    /// Optional upper bound for `inRange` if provided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) date_to: Option<String>,
}

/// Boolean column node in an [`AdvancedFilterNode`] tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BooleanAdvancedFilter {
    /// Target AG Grid column identifier.
    pub(crate) col_id: String,
    /// Comparison operator (`"true"`, `"false"`, `"blank"`, `"notBlank"`).
    #[serde(rename = "type")]
    pub(crate) filter_op: BooleanFilterOp,
}

/// Set column node in an [`AdvancedFilterNode`] tree (`isAnyOf` / `isNoneOf`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SetAdvancedFilter {
    /// Target AG Grid column identifier.
    pub(crate) col_id: String,
    /// Set operator (`"isAnyOf"` or `"isNoneOf"`).
    #[serde(rename = "type")]
    pub(crate) filter_op: SetAdvancedFilterOp,
    /// Discrete values to match or exclude (`None` represents SQL `NULL`).
    #[serde(default)]
    pub(crate) values: Vec<Option<String>>,
}

/// Operators supported by [`SetAdvancedFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SetAdvancedFilterOp {
    IsAnyOf,
    IsNoneOf,
}

/// AG Grid boolean filter condition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BooleanFilterModel {
    /// Comparison operator (`equals`, `true`, `false`, `blank`, `notBlank`).
    #[serde(rename = "type", default)]
    pub(crate) filter_op: Option<BooleanFilterOp>,

    /// Boolean operand (used when `type` is `"equals"` or omitted).
    #[serde(default)]
    pub(crate) filter: Option<bool>,
}

/// Operators supported by [`BooleanFilterModel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum BooleanFilterOp {
    Equals,
    NotEqual,
    True,
    False,
    Blank,
    NotBlank,
    Empty,
}

impl<'de> Deserialize<'de> for ColumnFilter {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        parse_column_filter(value).map_err(serde::de::Error::custom)
    }
}

fn parse_column_filter(value: Value) -> std::result::Result<ColumnFilter, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "column filter must be a JSON object".to_owned())?;

    let filter_type = obj.get("filterType").and_then(Value::as_str);

    // 1. Multi filter
    if filter_type == Some("multi") || obj.contains_key("filterModels") {
        let multi: MultiColumnFilter = serde_json::from_value(Value::Object(obj.clone()))
            .map_err(|e| format!("invalid multi filter: {e}"))?;
        return Ok(ColumnFilter::Multi(multi));
    }

    // 2. Combined filter (AG Grid v30+ `conditions` or legacy `condition1`/`condition2`)
    if obj.contains_key("operator") {
        let operator: LogicalOperator = serde_json::from_value(
            obj.get("operator")
                .cloned()
                .ok_or_else(|| "missing operator in combined filter".to_owned())?,
        )
        .map_err(|e| format!("invalid combined filter operator: {e}"))?;

        let parent_type = filter_type.map(ToOwned::to_owned);
        let mut conditions = Vec::new();

        if let Some(conds_val) = obj.get("conditions") {
            let arr = conds_val
                .as_array()
                .ok_or_else(|| "combined filter `conditions` must be an array".to_owned())?;
            for cond in arr {
                conditions.push(parse_simple_condition(
                    cond.clone(),
                    parent_type.as_deref(),
                )?);
            }
        } else {
            for key in ["condition1", "condition2"] {
                if let Some(cond) = obj.get(key)
                    && !cond.is_null()
                {
                    conditions.push(parse_simple_condition(
                        cond.clone(),
                        parent_type.as_deref(),
                    )?);
                }
            }
        }

        return Ok(ColumnFilter::Combined(CombinedColumnFilter {
            filter_type: parent_type,
            operator,
            conditions,
        }));
    }

    // 3. Set filter
    if filter_type == Some("set") || obj.contains_key("values") {
        let set_filter: SetColumnFilter = serde_json::from_value(Value::Object(obj.clone()))
            .map_err(|e| format!("invalid set filter: {e}"))?;
        return Ok(ColumnFilter::Set(set_filter));
    }

    // 4. Simple filter
    let simple = parse_simple_condition(Value::Object(obj.clone()), None)?;
    Ok(ColumnFilter::Simple(simple))
}

fn parse_simple_condition(
    mut value: Value,
    inherited_filter_type: Option<&str>,
) -> std::result::Result<SimpleColumnFilter, String> {
    if let Some(obj) = value.as_object_mut()
        && !obj.contains_key("filterType")
        && let Some(ft) = inherited_filter_type
    {
        obj.insert("filterType".to_owned(), Value::String(ft.to_owned()));
    }
    serde_json::from_value(value).map_err(|e| format!("invalid simple filter: {e}"))
}

fn deserialize_opt_i64_or_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt = Option::<Value>::deserialize(deserializer)?;
    match opt {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| serde::de::Error::custom(format!("expected i64, got {n}")))
            .map(Some),
        Some(Value::String(s)) => s
            .trim()
            .parse::<i64>()
            .map(Some)
            .map_err(|e| serde::de::Error::custom(format!("invalid bigint string `{s}`: {e}"))),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected integer or string for bigint filter, got {other}"
        ))),
    }
}

/// Response payload matching AG Grid's SSRM `LoadSuccessParams`.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetRowsResponse {
    /// Rows for the requested block, each serialized as a JSON object.
    pub row_data: Vec<Map<String, Value>>,

    /// Total row count available at the current filter & group level.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<usize>,

    /// Generated secondary pivot column keys (`<pivot1>_<pivot2>_<valueColId>`) when pivoting is active.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pivot_result_fields: Option<Vec<String>>,

    /// Optional aggregated grand total footer/header row data (`LoadSuccessParams.grandTotalData`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grand_total_data: Option<Map<String, Value>>,
}

/// Response payload matching AG Grid Community Infinite Row Model's `successCallback(rowsThisBlock, lastRow)`.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InfiniteRowsResponse {
    /// Rows for the requested block.
    pub rows_this_block: Vec<Map<String, Value>>,

    /// Total row count (`lastRow`), or `None` if unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_row: Option<usize>,
}

impl GetRowsResponse {
    /// Converts this SSRM response into an [`InfiniteRowsResponse`] for AG Grid Community's
    /// Infinite Row Model (`{ rowsThisBlock, lastRow }`).
    pub fn into_infinite_rows(self) -> InfiniteRowsResponse {
        InfiniteRowsResponse {
            rows_this_block: self.row_data,
            last_row: self.row_count,
        }
    }
}
