//! Structured AG Grid row IDs and server-side row selection resolution.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

use arrow_schema::DataType;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::prelude::{DataFrame, Expr, cast, lit};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::filter::{
    compile_filter_model, lookup_column_type, parse_string_to_col_expr, resolve_col_name,
    unqualified_col,
};
use crate::query::{Options, project_unique_exprs};
use crate::types::FilterModel;

/// Synthetic row ID marker for a single root-level pivot/aggregation summary row.
pub(crate) const PIVOT_ROOT_ROW_ID: &str = "__pivot_root__";

const GRAND_TOTAL_ID: &str = "ROOT_NODE_ID";
const GRAND_TOTAL_FOOTER_ID: &str = "rowGroupFooter_ROOT_NODE_ID";

/// Structured representation of an AG Grid row ID produced by [`Options::with_row_id_field`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowId {
    /// Leaf row identifier encoded as `"l:[...]"`, containing a non-empty array of JSON scalars.
    Leaf(Vec<Value>),
    /// Group row identifier encoded as `"g:[...]"`, containing a non-empty array of JSON scalars.
    Group(Vec<Value>),
    /// Positional fallback leaf row identifier encoded as `"r:<index>"`.
    Offset(usize),
    /// Single root-level pivot/aggregation summary row encoded as `"g:[\"__pivot_root__\"]"`.
    PivotRoot,
    /// AG Grid grand total row (`"ROOT_NODE_ID"` or `"rowGroupFooter_ROOT_NODE_ID"`).
    GrandTotal,
}

impl RowId {
    /// Parses a canonical row ID string into a [`RowId`].
    pub fn parse(s: &str) -> Result<Self> {
        if s == GRAND_TOTAL_ID || s == GRAND_TOTAL_FOOTER_ID {
            return Ok(Self::GrandTotal);
        }

        if let Some(rest) = s.strip_prefix("l:") {
            let values = parse_scalar_array(rest, "l:")?;
            return Ok(Self::Leaf(values));
        }

        if let Some(rest) = s.strip_prefix("g:") {
            let values = parse_scalar_array(rest, "g:")?;
            if values.len() == 1 && values[0].as_str() == Some(PIVOT_ROOT_ROW_ID) {
                return Ok(Self::PivotRoot);
            }
            return Ok(Self::Group(values));
        }

        if let Some(rest) = s.strip_prefix("r:") {
            if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::InvalidRowId(format!(
                    "offset row ID `{s}` must contain only ASCII digits after `r:`"
                )));
            }
            if rest.len() > 1 && rest.starts_with('0') {
                return Err(Error::InvalidRowId(format!(
                    "offset row ID `{s}` must not have leading zeros"
                )));
            }
            let offset = rest
                .parse::<usize>()
                .map_err(|e| Error::InvalidRowId(format!("invalid offset row ID `{s}`: {e}")))?;
            return Ok(Self::Offset(offset));
        }

        Err(Error::InvalidRowId(format!(
            "unrecognized row ID format `{s}`"
        )))
    }

    /// Returns the leaf key values if this is a [`RowId::Leaf`].
    pub fn as_leaf(&self) -> Option<&[Value]> {
        match self {
            Self::Leaf(values) => Some(values),
            _ => None,
        }
    }

    /// Consumes this [`RowId`] and returns its leaf key values if it is [`RowId::Leaf`] with
    /// exactly `expected_len` elements.
    pub fn into_leaf_arity(self, expected_len: usize) -> Result<Vec<Value>> {
        match self {
            Self::Leaf(values) if values.len() == expected_len => Ok(values),
            Self::Leaf(values) => Err(Error::InvalidRowId(format!(
                "expected {expected_len} leaf key value(s), got {}",
                values.len()
            ))),
            other => Err(Error::InvalidRowId(format!(
                "expected a leaf row ID, got `{other}`"
            ))),
        }
    }

    /// Returns the group key values if this is a [`RowId::Group`].
    pub fn as_group(&self) -> Option<&[Value]> {
        match self {
            Self::Group(values) => Some(values),
            _ => None,
        }
    }
}

fn parse_scalar_array(raw: &str, prefix: &str) -> Result<Vec<Value>> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|e| Error::InvalidRowId(format!("invalid JSON in `{prefix}` row ID: {e}")))?;
    let arr = match value {
        Value::Array(arr) => arr,
        _ => {
            return Err(Error::InvalidRowId(format!(
                "`{prefix}` row ID must encode a JSON array"
            )));
        }
    };
    if arr.is_empty() {
        return Err(Error::InvalidRowId(format!(
            "`{prefix}` row ID array must not be empty"
        )));
    }
    for item in &arr {
        if matches!(item, Value::Array(_) | Value::Object(_)) {
            return Err(Error::InvalidRowId(format!(
                "`{prefix}` row ID elements must be JSON scalars (null, bool, number, or string)"
            )));
        }
    }
    Ok(arr)
}

impl FromStr for RowId {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

impl fmt::Display for RowId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Leaf(values) => {
                let encoded = serde_json::to_string(values).expect("JSON scalars always serialize");
                write!(f, "l:{encoded}")
            }
            Self::Group(values) => {
                let encoded = serde_json::to_string(values).expect("JSON scalars always serialize");
                write!(f, "g:{encoded}")
            }
            Self::Offset(offset) => write!(f, "r:{offset}"),
            Self::PivotRoot => write!(f, "g:[\"{PIVOT_ROOT_ROW_ID}\"]"),
            Self::GrandTotal => write!(f, "{GRAND_TOTAL_ID}"),
        }
    }
}

impl Serialize for RowId {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for RowId {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// AG Grid Server-Side Row Model selection state.
///
/// Deserializes from:
/// - `IServerSideSelectionState` (`{ selectAll, toggledNodes }`),
/// - `IServerSideGroupSelectionState` (`{ nodeId?, selectAllChildren?, toggledNodes? }`), or
/// - a plain JSON array of [`RowId`] strings (`["l:[1]", "l:[2]"]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowSelection {
    select_all: bool,
    toggled_nodes: Vec<SelectionNode>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SelectionNode {
    Id(RowId),
    Group(GroupSelection),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GroupSelection {
    #[serde(default)]
    node_id: Option<RowId>,
    #[serde(default)]
    select_all_children: Option<bool>,
    #[serde(default)]
    toggled_nodes: Vec<SelectionNode>,
}

impl<'de> Deserialize<'de> for SelectionNode {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        match value {
            Value::String(s) => RowId::parse(&s)
                .map(SelectionNode::Id)
                .map_err(serde::de::Error::custom),
            Value::Object(_) => serde_json::from_value(value)
                .map(SelectionNode::Group)
                .map_err(serde::de::Error::custom),
            other => Err(serde::de::Error::custom(format!(
                "toggledNodes entry must be a row ID string or group selection object, got {other}"
            ))),
        }
    }
}

impl<'de> Deserialize<'de> for RowSelection {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        match value {
            Value::Array(items) => {
                let mut toggled_nodes = Vec::with_capacity(items.len());
                for item in items {
                    let row_id: RowId =
                        serde_json::from_value(item).map_err(serde::de::Error::custom)?;
                    toggled_nodes.push(SelectionNode::Id(row_id));
                }
                Ok(Self {
                    select_all: false,
                    toggled_nodes,
                })
            }
            Value::Object(obj) => {
                let select_all = match obj
                    .get("selectAll")
                    .or_else(|| obj.get("selectAllChildren"))
                {
                    None | Some(Value::Null) => false,
                    Some(Value::Bool(b)) => *b,
                    Some(other) => {
                        return Err(serde::de::Error::custom(format!(
                            "selectAll must be a boolean, got {other}"
                        )));
                    }
                };
                let toggled_nodes = match obj.get("toggledNodes") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(val) => {
                        serde_json::from_value(val.clone()).map_err(serde::de::Error::custom)?
                    }
                };
                Ok(Self {
                    select_all,
                    toggled_nodes,
                })
            }
            other => Err(serde::de::Error::custom(format!(
                "selection must be an array of row IDs or a selection state object, got {other}"
            ))),
        }
    }
}

impl From<Vec<RowId>> for RowSelection {
    fn from(ids: Vec<RowId>) -> Self {
        Self {
            select_all: false,
            toggled_nodes: ids.into_iter().map(SelectionNode::Id).collect(),
        }
    }
}

/// Filters `df` to the rows identified by `ids`, resolving [`RowId::Leaf`] values against
/// `options.unique_key` followed by `options.unique_exprs`.
///
/// An empty `ids` slice returns zero rows (`df.filter(lit(false))`).
pub fn filter_by_row_ids(df: DataFrame, ids: &[RowId], options: &Options) -> Result<DataFrame> {
    if ids.is_empty() {
        return Ok(df.filter(lit(false))?);
    }

    let orig_cols: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let (df_with_keys, key_cols) = resolve_key_columns(df, options)?;
    if key_cols.is_empty() {
        return Err(Error::InvalidConfiguration(
            "filter_by_row_ids requires unique_key or unique_exprs to be configured".to_owned(),
        ));
    }

    let mut leaf_tuples = Vec::with_capacity(ids.len());
    for id in ids {
        match id {
            RowId::Leaf(vals) => {
                if vals.len() != key_cols.len() {
                    return Err(Error::InvalidRowId(format!(
                        "leaf row ID `{id}` has {} value(s), expected {}",
                        vals.len(),
                        key_cols.len()
                    )));
                }
                leaf_tuples.push(vals.as_slice());
            }
            RowId::Offset(_) | RowId::Group(_) | RowId::PivotRoot | RowId::GrandTotal => {
                return Err(Error::InvalidSelection(format!(
                    "filter_by_row_ids only accepts leaf row IDs, got `{id}`"
                )));
            }
        }
    }

    let predicate = compile_leaf_tuples_expr(&leaf_tuples, &key_cols)?;
    let mut filtered = df_with_keys.filter(predicate)?;
    if !options.unique_exprs.is_empty() {
        let select_exprs: Vec<Expr> = orig_cols.iter().map(|c| unqualified_col(c)).collect();
        filtered = filtered.select(select_exprs)?;
    }
    Ok(filtered)
}

/// Filters `df` to the rows matched by an AG Grid SSRM [`RowSelection`].
///
/// If `filter_model` is provided, it is applied before resolving the selection.
pub fn filter_by_selection<S: AsRef<str>>(
    mut df: DataFrame,
    selection: &RowSelection,
    group_cols: &[S],
    filter_model: Option<&FilterModel>,
    options: &Options,
) -> Result<DataFrame> {
    let mut col_id_map: HashMap<&str, &str> = HashMap::new();
    for (col_id, field) in &options.column_aliases {
        col_id_map.insert(col_id.as_str(), field.as_str());
    }

    if let Some(filters) = filter_model
        && !filters.is_empty()
    {
        let schema = df.schema().clone();
        if let Some(predicate) =
            compile_filter_model(&filters.0, &schema, options.filter_context(), &col_id_map)?
        {
            df = df.filter(predicate)?;
        }
    }

    let orig_cols: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let resolved_group_cols: Vec<(String, DataType)> = {
        let schema = df.schema();
        let mut cols = Vec::with_capacity(group_cols.len());
        for col_id in group_cols {
            let resolved = resolve_col_name(col_id.as_ref(), schema, &col_id_map).to_owned();
            let dt = lookup_column_type(schema, &resolved)?.clone();
            cols.push((resolved, dt));
        }
        cols
    };

    let needs_leaf_keys = selection_has_leaf(&selection.toggled_nodes);
    let (df_with_keys, key_cols) = if needs_leaf_keys {
        let (df_proj, cols) = resolve_key_columns(df, options)?;
        if cols.is_empty() {
            return Err(Error::InvalidConfiguration(
                "row selection containing leaf row IDs requires unique_key or unique_exprs to be configured".to_owned(),
            ));
        }
        (df_proj, cols)
    } else {
        (df, Vec::new())
    };

    let predicate = compile_selection_nodes(
        selection.select_all,
        &selection.toggled_nodes,
        &key_cols,
        &resolved_group_cols,
    )?;

    let mut filtered = df_with_keys.filter(predicate)?;
    if needs_leaf_keys && !options.unique_exprs.is_empty() {
        let select_exprs: Vec<Expr> = orig_cols.iter().map(|c| unqualified_col(c)).collect();
        filtered = filtered.select(select_exprs)?;
    }
    Ok(filtered)
}

fn selection_has_leaf(nodes: &[SelectionNode]) -> bool {
    nodes.iter().any(|node| match node {
        SelectionNode::Id(RowId::Leaf(_)) => true,
        SelectionNode::Id(_) => false,
        SelectionNode::Group(g) => selection_has_leaf(&g.toggled_nodes),
    })
}

fn resolve_key_columns(
    df: DataFrame,
    options: &Options,
) -> Result<(DataFrame, Vec<(String, DataType)>)> {
    let mut col_id_map: HashMap<&str, &str> = HashMap::new();
    for (col_id, field) in &options.column_aliases {
        col_id_map.insert(col_id.as_str(), field.as_str());
    }

    let base_schema = df.schema().clone();
    let mut resolved_names =
        Vec::with_capacity(options.unique_key.len() + options.unique_exprs.len());
    for key_col in &options.unique_key {
        let resolved = resolve_col_name(key_col.as_str(), &base_schema, &col_id_map).to_owned();
        let _ = lookup_column_type(&base_schema, &resolved)?;
        resolved_names.push(resolved);
    }

    let (df, temp_cols) = project_unique_exprs(df, &options.unique_exprs)?;
    resolved_names.extend(temp_cols);

    let schema: &DFSchema = df.schema();
    let mut key_cols = Vec::with_capacity(resolved_names.len());
    for name in resolved_names {
        let dt = lookup_column_type(schema, &name)?.clone();
        key_cols.push((name, dt));
    }

    Ok((df, key_cols))
}

fn compile_selection_nodes(
    parent_selected: bool,
    toggled_nodes: &[SelectionNode],
    key_cols: &[(String, DataType)],
    group_cols: &[(String, DataType)],
) -> Result<Expr> {
    let mut leaf_tuples = Vec::new();
    let mut exprs = Vec::new();

    for node in toggled_nodes {
        match node {
            SelectionNode::Id(RowId::GrandTotal) => continue,
            SelectionNode::Id(RowId::Leaf(vals)) => {
                if vals.len() != key_cols.len() {
                    return Err(Error::InvalidRowId(format!(
                        "leaf row ID has {} value(s), expected {}",
                        vals.len(),
                        key_cols.len()
                    )));
                }
                leaf_tuples.push(vals.as_slice());
            }
            SelectionNode::Id(RowId::Group(vals)) => {
                exprs.push(compile_group_tuple_expr(vals, group_cols)?);
            }
            SelectionNode::Id(other @ (RowId::Offset(_) | RowId::PivotRoot)) => {
                return Err(Error::InvalidSelection(format!(
                    "row ID `{other}` cannot be used in server-side selection resolution"
                )));
            }
            SelectionNode::Group(group_sel) => {
                let Some(ref node_id) = group_sel.node_id else {
                    return Err(Error::InvalidSelection(
                        "group selection node is missing `nodeId`".to_owned(),
                    ));
                };
                match node_id {
                    RowId::GrandTotal => {
                        let child_default =
                            group_sel.select_all_children.unwrap_or(!parent_selected);
                        let child_expr = compile_selection_nodes(
                            child_default,
                            &group_sel.toggled_nodes,
                            key_cols,
                            group_cols,
                        )?;
                        let entry = if parent_selected {
                            child_expr.is_not_true()
                        } else {
                            child_expr
                        };
                        exprs.push(entry);
                    }
                    RowId::Group(vals) => {
                        let group_pred = compile_group_tuple_expr(vals, group_cols)?;
                        let child_default =
                            group_sel.select_all_children.unwrap_or(!parent_selected);
                        let child_expr = compile_selection_nodes(
                            child_default,
                            &group_sel.toggled_nodes,
                            key_cols,
                            group_cols,
                        )?;
                        let entry = if parent_selected {
                            group_pred.and(child_expr.is_not_true())
                        } else {
                            group_pred.and(child_expr)
                        };
                        exprs.push(entry);
                    }
                    other => {
                        return Err(Error::InvalidSelection(format!(
                            "group selection `nodeId` must be a group row ID, got `{other}`"
                        )));
                    }
                }
            }
        }
    }

    if !leaf_tuples.is_empty() {
        exprs.push(compile_leaf_tuples_expr(&leaf_tuples, key_cols)?);
    }

    if parent_selected {
        match exprs.into_iter().reduce(Expr::or) {
            Some(excluded) => Ok(excluded.is_not_true()),
            None => Ok(lit(true)),
        }
    } else {
        Ok(exprs
            .into_iter()
            .reduce(Expr::or)
            .unwrap_or_else(|| lit(false)))
    }
}

fn compile_group_tuple_expr(vals: &[Value], group_cols: &[(String, DataType)]) -> Result<Expr> {
    if vals.len() > group_cols.len() {
        return Err(Error::InvalidSelection(format!(
            "group row ID has {} key segment(s), but only {} group column(s) were provided",
            vals.len(),
            group_cols.len()
        )));
    }
    let mut preds = Vec::with_capacity(vals.len());
    for (val, (col_name, data_type)) in vals.iter().zip(group_cols.iter()) {
        preds.push(json_scalar_eq_expr(col_name, data_type, val)?);
    }
    preds
        .into_iter()
        .reduce(Expr::and)
        .ok_or_else(|| Error::InvalidRowId("group row ID must not be empty".to_owned()))
}

fn compile_leaf_tuples_expr(tuples: &[&[Value]], key_cols: &[(String, DataType)]) -> Result<Expr> {
    if tuples.is_empty() {
        return Ok(lit(false));
    }

    if key_cols.len() == 1 {
        let (col_name, data_type) = &key_cols[0];
        let col_expr = unqualified_col(col_name);
        let mut include_null = false;
        let mut lits = Vec::with_capacity(tuples.len());
        for tuple in tuples {
            if tuple[0].is_null() {
                include_null = true;
            } else {
                lits.push(json_scalar_to_literal(col_name, data_type, &tuple[0])?);
            }
        }
        let in_expr = if lits.is_empty() {
            None
        } else {
            Some(col_expr.clone().in_list(lits, false))
        };
        return Ok(match (in_expr, include_null) {
            (Some(expr), true) => expr.or(col_expr.is_null()),
            (Some(expr), false) => expr,
            (None, true) => col_expr.is_null(),
            (None, false) => lit(false),
        });
    }

    let mut row_exprs = Vec::with_capacity(tuples.len());
    for tuple in tuples {
        let mut col_exprs = Vec::with_capacity(key_cols.len());
        for (val, (col_name, data_type)) in tuple.iter().zip(key_cols.iter()) {
            col_exprs.push(json_scalar_eq_expr(col_name, data_type, val)?);
        }
        if let Some(conj) = col_exprs.into_iter().reduce(Expr::and) {
            row_exprs.push(conj);
        }
    }
    Ok(row_exprs
        .into_iter()
        .reduce(Expr::or)
        .unwrap_or_else(|| lit(false)))
}

fn json_scalar_eq_expr(col_name: &str, data_type: &DataType, value: &Value) -> Result<Expr> {
    let col_expr = unqualified_col(col_name);
    if value.is_null() {
        return Ok(col_expr.is_null());
    }
    let lit_expr = json_scalar_to_literal(col_name, data_type, value)?;
    Ok(col_expr.eq(lit_expr))
}

fn json_scalar_to_literal(col_name: &str, data_type: &DataType, value: &Value) -> Result<Expr> {
    match value {
        Value::Null => Err(Error::InvalidRowId(format!(
            "unexpected null value for column `{col_name}`"
        ))),
        Value::Bool(b) => match data_type {
            DataType::Boolean => Ok(lit(*b)),
            other => Err(Error::InvalidRowId(format!(
                "boolean row ID value is incompatible with column `{col_name}` of type {other:?}"
            ))),
        },
        Value::String(s) => match data_type {
            DataType::Utf8 => Ok(lit(s.as_str())),
            DataType::LargeUtf8 => Ok(lit(ScalarValue::LargeUtf8(Some(s.clone())))),
            DataType::Utf8View => Ok(lit(ScalarValue::Utf8View(Some(s.clone())))),
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _) => parse_string_to_col_expr(col_name, s, data_type)
                .map_err(|e| {
                    Error::InvalidRowId(format!(
                        "cannot parse string `{s}` for column `{col_name}` ({data_type:?}): {e}"
                    ))
                }),
            other => Err(Error::InvalidRowId(format!(
                "string row ID value `{s}` is incompatible with column `{col_name}` of type {other:?}"
            ))),
        },
        Value::Number(n) => match data_type {
            DataType::Int8 => n
                .as_i64()
                .and_then(|v| i8::try_from(v).ok())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::Int16 => n
                .as_i64()
                .and_then(|v| i16::try_from(v).ok())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::Int32 => n
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::Int64 => n
                .as_i64()
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::UInt8 => n
                .as_u64()
                .and_then(|v| u8::try_from(v).ok())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::UInt16 => n
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::UInt32 => n
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::UInt64 => n
                .as_u64()
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::Float16 | DataType::Float32 => n
                .as_f64()
                .filter(|v| v.is_finite())
                .map(|v| cast(lit(v), data_type.clone()))
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::Float64 => n
                .as_f64()
                .filter(|v| v.is_finite())
                .map(lit)
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => n
                .as_f64()
                .filter(|v| v.is_finite())
                .map(|v| cast(lit(v), data_type.clone()))
                .ok_or_else(|| num_mismatch(col_name, value, data_type)),
            other => Err(Error::InvalidRowId(format!(
                "numeric row ID value `{value}` is incompatible with column `{col_name}` of type {other:?}"
            ))),
        },
        Value::Array(_) | Value::Object(_) => Err(Error::InvalidRowId(format!(
            "non-scalar row ID value `{value}` for column `{col_name}`"
        ))),
    }
}

fn num_mismatch(col_name: &str, value: &Value, data_type: &DataType) -> Error {
    Error::InvalidRowId(format!(
        "numeric row ID value `{value}` cannot be represented as {data_type:?} for column `{col_name}`"
    ))
}
