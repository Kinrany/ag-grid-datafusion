//! Query planning, execution, and Arrow-to-JSON serialization for AG Grid SSRM requests.

use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;
use arrow_json::WriterBuilder;
use datafusion::functions_aggregate::expr_fn::{
    avg, count, first_value, last_value, max, min, sum,
};
use datafusion::logical_expr::SortExpr;
use datafusion::prelude::{DataFrame, Expr};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::filter::{
    compile_filter_model, compile_group_key_filter, lookup_column_type, resolve_col_name,
    unqualified_col,
};
use crate::types::{ColumnFilter, ColumnVO, GetRowsRequest, GetRowsResponse, SortDirection};

/// AG Grid's synthetic Auto Group Column identifier.
const AG_GRID_AUTO_COLUMN: &str = "ag-Grid-AutoColumn";

/// Configuration options controlling how AG Grid SSRM requests are planned and serialized.
#[derive(Debug, Clone)]
pub struct Options {
    /// Whether text filters match case-insensitively (default: `true`, matching AG Grid's default).
    pub case_insensitive_text_filter: bool,

    /// Whether `NULL` values sort before non-null values for ascending sorts (default: `false`).
    pub nulls_first_asc: bool,

    /// Whether `NULL` values sort before non-null values for descending sorts (default: `false`).
    pub nulls_first_desc: bool,

    /// Optional fallback block size when `end_row` is omitted on a request.
    pub default_block_size: Option<usize>,

    /// Whether to include explicit `null` properties in serialized row objects (default: `true`).
    pub explicit_nulls: bool,

    /// Optional mapping from AG Grid `colId` values to underlying DataFusion column names.
    pub column_aliases: HashMap<String, String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            case_insensitive_text_filter: true,
            nulls_first_asc: false,
            nulls_first_desc: false,
            default_block_size: None,
            explicit_nulls: true,
            column_aliases: HashMap::new(),
        }
    }
}

impl Options {
    /// Creates options with AG Grid-compatible defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets whether text filters are case-insensitive.
    pub fn with_case_insensitive_text_filter(mut self, enabled: bool) -> Self {
        self.case_insensitive_text_filter = enabled;
        self
    }

    /// Sets whether `NULL`s appear first in ascending sorts.
    pub fn with_nulls_first_asc(mut self, nulls_first: bool) -> Self {
        self.nulls_first_asc = nulls_first;
        self
    }

    /// Sets whether `NULL`s appear first in descending sorts.
    pub fn with_nulls_first_desc(mut self, nulls_first: bool) -> Self {
        self.nulls_first_desc = nulls_first;
        self
    }

    /// Sets a default block size used when `end_row` is omitted.
    pub fn with_default_block_size(mut self, block_size: Option<usize>) -> Self {
        self.default_block_size = block_size;
        self
    }

    /// Sets whether JSON row objects explicitly include `null` values for null cells.
    pub fn with_explicit_nulls(mut self, explicit_nulls: bool) -> Self {
        self.explicit_nulls = explicit_nulls;
        self
    }

    /// Registers a mapping from an AG Grid `colId` to an underlying column name (`field`).
    pub fn with_column_alias(
        mut self,
        col_id: impl Into<String>,
        field: impl Into<String>,
    ) -> Self {
        self.column_aliases.insert(col_id.into(), field.into());
        self
    }
}

/// Planned DataFusion queries for a single AG Grid SSRM request.
///
/// Exposes both the paginated [`rows_df`](Self::rows_df) and the unpaginated
/// [`count_df`](Self::count_df) before execution so callers can inspect logical plans,
/// attach custom projections, or execute them with custom strategies.
#[derive(Debug, Clone)]
pub struct PlannedQuery {
    /// DataFrame producing the requested page of rows (after filter, group/agg, sort, and limit).
    pub rows_df: DataFrame,

    /// DataFrame producing the full set of rows at the current filter & group level (before limit),
    /// used to compute `rowCount`.
    pub count_df: DataFrame,

    /// Whether this request is returning grouped/aggregated rows rather than leaf rows.
    pub is_grouping: bool,
}

impl PlannedQuery {
    /// Executes both [`rows_df`](Self::rows_df) and [`count_df`](Self::count_df) and serializes
    /// the result into a [`GetRowsResponse`].
    pub async fn execute(self, options: &Options) -> Result<GetRowsResponse> {
        let total_rows = self.count_df.count().await?;
        let batches = self.rows_df.collect().await?;
        let row_data = record_batches_to_json_rows(&batches, options.explicit_nulls)?;

        Ok(GetRowsResponse {
            row_data,
            row_count: Some(total_rows),
        })
    }
}

/// Plans an AG Grid SSRM request against `df` using `options`, returning a [`PlannedQuery`].
pub fn plan_get_rows(
    mut df: DataFrame,
    request: &GetRowsRequest,
    options: &Options,
) -> Result<PlannedQuery> {
    if request.pivot_mode && !request.pivot_cols.is_empty() {
        return Err(Error::UnsupportedFeature(
            "pivot mode is not yet supported".to_owned(),
        ));
    }

    if request.group_keys.len() > request.row_group_cols.len() {
        return Err(Error::InvalidGroupKeys {
            group_keys_len: request.group_keys.len(),
            row_group_cols_len: request.row_group_cols.len(),
        });
    }

    if let (Some(start), Some(end)) = (request.start_row, request.end_row)
        && end < start
    {
        return Err(Error::InvalidRowRange {
            start_row: request.start_row,
            end_row: request.end_row,
        });
    }

    // Build colId -> field mapping from options and request ColumnVOs.
    let mut col_id_map: HashMap<&str, &str> = HashMap::new();
    for (col_id, field) in &options.column_aliases {
        col_id_map.insert(col_id.as_str(), field.as_str());
    }
    for vo in request
        .row_group_cols
        .iter()
        .chain(&request.value_cols)
        .chain(&request.pivot_cols)
    {
        if vo.id != vo.col_name() {
            col_id_map.insert(vo.id.as_str(), vo.col_name());
        }
    }

    // 1. Apply filterModel on base rows.
    if let Some(filter_model) = &request.filter_model
        && !filter_model.is_empty()
    {
        let schema = df.schema().clone();
        if let Some(predicate) = compile_filter_model(
            filter_model,
            &schema,
            options.case_insensitive_text_filter,
            &col_id_map,
        )? {
            df = df.filter(predicate)?;
        }
    }

    // 2. Apply groupKeys drill-down filters.
    if !request.group_keys.is_empty() {
        let schema = df.schema().clone();
        let mut group_preds = Vec::with_capacity(request.group_keys.len());
        for (idx, key) in request.group_keys.iter().enumerate() {
            let group_col = request.row_group_cols[idx].col_name();
            group_preds.push(compile_group_key_filter(group_col, key, &schema)?);
        }
        if let Some(pred) = group_preds.into_iter().reduce(Expr::and) {
            df = df.filter(pred)?;
        }
    }

    // 3. Apply grouping & aggregation if not yet at leaf level.
    let is_grouping = request.group_keys.len() < request.row_group_cols.len();
    let active_group_col = if is_grouping {
        let group_vo = &request.row_group_cols[request.group_keys.len()];
        let group_col_name = group_vo.col_name().to_owned();
        let schema = df.schema().clone();
        let _ = lookup_column_type(&schema, &group_col_name)?;

        let mut aggr_exprs = Vec::with_capacity(request.value_cols.len());
        let mut seen_aliases = HashSet::new();
        seen_aliases.insert(group_col_name.clone());

        for val_col in &request.value_cols {
            let col_name = val_col.col_name();
            // Validate column exists in source schema.
            let _ = lookup_column_type(&schema, col_name)?;
            // Avoid duplicate column names in Arrow output if a valueCol matches the active groupCol
            // or appears twice.
            if !seen_aliases.insert(col_name.to_owned()) {
                continue;
            }
            aggr_exprs.push(build_agg_expr(val_col)?);
        }

        df = df.aggregate(vec![unqualified_col(&group_col_name)], aggr_exprs)?;
        Some(group_col_name)
    } else {
        None
    };

    // Snapshot for rowCount before applying sorting and pagination.
    let count_df = df.clone();

    // 4. Apply sortModel.
    if !request.sort_model.is_empty() {
        let schema = df.schema().clone();
        let mut sort_exprs = Vec::with_capacity(request.sort_model.len());
        for item in &request.sort_model {
            let resolved_col = if item.col_id == AG_GRID_AUTO_COLUMN {
                match &active_group_col {
                    Some(col) => col.as_str(),
                    // At leaf level, ag-Grid-AutoColumn does not correspond to a data column.
                    None => continue,
                }
            } else {
                resolve_col_name(item.col_id.as_str(), &schema, &col_id_map)
            };

            if schema.field_with_unqualified_name(resolved_col).is_err() {
                if is_grouping {
                    // When grouping, AG Grid may retain sort state on non-aggregated columns.
                    continue;
                }
                return Err(Error::UnknownColumn(resolved_col.to_owned()));
            }

            let asc = matches!(item.sort, SortDirection::Asc);
            let nulls_first = if asc {
                options.nulls_first_asc
            } else {
                options.nulls_first_desc
            };
            sort_exprs.push(SortExpr::new(
                unqualified_col(resolved_col),
                asc,
                nulls_first,
            ));
        }

        if !sort_exprs.is_empty() {
            df = df.sort(sort_exprs)?;
        }
    }

    // 5. Apply pagination (startRow / endRow).
    let skip = request.start_row.unwrap_or(0);
    let fetch = match request.end_row {
        Some(end) => Some(end - skip),
        None => options.default_block_size,
    };

    if skip > 0 || fetch.is_some() {
        df = df.limit(skip, fetch)?;
    }

    Ok(PlannedQuery {
        rows_df: df,
        count_df,
        is_grouping,
    })
}

/// Executes an AG Grid SSRM request against `df` with default [`Options`].
pub async fn get_rows(df: DataFrame, request: &GetRowsRequest) -> Result<GetRowsResponse> {
    get_rows_with_options(df, request, &Options::default()).await
}

/// Executes an AG Grid SSRM request against `df` with explicit [`Options`].
pub async fn get_rows_with_options(
    df: DataFrame,
    request: &GetRowsRequest,
    options: &Options,
) -> Result<GetRowsResponse> {
    let planned = plan_get_rows(df, request, options)?;
    planned.execute(options).await
}

/// Returns sorted distinct values for `col_id`, optionally filtered by `filter_model`,
/// using default [`Options`].
///
/// Useful for asynchronously populating AG Grid Set Filter value lists.
pub async fn distinct_values(
    df: DataFrame,
    col_id: &str,
    filter_model: Option<&HashMap<String, ColumnFilter>>,
) -> Result<Vec<Value>> {
    distinct_values_with_options(df, col_id, filter_model, &Options::default()).await
}

/// Returns sorted distinct values for `col_id`, optionally filtered by `filter_model`,
/// using explicit [`Options`].
pub async fn distinct_values_with_options(
    mut df: DataFrame,
    col_id: &str,
    filter_model: Option<&HashMap<String, ColumnFilter>>,
    options: &Options,
) -> Result<Vec<Value>> {
    let mut col_id_map: HashMap<&str, &str> = HashMap::new();
    for (col_id, field) in &options.column_aliases {
        col_id_map.insert(col_id.as_str(), field.as_str());
    }

    let schema = df.schema().clone();
    let resolved_col = resolve_col_name(col_id, &schema, &col_id_map).to_owned();
    let _ = lookup_column_type(&schema, &resolved_col)?;

    if let Some(filters) = filter_model
        && !filters.is_empty()
        && let Some(predicate) = compile_filter_model(
            filters,
            &schema,
            options.case_insensitive_text_filter,
            &col_id_map,
        )?
    {
        df = df.filter(predicate)?;
    }

    let col_expr = unqualified_col(&resolved_col);
    let distinct_df = df
        .select(vec![col_expr.clone()])?
        .distinct()?
        .sort(vec![SortExpr::new(col_expr, true, options.nulls_first_asc)])?;

    let batches = distinct_df.collect().await?;
    let rows = record_batches_to_json_rows(&batches, true)?;
    let values = rows
        .into_iter()
        .map(|mut map| map.remove(&resolved_col).unwrap_or(Value::Null))
        .collect();
    Ok(values)
}

fn build_agg_expr(val_col: &ColumnVO) -> Result<Expr> {
    let col_name = val_col.col_name();
    let col_expr = unqualified_col(col_name);
    let func_name = val_col
        .agg_func
        .as_deref()
        .unwrap_or("sum")
        .trim()
        .to_ascii_lowercase();

    let agg = match func_name.as_str() {
        "sum" => sum(col_expr),
        "avg" | "mean" => avg(col_expr),
        "min" => min(col_expr),
        "max" => max(col_expr),
        "count" => count(col_expr),
        "first" => first_value(col_expr, vec![]),
        "last" => last_value(col_expr, vec![]),
        other => return Err(Error::UnsupportedAggFunc(other.to_owned())),
    };

    Ok(agg.alias(col_name))
}

/// Serializes Arrow [`RecordBatch`] slices into JSON row objects using `arrow-json`.
pub(crate) fn record_batches_to_json_rows(
    batches: &[RecordBatch],
    explicit_nulls: bool,
) -> Result<Vec<Map<String, Value>>> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if total_rows == 0 {
        return Ok(Vec::new());
    }

    let mut buf = Vec::new();
    {
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(explicit_nulls)
            .build::<_, arrow_json::writer::JsonArray>(&mut buf);
        let batch_refs: Vec<&RecordBatch> = batches.iter().collect();
        writer.write_batches(&batch_refs)?;
        writer.finish()?;
    }

    let rows: Vec<Map<String, Value>> = serde_json::from_slice(&buf)?;
    Ok(rows)
}
