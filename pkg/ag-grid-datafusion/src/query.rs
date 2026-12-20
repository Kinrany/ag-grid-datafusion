//! Query planning, execution, and Arrow-to-JSON serialization for AG Grid SSRM requests.

use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;
use arrow_json::WriterBuilder;
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::expr_fn::{
    avg, count, first_value, last_value, max, min, sum,
};
use datafusion::logical_expr::expr::NullTreatment;
use datafusion::logical_expr::expr_fn::when;
use datafusion::logical_expr::{ExprFunctionExt, SortExpr};
use datafusion::prelude::{DataFrame, Expr, lit};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::filter::{
    FilterCompileContext, compile_filter_model, compile_group_key_filter, lookup_column_type,
    resolve_col_name, unqualified_col,
};
use crate::selection::RowId;
use crate::types::{
    ColumnVO, FilterModel, GetRowsRequest, GetRowsResponse, GroupKey, SortDirection, SortModelItem,
};

/// AG Grid's synthetic Auto Group Column identifier.
const AG_GRID_AUTO_COLUMN: &str = "ag-Grid-AutoColumn";

/// Default maximum number of generated secondary pivot columns.
const DEFAULT_MAX_PIVOT_COLUMNS: usize = 1_000;

/// Prefix used for temporary projected columns generated from [`Options::unique_exprs`].
pub(crate) const UNIQUE_EXPR_PREFIX: &str = "__ag_df_uid_";

/// Configuration options controlling how AG Grid SSRM requests are planned and serialized.
#[non_exhaustive]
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

    /// One or more column names (or configured `colId` aliases) that uniquely identify each leaf row.
    ///
    /// When non-empty, any key columns not already present in the request's `sortModel` are appended
    /// as ascending tie-breakers for leaf queries so pagination across partitions is deterministic.
    /// When both `unique_key` and [`unique_exprs`](Self::unique_exprs) are empty and
    /// [`row_id_field`](Self::row_id_field) is enabled, leaf queries emit positional `"r:<offset>"`
    /// fallback IDs.
    pub unique_key: Vec<String>,

    /// One or more DataFusion expressions evaluated on leaf queries to form (or extend) the unique
    /// row key used for deterministic tie-breaker sorting and [`row_id_field`](Self::row_id_field)
    /// generation.
    ///
    /// Projected as temporary columns (`__ag_df_uid_0`, `__ag_df_uid_1`, ...) and stripped from
    /// serialized `row_data`.
    pub unique_exprs: Vec<Expr>,

    /// Whether to strip named [`unique_key`](Self::unique_key) columns from serialized `row_data`
    /// after populating [`row_id_field`](Self::row_id_field) (default: `false`).
    pub hide_unique_key: bool,

    /// Optional synthetic JSON property name populated with a collision-free row identifier on every
    /// returned row (both grouped and leaf rows), suitable for AG Grid's `getRowId`.
    ///
    /// See [`with_row_id_field`](Self::with_row_id_field) for details on the generated ID format.
    pub row_id_field: Option<String>,

    /// Optional explicit reference "today" date `(year, month, day)` used to evaluate relative
    /// date preset filters (e.g., `today`, `last7Days`, `thisQuarter`).
    ///
    /// When `None` (the default), the current UTC date is used.
    pub today: Option<(i32, u32, u32)>,

    /// Whether week-based date presets (`thisWeek`, `lastWeek`, `nextWeek`) treat Monday as the
    /// first day of the week (default: `true`, matching ISO-8601 and AG Grid's default).
    ///
    /// Set to `false` for Sunday-start weeks (e.g., US locale).
    pub week_start_monday: bool,

    /// Separator used between pivot column values and value column IDs when constructing
    /// `pivotResultFields` keys (default: `"_"`, matching AG Grid's
    /// `serverSidePivotResultFieldSeparator: '_'`).
    pub pivot_separator: String,

    /// Maximum number of generated secondary pivot columns allowed before returning
    /// [`Error::TooManyPivotColumns`] (default: `Some(1_000)`).
    ///
    /// Set to `None` to disable the safety cap.
    pub max_pivot_columns: Option<usize>,

    /// Whether to compute `grand_total_data` on root-level queries (`groupKeys` empty) whenever
    /// `valueCols` is non-empty, even if `needsGrandTotal` is not set on the request
    /// (default: `false`).
    pub include_grand_total: bool,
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
            unique_key: Vec::new(),
            unique_exprs: Vec::new(),
            hide_unique_key: false,
            row_id_field: None,
            today: None,
            week_start_monday: true,
            pivot_separator: "_".to_owned(),
            max_pivot_columns: Some(DEFAULT_MAX_PIVOT_COLUMNS),
            include_grand_total: false,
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

    /// Sets one or more columns forming a unique key for leaf rows.
    ///
    /// These columns are appended as deterministic ascending sort tie-breakers for leaf queries
    /// (when not already in `sortModel`) and are used to generate leaf row IDs when
    /// [`with_row_id_field`](Self::with_row_id_field) is configured.
    pub fn with_unique_key<I, S>(mut self, cols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.unique_key = cols.into_iter().map(Into::into).collect();
        self
    }

    /// Convenience shorthand for [`with_unique_key`](Self::with_unique_key) with a single ID column.
    pub fn with_id_column(self, col: impl Into<String>) -> Self {
        self.with_unique_key([col])
    }

    /// Sets one or more computed DataFusion expressions appended after [`unique_key`](Self::unique_key)
    /// for deterministic leaf tie-breaker sorting and [`row_id_field`](Self::row_id_field) generation.
    ///
    /// Projected as temporary `__ag_df_uid_*` columns and stripped from serialized `row_data`.
    pub fn with_unique_exprs<I>(mut self, exprs: I) -> Self
    where
        I: IntoIterator<Item = Expr>,
    {
        self.unique_exprs = exprs.into_iter().collect();
        self
    }

    /// Convenience shorthand for [`with_unique_exprs`](Self::with_unique_exprs) with a single
    /// computed ID expression.
    pub fn with_id_expr(self, expr: Expr) -> Self {
        self.with_unique_exprs([expr])
    }

    /// Sets whether to omit named [`unique_key`](Self::unique_key) columns from serialized
    /// `row_data` after populating [`row_id_field`](Self::row_id_field).
    pub fn with_hide_unique_key(mut self, hide: bool) -> Self {
        self.hide_unique_key = hide;
        self
    }

    /// Populates each returned JSON row object with a collision-free synthetic row ID under `field`,
    /// intended for AG Grid's `getRowId: (params) => params.data.<field>`.
    ///
    /// Generated IDs use canonical JSON array encoding with disjoint prefixes so group rows, leaf
    /// rows, `null` buckets, empty strings, and values containing delimiters never collide:
    /// - Group rows: `"g:"` followed by the JSON array of `[...groupKeys, activeGroupColValue]`
    ///   (e.g. `g:["North America","Canada"]`, `g:[null]`, `g:[""]`).
    /// - Leaf rows with `unique_key` / `unique_exprs`: `"l:"` followed by the JSON array of key
    ///   values (e.g. `l:[42]` or `l:["tenant_a",123]`).
    /// - Leaf rows without `unique_key` / `unique_exprs`: positional fallback `"r:<skip + idx>"`
    ///   (e.g. `r:0`, `r:1`, `r:100`).
    ///
    /// Callers can parse generated IDs with [`RowId::parse`](crate::RowId::parse).
    pub fn with_row_id_field(mut self, field: impl Into<String>) -> Self {
        self.row_id_field = Some(field.into());
        self
    }

    /// Sets an explicit reference "today" date `(year, month, day)` for relative date preset
    /// filters (`today`, `yesterday`, `thisWeek`, `last7Days`, `last6Months`, etc.).
    ///
    /// Invalid calendar dates (such as `(2024, 2, 30)`) return [`Error::InvalidConfiguration`]
    /// during query planning.
    pub fn with_today(mut self, year: i32, month: u32, day: u32) -> Self {
        self.today = Some((year, month, day));
        self
    }

    /// Sets whether week-based date presets (`thisWeek`, `lastWeek`, `nextWeek`) start on Monday
    /// (`true`, default) or Sunday (`false`).
    pub fn with_week_start_monday(mut self, monday: bool) -> Self {
        self.week_start_monday = monday;
        self
    }

    /// Sets the separator used to join pivot key segments and value column IDs in
    /// `pivotResultFields` (default: `"_"`).
    ///
    /// Must be non-empty; an empty separator returns [`Error::InvalidConfiguration`] during planning.
    pub fn with_pivot_separator(mut self, sep: impl Into<String>) -> Self {
        self.pivot_separator = sep.into();
        self
    }

    /// Sets the maximum number of generated secondary pivot columns allowed before returning
    /// [`Error::TooManyPivotColumns`] (default: `Some(1_000)`).
    pub fn with_max_pivot_columns(mut self, max: Option<usize>) -> Self {
        self.max_pivot_columns = max;
        self
    }

    /// Sets whether to compute `grand_total_data` on root-level queries whenever `valueCols`
    /// is non-empty, even if `needsGrandTotal` is not set on the request.
    pub fn with_grand_total(mut self, enabled: bool) -> Self {
        self.include_grand_total = enabled;
        self
    }

    pub(crate) fn filter_context(&self) -> FilterCompileContext {
        FilterCompileContext {
            case_insensitive_text: self.case_insensitive_text_filter,
            today: self.today,
            week_start_monday: self.week_start_monday,
        }
    }
}

/// Planned DataFusion queries for a single AG Grid SSRM request.
///
/// Exposes both the paginated [`rows_df`](Self::rows_df) and the unpaginated
/// [`count_df`](Self::count_df) before execution so callers can inspect the exact
/// logical plans (including dynamically expanded pivot aggregates), attach custom
/// projections, or execute them with custom strategies.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct PlannedQuery {
    /// DataFrame producing the requested page of rows (after filter, group/agg/pivot, sort, and limit).
    pub rows_df: DataFrame,

    /// DataFrame producing the full set of rows at the current filter & group level (before limit),
    /// used to compute `rowCount`.
    pub count_df: DataFrame,

    /// Whether this request is returning grouped/aggregated rows rather than leaf rows.
    pub is_grouping: bool,

    active_group_col: Option<String>,
    group_keys: Vec<GroupKey>,
    unique_key: Vec<String>,
    named_unique_key: Vec<String>,
    unique_expr_cols: Vec<String>,
    skip: usize,
    row_id_field: Option<String>,
    explicit_nulls: bool,
    hide_unique_key: bool,
    grand_total_df: Option<DataFrame>,
    pivot_result_fields: Option<Vec<String>>,
}

impl PlannedQuery {
    /// Executes [`rows_df`](Self::rows_df), [`count_df`](Self::count_df), and any planned
    /// grand total query, returning the serialized [`GetRowsResponse`].
    pub async fn execute(self) -> Result<GetRowsResponse> {
        let total_rows = self.count_df.count().await?;
        let batches = self.rows_df.collect().await?;
        let mut row_data = record_batches_to_json_rows(&batches, self.explicit_nulls)?;

        let grand_total_data = if let Some(gt_df) = self.grand_total_df {
            let gt_batches = gt_df.collect().await?;
            record_batches_to_json_rows(&gt_batches, self.explicit_nulls)?
                .into_iter()
                .next()
        } else {
            None
        };

        populate_row_ids(
            &mut row_data,
            self.row_id_field.as_deref(),
            self.is_grouping,
            self.active_group_col.as_deref(),
            &self.group_keys,
            &self.unique_key,
            self.skip,
        )?;

        if !self.unique_expr_cols.is_empty() || (self.hide_unique_key && !self.is_grouping) {
            let row_id_field = self.row_id_field.as_deref();
            for row in &mut row_data {
                for temp_col in &self.unique_expr_cols {
                    row.remove(temp_col);
                }
                if self.hide_unique_key && !self.is_grouping {
                    for key_col in &self.named_unique_key {
                        if Some(key_col.as_str()) != row_id_field {
                            row.remove(key_col);
                        }
                    }
                }
            }
        }

        Ok(GetRowsResponse {
            row_data,
            row_count: Some(total_rows),
            pivot_result_fields: self.pivot_result_fields,
            grand_total_data,
        })
    }
}

/// Plans an AG Grid SSRM request against `df` using `options`, returning a [`PlannedQuery`].
///
/// When pivoting is active (`pivotMode: true` and `pivotCols` non-empty), this discovers the
/// distinct pivot tuples so the returned [`PlannedQuery::rows_df`] contains the final expanded
/// `CASE WHEN` pivot aggregation plan.
pub async fn plan_get_rows(
    mut df: DataFrame,
    request: &GetRowsRequest,
    options: &Options,
) -> Result<PlannedQuery> {
    if options.pivot_separator.is_empty() {
        return Err(Error::InvalidConfiguration(
            "pivot_separator must not be empty".to_owned(),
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

    let is_pivoting = request.pivot_mode && !request.pivot_cols.is_empty();
    let has_active_group_col = request.group_keys.len() < request.row_group_cols.len();
    // In pivotMode, rows are always aggregated (even when rowGroupCols is empty or fully expanded).
    let is_grouping = has_active_group_col || request.pivot_mode;

    // Validate unique_key and row_id_field configuration against the base DataFrame schema.
    let base_schema = df.schema().clone();
    let mut named_unique_key = Vec::with_capacity(options.unique_key.len());
    for key_col in &options.unique_key {
        let resolved = resolve_col_name(key_col.as_str(), &base_schema, &col_id_map).to_owned();
        let _ = lookup_column_type(&base_schema, &resolved)?;
        named_unique_key.push(resolved);
    }

    if let Some(ref field_name) = options.row_id_field
        && field_name.is_empty()
    {
        return Err(Error::InvalidConfiguration(
            "row_id_field must not be empty".to_owned(),
        ));
    }

    // Validate valueCols (when pivoting or computing grand total) and pivotCols against base schema.
    if request.pivot_mode || is_pivoting {
        for pivot_col in &request.pivot_cols {
            let _ = lookup_column_type(&base_schema, pivot_col.col_name())?;
        }
    }
    let grand_total_requested =
        request.needs_grand_total || (options.include_grand_total && request.group_keys.is_empty());
    if request.pivot_mode || grand_total_requested {
        for val_col in &request.value_cols {
            let _ = lookup_column_type(&base_schema, val_col.col_name())?;
        }
    }

    // 1. Apply filterModel on base rows.
    if let Some(filter_model) = &request.filter_model
        && !filter_model.is_empty()
    {
        let schema = df.schema().clone();
        if let Some(predicate) = compile_filter_model(
            &filter_model.0,
            &schema,
            options.filter_context(),
            &col_id_map,
        )? {
            df = df.filter(predicate)?;
        }
    }

    // Snapshot after filterModel, before groupKeys drill-down (for pivot tuple discovery & grand total).
    let filtered_df = df.clone();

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

    let skip = request.start_row.unwrap_or(0);
    let fetch = match request.end_row {
        Some(end) => Some(end - skip),
        None => options.default_block_size,
    };

    let compute_grand_total = request.group_keys.is_empty()
        && (request.needs_grand_total || options.include_grand_total)
        && !request.value_cols.is_empty();

    // 3a. Active pivot mode with pivotCols: discover pivot tuples and build final CASE WHEN plan.
    if is_pivoting {
        let active_group_col = if has_active_group_col {
            let group_col_name = request.row_group_cols[request.group_keys.len()]
                .col_name()
                .to_owned();
            let _ = lookup_column_type(df.schema(), &group_col_name)?;
            Some(group_col_name)
        } else {
            None
        };

        // Validate agg funcs eagerly during planning.
        for val_col in &request.value_cols {
            let _ = validate_agg_func(val_col.agg_func.as_deref())?;
        }

        let (rows_df, count_df, pivot_result_fields, grand_total_df) = plan_pivot_query(
            filtered_df,
            df,
            &request.pivot_cols,
            &request.value_cols,
            &request.sort_model,
            &col_id_map,
            active_group_col.as_deref(),
            skip,
            fetch,
            compute_grand_total,
            options,
        )
        .await?;

        return Ok(PlannedQuery {
            rows_df,
            count_df,
            is_grouping: true,
            active_group_col,
            group_keys: request.group_keys.clone(),
            unique_key: named_unique_key.clone(),
            named_unique_key,
            unique_expr_cols: Vec::new(),
            skip,
            row_id_field: options.row_id_field.clone(),
            explicit_nulls: options.explicit_nulls,
            hide_unique_key: options.hide_unique_key,
            grand_total_df,
            pivot_result_fields: Some(pivot_result_fields),
        });
    }

    // 3b. Standard grouping / pivotMode with empty pivotCols / leaf rows.
    let active_group_col = if has_active_group_col {
        let group_vo = &request.row_group_cols[request.group_keys.len()];
        let group_col_name = group_vo.col_name().to_owned();
        let schema = df.schema().clone();
        let _ = lookup_column_type(&schema, &group_col_name)?;

        let mut seen_aliases = HashSet::new();
        seen_aliases.insert(group_col_name.clone());
        let mut aggr_exprs = Vec::with_capacity(request.value_cols.len());

        for val_col in &request.value_cols {
            let col_name = val_col.col_name();
            let _ = lookup_column_type(&schema, col_name)?;
            if !seen_aliases.insert(col_name.to_owned()) {
                continue;
            }
            aggr_exprs.push(build_agg_expr(val_col)?);
        }

        df = df.aggregate(vec![unqualified_col(&group_col_name)], aggr_exprs)?;
        Some(group_col_name)
    } else if request.pivot_mode {
        // pivotMode: true with pivotCols empty and no remaining active group column:
        // aggregate across the filtered slice (1 summary row) or return 0 rows if valueCols empty.
        if !request.value_cols.is_empty() {
            let aggr_exprs = build_deduped_aggr_exprs(&request.value_cols, &HashSet::new())?;
            df = df.aggregate(vec![], aggr_exprs)?;
        } else {
            df = df.limit(0, Some(0))?;
        }
        None
    } else {
        None
    };

    // Project computed unique_exprs onto leaf queries so they participate in deterministic
    // tie-breaker sorting and row ID extraction before being stripped from serialized JSON.
    let mut unique_expr_cols = Vec::new();
    let mut resolved_unique_key = named_unique_key.clone();
    if !is_grouping && !options.unique_exprs.is_empty() {
        let (projected_df, temp_cols) = project_unique_exprs(df, &options.unique_exprs)?;
        df = projected_df;
        resolved_unique_key.extend(temp_cols.iter().cloned());
        unique_expr_cols = temp_cols;
    }

    // Snapshot for rowCount before applying sorting and pagination.
    let count_df = df.clone();

    // 4. Apply sortModel + deterministic tie-breakers.
    df = apply_sort_and_tiebreakers(
        df,
        &request.sort_model,
        &col_id_map,
        is_grouping,
        active_group_col.as_deref(),
        &resolved_unique_key,
        options,
    )?;

    // 5. Apply pagination (startRow / endRow).
    if skip > 0 || fetch.is_some() {
        df = df.limit(skip, fetch)?;
    }

    let grand_total_df = if compute_grand_total {
        let gt_aggrs = build_deduped_aggr_exprs(&request.value_cols, &HashSet::new())?;
        Some(filtered_df.aggregate(vec![], gt_aggrs)?)
    } else {
        None
    };

    Ok(PlannedQuery {
        rows_df: df,
        count_df,
        is_grouping,
        active_group_col,
        group_keys: request.group_keys.clone(),
        unique_key: resolved_unique_key,
        named_unique_key,
        unique_expr_cols,
        skip,
        row_id_field: options.row_id_field.clone(),
        explicit_nulls: options.explicit_nulls,
        hide_unique_key: options.hide_unique_key,
        grand_total_df,
        pivot_result_fields: None,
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
    let planned = plan_get_rows(df, request, options).await?;
    planned.execute().await
}

/// Returns sorted distinct values for `col_id`, optionally filtered by `filter_model`,
/// using default [`Options`].
///
/// Useful for asynchronously populating AG Grid Set Filter value lists.
pub async fn distinct_values(
    df: DataFrame,
    col_id: &str,
    filter_model: Option<&FilterModel>,
) -> Result<Vec<Value>> {
    distinct_values_with_options(df, col_id, filter_model, &Options::default()).await
}

/// Returns sorted distinct values for `col_id`, optionally filtered by `filter_model`,
/// using explicit [`Options`].
pub async fn distinct_values_with_options(
    mut df: DataFrame,
    col_id: &str,
    filter_model: Option<&FilterModel>,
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
        && let Some(predicate) =
            compile_filter_model(&filters.0, &schema, options.filter_context(), &col_id_map)?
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

#[allow(clippy::too_many_arguments)]
async fn plan_pivot_query(
    filtered_df: DataFrame,
    group_filtered_df: DataFrame,
    pivot_cols: &[ColumnVO],
    value_cols: &[ColumnVO],
    sort_model: &[SortModelItem],
    col_id_map: &HashMap<&str, &str>,
    active_group_col: Option<&str>,
    skip: usize,
    fetch: Option<usize>,
    compute_grand_total: bool,
    options: &Options,
) -> Result<(DataFrame, DataFrame, Vec<String>, Option<DataFrame>)> {
    // Case 1: valueCols is empty -> no secondary pivot value columns can be generated.
    if value_cols.is_empty() {
        let (rows_df, count_df) = if let Some(group_col) = active_group_col {
            let distinct_df = group_filtered_df
                .select(vec![unqualified_col(group_col)])?
                .distinct()?;
            let count_df = distinct_df.clone();
            let mut df = apply_sort_and_tiebreakers(
                distinct_df,
                sort_model,
                col_id_map,
                true,
                Some(group_col),
                &[],
                options,
            )?;
            if skip > 0 || fetch.is_some() {
                df = df.limit(skip, fetch)?;
            }
            (df, count_df)
        } else {
            let empty_df = group_filtered_df.limit(0, Some(0))?;
            (empty_df.clone(), empty_df)
        };

        return Ok((rows_df, count_df, Vec::new(), None));
    }

    // Case 2: discover sorted distinct pivot tuples from filtered_df (before groupKeys drill-down).
    let pivot_col_names: Vec<&str> = pivot_cols.iter().map(ColumnVO::col_name).collect();
    let pivot_exprs: Vec<Expr> = pivot_col_names.iter().map(|n| unqualified_col(n)).collect();
    let pivot_sort_exprs: Vec<SortExpr> = pivot_exprs
        .iter()
        .map(|expr| SortExpr::new(expr.clone(), true, options.nulls_first_asc))
        .collect();

    let tuple_batches = filtered_df
        .clone()
        .select(pivot_exprs)?
        .distinct()?
        .sort(pivot_sort_exprs)?
        .collect()
        .await?;

    let tuple_json_rows = record_batches_to_json_rows(&tuple_batches, true)?;
    let sep = &options.pivot_separator;

    let mut pivot_result_fields = Vec::new();
    let mut pivot_aggr_exprs = Vec::new();
    let mut seen_aliases = HashSet::new();
    if let Some(group_col) = active_group_col {
        seen_aliases.insert(group_col.to_owned());
    }

    let mut json_row_offset = 0;
    for batch in &tuple_batches {
        for row_idx in 0..batch.num_rows() {
            let json_row = &tuple_json_rows[json_row_offset + row_idx];
            let mut segments = Vec::with_capacity(pivot_col_names.len());
            let mut tuple_preds = Vec::with_capacity(pivot_col_names.len());

            for (col_idx, col_name) in pivot_col_names.iter().enumerate() {
                let scalar = ScalarValue::try_from_array(batch.column(col_idx), row_idx)?;
                let segment = if scalar.is_null() {
                    "null".to_owned()
                } else {
                    match json_row.get(*col_name) {
                        Some(Value::String(s)) => s.clone(),
                        Some(Value::Null) | None => "null".to_owned(),
                        Some(other) => other.to_string(),
                    }
                };
                let pred = if scalar.is_null() {
                    unqualified_col(col_name).is_null()
                } else {
                    unqualified_col(col_name).eq(lit(scalar))
                };
                segments.push(segment);
                tuple_preds.push(pred);
            }

            let prefix = segments.join(sep);
            let cond = tuple_preds.into_iter().reduce(Expr::and).ok_or_else(|| {
                Error::InvalidConfiguration("pivotCols must not be empty".to_owned())
            })?;

            for val_col in value_cols {
                let field_key = format!("{prefix}{sep}{}", val_col.id);
                if !seen_aliases.insert(field_key.clone()) {
                    continue;
                }
                if let Some(max_cols) = options.max_pivot_columns
                    && pivot_result_fields.len() >= max_cols
                {
                    return Err(Error::TooManyPivotColumns {
                        count: pivot_result_fields.len() + 1,
                        max: max_cols,
                    });
                }

                let masked = when(cond.clone(), unqualified_col(val_col.col_name())).end()?;
                let agg_expr =
                    build_agg_expr_with_options(val_col, masked, true)?.alias(&field_key);
                pivot_result_fields.push(field_key);
                pivot_aggr_exprs.push(agg_expr);
            }
        }
        json_row_offset += batch.num_rows();
    }

    let (rows_df, count_df) = if pivot_aggr_exprs.is_empty() && active_group_col.is_none() {
        let empty_df = group_filtered_df.limit(0, Some(0))?;
        (empty_df.clone(), empty_df)
    } else {
        let group_exprs = match active_group_col {
            Some(group_col) => vec![unqualified_col(group_col)],
            None => Vec::new(),
        };
        let agg_df = group_filtered_df.aggregate(group_exprs, pivot_aggr_exprs.clone())?;
        let count_df = agg_df.clone();
        let mut df = apply_sort_and_tiebreakers(
            agg_df,
            sort_model,
            col_id_map,
            true,
            active_group_col,
            &[],
            options,
        )?;
        if skip > 0 || fetch.is_some() {
            df = df.limit(skip, fetch)?;
        }
        (df, count_df)
    };

    let grand_total_df = if compute_grand_total && !pivot_aggr_exprs.is_empty() {
        Some(filtered_df.aggregate(vec![], pivot_aggr_exprs)?)
    } else {
        None
    };

    Ok((rows_df, count_df, pivot_result_fields, grand_total_df))
}

fn apply_sort_and_tiebreakers(
    mut df: DataFrame,
    sort_model: &[SortModelItem],
    col_id_map: &HashMap<&str, &str>,
    is_grouping: bool,
    active_group_col: Option<&str>,
    resolved_unique_key: &[String],
    options: &Options,
) -> Result<DataFrame> {
    let schema = df.schema().clone();
    let mut sort_exprs = Vec::with_capacity(sort_model.len() + 1);
    let mut sorted_cols: HashSet<String> = HashSet::new();

    for item in sort_model {
        let resolved_col = if item.col_id == AG_GRID_AUTO_COLUMN {
            match active_group_col {
                Some(col) => col,
                None => continue,
            }
        } else {
            resolve_col_name(item.col_id.as_str(), &schema, col_id_map)
        };

        if schema.field_with_unqualified_name(resolved_col).is_err() {
            if is_grouping {
                // When grouping/pivoting, AG Grid may retain sort state on non-aggregated columns.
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
        sorted_cols.insert(resolved_col.to_owned());
        sort_exprs.push(SortExpr::new(
            unqualified_col(resolved_col),
            asc,
            nulls_first,
        ));
    }

    if let Some(group_col) = active_group_col {
        if !sorted_cols.contains(group_col) {
            sort_exprs.push(SortExpr::new(
                unqualified_col(group_col),
                true,
                options.nulls_first_asc,
            ));
        }
    } else if !is_grouping {
        for key_col in resolved_unique_key {
            if !sorted_cols.contains(key_col) {
                sorted_cols.insert(key_col.clone());
                sort_exprs.push(SortExpr::new(
                    unqualified_col(key_col),
                    true,
                    options.nulls_first_asc,
                ));
            }
        }
    }

    if !sort_exprs.is_empty() {
        df = df.sort(sort_exprs)?;
    }

    Ok(df)
}

pub(crate) fn project_unique_exprs(
    mut df: DataFrame,
    unique_exprs: &[Expr],
) -> Result<(DataFrame, Vec<String>)> {
    let mut temp_cols = Vec::with_capacity(unique_exprs.len());
    for (idx, expr) in unique_exprs.iter().enumerate() {
        let name = format!("{UNIQUE_EXPR_PREFIX}{idx}");
        df = df.with_column(&name, expr.clone())?;
        temp_cols.push(name);
    }
    Ok((df, temp_cols))
}

fn populate_row_ids(
    row_data: &mut [Map<String, Value>],
    row_id_field: Option<&str>,
    is_grouping: bool,
    active_group_col: Option<&str>,
    group_keys: &[GroupKey],
    unique_key: &[String],
    skip: usize,
) -> Result<()> {
    let Some(field_name) = row_id_field else {
        return Ok(());
    };

    if is_grouping {
        let mut prefix = Vec::with_capacity(group_keys.len());
        for key in group_keys {
            prefix.push(serde_json::to_value(key)?);
        }
        if let Some(group_col) = active_group_col {
            for row in row_data {
                let mut parts = Vec::with_capacity(prefix.len() + 1);
                parts.extend(prefix.iter().cloned());
                parts.push(row.get(group_col).cloned().unwrap_or(Value::Null));
                let id = RowId::Group(parts).to_string();
                row.insert(field_name.to_owned(), Value::String(id));
            }
        } else {
            let id = RowId::PivotRoot.to_string();
            for row in row_data {
                row.insert(field_name.to_owned(), Value::String(id.clone()));
            }
        }
    } else if unique_key.is_empty() {
        for (idx, row) in row_data.iter_mut().enumerate() {
            let id = RowId::Offset(skip + idx).to_string();
            row.insert(field_name.to_owned(), Value::String(id));
        }
    } else {
        for row in row_data {
            let parts: Vec<Value> = unique_key
                .iter()
                .map(|col| row.get(col).cloned().unwrap_or(Value::Null))
                .collect();
            let id = RowId::Leaf(parts).to_string();
            row.insert(field_name.to_owned(), Value::String(id));
        }
    }

    Ok(())
}

fn build_deduped_aggr_exprs(
    value_cols: &[ColumnVO],
    reserved: &HashSet<String>,
) -> Result<Vec<Expr>> {
    let mut seen = reserved.clone();
    let mut exprs = Vec::with_capacity(value_cols.len());
    for val_col in value_cols {
        if !seen.insert(val_col.col_name().to_owned()) {
            continue;
        }
        exprs.push(build_agg_expr(val_col)?);
    }
    Ok(exprs)
}

fn validate_agg_func(agg_func: Option<&str>) -> Result<String> {
    let func_name = agg_func.unwrap_or("sum").trim().to_ascii_lowercase();
    match func_name.as_str() {
        "sum" | "avg" | "mean" | "min" | "max" | "count" | "first" | "last" => Ok(func_name),
        other => Err(Error::UnsupportedAggFunc(other.to_owned())),
    }
}

fn build_agg_expr(val_col: &ColumnVO) -> Result<Expr> {
    let col_name = val_col.col_name();
    let col_expr = unqualified_col(col_name);
    Ok(build_agg_expr_with_options(val_col, col_expr, false)?.alias(col_name))
}

fn build_agg_expr_with_options(
    val_col: &ColumnVO,
    input_expr: Expr,
    ignore_nulls_for_first_last: bool,
) -> Result<Expr> {
    let func_name = validate_agg_func(val_col.agg_func.as_deref())?;
    let agg = match func_name.as_str() {
        "sum" => sum(input_expr),
        "avg" | "mean" => avg(input_expr),
        "min" => min(input_expr),
        "max" => max(input_expr),
        "count" => count(input_expr),
        "first" => {
            let expr = first_value(input_expr, vec![]);
            if ignore_nulls_for_first_last {
                expr.null_treatment(NullTreatment::IgnoreNulls).build()?
            } else {
                expr
            }
        }
        "last" => {
            let expr = last_value(input_expr, vec![]);
            if ignore_nulls_for_first_last {
                expr.null_treatment(NullTreatment::IgnoreNulls).build()?
            } else {
                expr
            }
        }
        other => return Err(Error::UnsupportedAggFunc(other.to_owned())),
    };
    Ok(agg)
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
