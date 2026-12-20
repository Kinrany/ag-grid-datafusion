//! Schema-aware compiler from AG Grid [`FilterModel`] models to DataFusion [`Expr`]s.

use std::collections::HashMap;

use arrow_schema::DataType;
use chrono::{Datelike, Days, Months, NaiveDate, Utc};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::functions::string::expr_fn::{btrim, lower};
use datafusion::prelude::{Expr, cast, lit};

use crate::error::{Error, Result};
use crate::types::{
    AdvancedFilterNode, BigIntFilterModel, BooleanFilterModel, BooleanFilterOp, ColumnFilter,
    CombinedColumnFilter, DateFilterModel, DateFilterOp, FilterModelRepr, GroupKey,
    LogicalOperator, MultiColumnFilter, NumberFilterModel, NumberFilterOp, SetAdvancedFilter,
    SetAdvancedFilterOp, SetColumnFilter, SimpleColumnFilter, TextFilterModel, TextFilterOp,
};

/// Context shared across filter compilation calls.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FilterCompileContext {
    pub(crate) case_insensitive_text: bool,
    pub(crate) today: Option<(i32, u32, u32)>,
    pub(crate) week_start_monday: bool,
}

impl FilterCompileContext {
    /// Resolves the reference "today" date, validating any explicitly configured `(y, m, d)` tuple.
    fn resolve_today(self) -> Result<NaiveDate> {
        match self.today {
            Some((year, month, day)) => {
                NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
                    Error::InvalidConfiguration(format!(
                        "invalid reference date: {year:04}-{month:02}-{day:02}"
                    ))
                })
            }
            None => Ok(Utc::now().date_naive()),
        }
    }
}

/// Compiles AG Grid's `filterModel` (either column-keyed or Advanced Filter) into a single [`Expr`].
///
/// Returns `Ok(None)` when the filter model is empty or contains only no-op filters.
pub(crate) fn compile_filter_model(
    filter_model: &FilterModelRepr,
    schema: &DFSchema,
    ctx: FilterCompileContext,
    col_id_map: &HashMap<&str, &str>,
) -> Result<Option<Expr>> {
    match filter_model {
        FilterModelRepr::Columns(columns) => {
            compile_column_filter_map(columns, schema, ctx, col_id_map)
        }
        FilterModelRepr::Advanced(node) => compile_advanced_filter(node, schema, ctx, col_id_map),
    }
}

fn compile_column_filter_map(
    filter_model: &HashMap<String, ColumnFilter>,
    schema: &DFSchema,
    ctx: FilterCompileContext,
    col_id_map: &HashMap<&str, &str>,
) -> Result<Option<Expr>> {
    // Sort keys for deterministic logical plans.
    let mut col_ids: Vec<&String> = filter_model.keys().collect();
    col_ids.sort();

    let mut exprs = Vec::with_capacity(col_ids.len());
    for col_id in col_ids {
        let filter = &filter_model[col_id];
        let resolved_col = resolve_col_name(col_id, schema, col_id_map);
        if let Some(expr) = compile_column_filter(resolved_col, filter, schema, ctx)? {
            exprs.push(expr);
        }
    }

    Ok(exprs.into_iter().reduce(Expr::and))
}

fn compile_advanced_filter(
    node: &AdvancedFilterNode,
    schema: &DFSchema,
    ctx: FilterCompileContext,
    col_id_map: &HashMap<&str, &str>,
) -> Result<Option<Expr>> {
    match node {
        AdvancedFilterNode::Join(join) => {
            let mut compiled = Vec::with_capacity(join.conditions.len());
            for child in &join.conditions {
                if let Some(expr) = compile_advanced_filter(child, schema, ctx, col_id_map)? {
                    compiled.push(expr);
                }
            }
            let combined = match join.join_type {
                LogicalOperator::And => compiled.into_iter().reduce(Expr::and),
                LogicalOperator::Or => compiled.into_iter().reduce(Expr::or),
            };
            Ok(combined)
        }
        AdvancedFilterNode::Text(f) | AdvancedFilterNode::Object(f) => {
            let resolved_col = resolve_col_name(&f.col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, resolved_col)?;
            let col_expr = unqualified_col(resolved_col);
            let model = TextFilterModel {
                filter_op: f.filter_op,
                filter: f.filter.clone(),
                filter_to: None,
            };
            compile_text_filter(
                resolved_col,
                &col_expr,
                data_type,
                &model,
                ctx.case_insensitive_text,
            )
        }
        AdvancedFilterNode::Number(f) => {
            let resolved_col = resolve_col_name(&f.col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, resolved_col)?;
            let col_expr = unqualified_col(resolved_col);
            let model = NumberFilterModel {
                filter_op: f.filter_op,
                filter: f.filter,
                filter_to: None,
            };
            compile_number_filter(resolved_col, &col_expr, data_type, &model)
        }
        AdvancedFilterNode::BigInt(f) => {
            let resolved_col = resolve_col_name(&f.col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, resolved_col)?;
            let col_expr = unqualified_col(resolved_col);
            let model = BigIntFilterModel {
                filter_op: f.filter_op,
                filter: f.filter,
                filter_to: None,
            };
            compile_bigint_filter(resolved_col, &col_expr, data_type, &model)
        }
        AdvancedFilterNode::Date(f)
        | AdvancedFilterNode::DateString(f)
        | AdvancedFilterNode::DateTime(f)
        | AdvancedFilterNode::DateTimeString(f) => {
            let resolved_col = resolve_col_name(&f.col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, resolved_col)?;
            let col_expr = unqualified_col(resolved_col);
            let model = DateFilterModel {
                filter_op: f.filter_op,
                date_from: f.filter.clone(),
                date_to: f.date_to.clone(),
            };
            compile_date_filter(resolved_col, &col_expr, data_type, &model, ctx)
        }
        AdvancedFilterNode::Boolean(f) => {
            let resolved_col = resolve_col_name(&f.col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, resolved_col)?;
            let col_expr = unqualified_col(resolved_col);
            let model = BooleanFilterModel {
                filter_op: Some(f.filter_op),
                filter: None,
            };
            compile_boolean_filter(resolved_col, &col_expr, data_type, &model)
        }
        AdvancedFilterNode::Set(f) => {
            let resolved_col = resolve_col_name(&f.col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, resolved_col)?;
            let col_expr = unqualified_col(resolved_col);
            compile_advanced_set_filter(resolved_col, &col_expr, data_type, f).map(Some)
        }
    }
}

/// Resolves an AG Grid `colId` to a schema column name using `col_id_map` if not directly present.
pub(crate) fn resolve_col_name<'a>(
    col_id: &'a str,
    schema: &DFSchema,
    col_id_map: &HashMap<&'a str, &'a str>,
) -> &'a str {
    if schema.field_with_unqualified_name(col_id).is_ok() {
        col_id
    } else {
        col_id_map.get(col_id).copied().unwrap_or(col_id)
    }
}

/// Compiles a single [`ColumnFilter`] for `col_id` against `schema`.
pub(crate) fn compile_column_filter(
    col_id: &str,
    filter: &ColumnFilter,
    schema: &DFSchema,
    ctx: FilterCompileContext,
) -> Result<Option<Expr>> {
    let data_type = lookup_column_type(schema, col_id)?;
    let col_expr = unqualified_col(col_id);

    match filter {
        ColumnFilter::Combined(combined) => {
            compile_combined_filter(col_id, &col_expr, data_type, combined, ctx)
        }
        ColumnFilter::Multi(multi) => compile_multi_filter(col_id, multi, schema, ctx),
        ColumnFilter::Set(set_filter) => {
            compile_set_filter(col_id, &col_expr, data_type, set_filter).map(Some)
        }
        ColumnFilter::Simple(simple) => {
            compile_simple_filter(col_id, &col_expr, data_type, simple, ctx)
        }
    }
}

/// Compiles an equality predicate for a `groupKeys` drill-down entry.
pub(crate) fn compile_group_key_filter(
    col_name: &str,
    key: &GroupKey,
    schema: &DFSchema,
) -> Result<Expr> {
    let data_type = lookup_column_type(schema, col_name)?;
    let col_expr = unqualified_col(col_name);

    match key {
        GroupKey::Null => Ok(col_expr.is_null()),
        GroupKey::String(s) if s.is_empty() && !is_string_type(data_type) => {
            // AG Grid sends "" for null group buckets on non-string columns.
            Ok(col_expr.is_null())
        }
        GroupKey::String(s) => {
            if is_string_type(data_type) {
                Ok(col_expr.eq(lit(s.as_str())))
            } else {
                let literal = parse_string_to_col_expr(col_name, s, data_type)?;
                Ok(col_expr.eq(literal))
            }
        }
        GroupKey::Int(n) => {
            let literal = numeric_i64_to_col_expr(col_name, *n, data_type)?;
            Ok(col_expr.eq(literal))
        }
        GroupKey::Float(n) => {
            let literal = numeric_f64_to_col_expr(col_name, *n, data_type)?;
            Ok(col_expr.eq(literal))
        }
        GroupKey::Bool(b) => {
            if matches!(data_type, DataType::Boolean) {
                Ok(col_expr.eq(lit(*b)))
            } else if is_string_type(data_type) {
                Ok(col_expr.eq(lit(b.to_string())))
            } else {
                Err(Error::UnsupportedFilter {
                    col_id: col_name.to_owned(),
                    message: format!("cannot compare boolean group key against {data_type:?}"),
                })
            }
        }
    }
}

/// Looks up a column's Arrow [`DataType`] in `schema`, returning [`Error::UnknownColumn`] if absent.
pub(crate) fn lookup_column_type<'a>(schema: &'a DFSchema, col_name: &str) -> Result<&'a DataType> {
    schema
        .field_with_unqualified_name(col_name)
        .map(|f| f.data_type())
        .map_err(|_| Error::UnknownColumn(col_name.to_owned()))
}

/// Constructs an unqualified column reference safe for arbitrary column names (including spaces/dots).
pub(crate) fn unqualified_col(col_name: &str) -> Expr {
    Expr::Column(Column::new_unqualified(col_name))
}

fn compile_combined_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    combined: &CombinedColumnFilter,
    ctx: FilterCompileContext,
) -> Result<Option<Expr>> {
    let mut compiled = Vec::with_capacity(combined.conditions.len());
    for cond in &combined.conditions {
        if let Some(expr) = compile_simple_filter(col_id, col_expr, data_type, cond, ctx)? {
            compiled.push(expr);
        }
    }

    let combined_expr = match combined.operator {
        LogicalOperator::And => compiled.into_iter().reduce(Expr::and),
        LogicalOperator::Or => compiled.into_iter().reduce(Expr::or),
    };
    Ok(combined_expr)
}

fn compile_multi_filter(
    col_id: &str,
    multi: &MultiColumnFilter,
    schema: &DFSchema,
    ctx: FilterCompileContext,
) -> Result<Option<Expr>> {
    let Some(models) = &multi.filter_models else {
        return Ok(None);
    };

    let mut exprs = Vec::new();
    for child in models.iter().flatten() {
        if let Some(expr) = compile_column_filter(col_id, child, schema, ctx)? {
            exprs.push(expr);
        }
    }
    Ok(exprs.into_iter().reduce(Expr::and))
}

fn compile_set_values(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    values: &[Option<String>],
    negated: bool,
) -> Result<Expr> {
    if values.is_empty() {
        return Ok(lit(negated));
    }

    let mut include_null = false;
    let mut value_exprs = Vec::with_capacity(values.len());

    for item in values {
        match item {
            None => include_null = true,
            Some(s) if s.is_empty() && !is_string_type(data_type) => {
                // AG Grid Set Filter often represents null as "" when values come from stringified UI options.
                include_null = true;
            }
            Some(s) => {
                value_exprs.push(parse_string_to_col_expr(col_id, s, data_type)?);
            }
        }
    }

    if !negated {
        let in_expr = if value_exprs.is_empty() {
            None
        } else {
            Some(col_expr.clone().in_list(value_exprs, false))
        };

        match (in_expr, include_null) {
            (Some(expr), true) => Ok(expr.or(col_expr.clone().is_null())),
            (Some(expr), false) => Ok(expr),
            (None, true) => Ok(col_expr.clone().is_null()),
            (None, false) => Ok(lit(false)),
        }
    } else {
        // Exact boolean negation treating NULL as a distinct bucket:
        // - values = ["USA"]       -> col NOT IN ('USA') OR col IS NULL
        // - values = ["USA", null] -> col NOT IN ('USA') AND col IS NOT NULL
        // - values = [null]        -> col IS NOT NULL
        let not_in_expr = if value_exprs.is_empty() {
            None
        } else {
            Some(col_expr.clone().in_list(value_exprs, true))
        };

        match (not_in_expr, include_null) {
            (Some(expr), true) => Ok(expr.and(col_expr.clone().is_not_null())),
            (Some(expr), false) => Ok(expr.or(col_expr.clone().is_null())),
            (None, true) => Ok(col_expr.clone().is_not_null()),
            (None, false) => Ok(lit(true)),
        }
    }
}

fn compile_set_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    set_filter: &SetColumnFilter,
) -> Result<Expr> {
    compile_set_values(col_id, col_expr, data_type, &set_filter.values, false)
}

fn compile_advanced_set_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    set_filter: &SetAdvancedFilter,
) -> Result<Expr> {
    let negated = matches!(set_filter.filter_op, SetAdvancedFilterOp::IsNoneOf);
    compile_set_values(col_id, col_expr, data_type, &set_filter.values, negated)
}

fn compile_simple_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    simple: &SimpleColumnFilter,
    ctx: FilterCompileContext,
) -> Result<Option<Expr>> {
    match simple {
        SimpleColumnFilter::Text(model) => compile_text_filter(
            col_id,
            col_expr,
            data_type,
            model,
            ctx.case_insensitive_text,
        ),
        SimpleColumnFilter::Number(model) => {
            compile_number_filter(col_id, col_expr, data_type, model)
        }
        SimpleColumnFilter::BigInt(model) => {
            compile_bigint_filter(col_id, col_expr, data_type, model)
        }
        SimpleColumnFilter::Date(model) => {
            compile_date_filter(col_id, col_expr, data_type, model, ctx)
        }
        SimpleColumnFilter::Boolean(model) => {
            compile_boolean_filter(col_id, col_expr, data_type, model)
        }
    }
}

fn compile_text_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    model: &TextFilterModel,
    case_insensitive: bool,
) -> Result<Option<Expr>> {
    match model.filter_op {
        TextFilterOp::Blank => return Ok(Some(blank_expr(col_expr, data_type))),
        TextFilterOp::NotBlank => return Ok(Some(not_blank_expr(col_expr, data_type))),
        TextFilterOp::Empty => return Ok(None),
        _ => {}
    }

    let Some(raw) = model.filter.as_deref() else {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!(
                "text filter `{:?}` requires a `filter` value",
                model.filter_op
            ),
        });
    };

    let target_col = if is_string_type(data_type) {
        col_expr.clone()
    } else {
        cast(col_expr.clone(), DataType::Utf8)
    };

    let (lhs, needle) = if case_insensitive {
        (lower(target_col), raw.to_lowercase())
    } else {
        (target_col, raw.to_owned())
    };

    let expr = match model.filter_op {
        TextFilterOp::Equals => lhs.eq(lit(needle)),
        TextFilterOp::NotEqual => lhs.not_eq(lit(needle)),
        TextFilterOp::Contains => {
            let pattern = format!("%{}%", escape_like(&needle));
            lhs.like(lit(pattern))
        }
        TextFilterOp::NotContains => {
            let pattern = format!("%{}%", escape_like(&needle));
            lhs.not_like(lit(pattern))
        }
        TextFilterOp::StartsWith => {
            let pattern = format!("{}%", escape_like(&needle));
            lhs.like(lit(pattern))
        }
        TextFilterOp::EndsWith => {
            let pattern = format!("%{}", escape_like(&needle));
            lhs.like(lit(pattern))
        }
        TextFilterOp::Blank | TextFilterOp::NotBlank | TextFilterOp::Empty => unreachable!(),
    };

    Ok(Some(expr))
}

fn compile_number_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    model: &NumberFilterModel,
) -> Result<Option<Expr>> {
    match model.filter_op {
        NumberFilterOp::Blank => return Ok(Some(blank_expr(col_expr, data_type))),
        NumberFilterOp::NotBlank => return Ok(Some(not_blank_expr(col_expr, data_type))),
        NumberFilterOp::Empty => return Ok(None),
        _ => {}
    }

    let Some(val) = model.filter else {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!(
                "number filter `{:?}` requires a `filter` value",
                model.filter_op
            ),
        });
    };

    if !val.is_finite() {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("non-finite numeric filter value `{val}`"),
        });
    }

    // For integer columns compared against fractional or out-of-range floats (e.g. `> 10.5`,
    // `> -5` on UInt64, `= 1000` on Int8), cast column to Float64 to avoid precision loss or
    // saturating casts.
    let (lhs, rhs) = if is_integer_type(data_type) && !f64_fits_integer_exact(val, data_type) {
        (cast(col_expr.clone(), DataType::Float64), lit(val))
    } else {
        (
            col_expr.clone(),
            numeric_f64_to_col_expr(col_id, val, data_type)?,
        )
    };

    let expr = match model.filter_op {
        NumberFilterOp::Equals => lhs.eq(rhs),
        NumberFilterOp::NotEqual => lhs.not_eq(rhs),
        NumberFilterOp::LessThan => lhs.lt(rhs),
        NumberFilterOp::LessThanOrEqual => lhs.lt_eq(rhs),
        NumberFilterOp::GreaterThan => lhs.gt(rhs),
        NumberFilterOp::GreaterThanOrEqual => lhs.gt_eq(rhs),
        NumberFilterOp::InRange => {
            let Some(val_to) = model.filter_to else {
                return Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: "number `inRange` filter requires `filterTo`".to_owned(),
                });
            };
            if !val_to.is_finite() {
                return Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: format!("non-finite numeric filter value `{val_to}`"),
                });
            }
            let (low, high) = if val <= val_to {
                (val, val_to)
            } else {
                (val_to, val)
            };
            if is_integer_type(data_type)
                && (!f64_fits_integer_exact(low, data_type)
                    || !f64_fits_integer_exact(high, data_type))
            {
                let col_f64 = cast(col_expr.clone(), DataType::Float64);
                col_f64.between(lit(low), lit(high))
            } else {
                let low_expr = numeric_f64_to_col_expr(col_id, low, data_type)?;
                let high_expr = numeric_f64_to_col_expr(col_id, high, data_type)?;
                col_expr.clone().between(low_expr, high_expr)
            }
        }
        NumberFilterOp::Blank | NumberFilterOp::NotBlank | NumberFilterOp::Empty => unreachable!(),
    };

    Ok(Some(expr))
}

fn compile_bigint_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    model: &BigIntFilterModel,
) -> Result<Option<Expr>> {
    match model.filter_op {
        NumberFilterOp::Blank => return Ok(Some(blank_expr(col_expr, data_type))),
        NumberFilterOp::NotBlank => return Ok(Some(not_blank_expr(col_expr, data_type))),
        NumberFilterOp::Empty => return Ok(None),
        _ => {}
    }

    let Some(val) = model.filter else {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!(
                "bigint filter `{:?}` requires a `filter` value",
                model.filter_op
            ),
        });
    };

    let rhs = numeric_i64_to_col_expr(col_id, val, data_type)?;

    let expr = match model.filter_op {
        NumberFilterOp::Equals => col_expr.clone().eq(rhs),
        NumberFilterOp::NotEqual => col_expr.clone().not_eq(rhs),
        NumberFilterOp::LessThan => col_expr.clone().lt(rhs),
        NumberFilterOp::LessThanOrEqual => col_expr.clone().lt_eq(rhs),
        NumberFilterOp::GreaterThan => col_expr.clone().gt(rhs),
        NumberFilterOp::GreaterThanOrEqual => col_expr.clone().gt_eq(rhs),
        NumberFilterOp::InRange => {
            let Some(val_to) = model.filter_to else {
                return Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: "bigint `inRange` filter requires `filterTo`".to_owned(),
                });
            };
            let (low, high) = if val <= val_to {
                (val, val_to)
            } else {
                (val_to, val)
            };
            let low_expr = numeric_i64_to_col_expr(col_id, low, data_type)?;
            let high_expr = numeric_i64_to_col_expr(col_id, high, data_type)?;
            col_expr.clone().between(low_expr, high_expr)
        }
        NumberFilterOp::Blank | NumberFilterOp::NotBlank | NumberFilterOp::Empty => unreachable!(),
    };

    Ok(Some(expr))
}

fn compile_date_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    model: &DateFilterModel,
    ctx: FilterCompileContext,
) -> Result<Option<Expr>> {
    match model.filter_op {
        DateFilterOp::Blank => return Ok(Some(blank_expr(col_expr, data_type))),
        DateFilterOp::NotBlank => return Ok(Some(not_blank_expr(col_expr, data_type))),
        DateFilterOp::Empty => return Ok(None),
        op if is_date_preset(op) => {
            let today = ctx.resolve_today()?;
            let (from_date, to_date) = resolve_date_preset_range(op, today, ctx.week_start_monday)?;
            return compile_half_open_date_range(col_id, col_expr, data_type, from_date, to_date)
                .map(Some);
        }
        _ => {}
    }

    let Some(date_from) = model.date_from.as_deref() else {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("date filter `{:?}` requires `dateFrom`", model.filter_op),
        });
    };

    let expr = match model.filter_op {
        DateFilterOp::InRange => {
            let Some(date_to) = model.date_to.as_deref() else {
                return Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: "date `inRange` filter requires `dateTo`".to_owned(),
                });
            };
            if matches!(data_type, DataType::Timestamp(_, _)) {
                let from_trimmed = date_from.trim();
                let to_trimmed = date_to.trim();
                if is_date_only_or_midnight(from_trimmed) && is_date_only_or_midnight(to_trimmed) {
                    let from_expr = cast(lit(extract_date_part(from_trimmed)), DataType::Date32);
                    let to_expr = cast(lit(extract_date_part(to_trimmed)), DataType::Date32);
                    cast(col_expr.clone(), DataType::Date32).between(from_expr, to_expr)
                } else {
                    let from_expr = cast(
                        lit(normalize_timestamp_str(from_trimmed)),
                        data_type.clone(),
                    );
                    let to_expr = cast(lit(normalize_timestamp_str(to_trimmed)), data_type.clone());
                    col_expr.clone().between(from_expr, to_expr)
                }
            } else {
                let (lhs, from_expr) =
                    date_comparison_operands(col_id, col_expr, data_type, date_from)?;
                let (_, to_expr) = date_comparison_operands(col_id, col_expr, data_type, date_to)?;
                lhs.between(from_expr, to_expr)
            }
        }
        DateFilterOp::Equals => {
            let (lhs, from_expr) =
                date_comparison_operands(col_id, col_expr, data_type, date_from)?;
            lhs.eq(from_expr)
        }
        DateFilterOp::NotEqual => {
            let (lhs, from_expr) =
                date_comparison_operands(col_id, col_expr, data_type, date_from)?;
            lhs.not_eq(from_expr)
        }
        DateFilterOp::LessThan => {
            let (lhs, from_expr) =
                date_comparison_operands(col_id, col_expr, data_type, date_from)?;
            lhs.lt(from_expr)
        }
        DateFilterOp::LessThanOrEqual => {
            let (lhs, from_expr) =
                date_comparison_operands(col_id, col_expr, data_type, date_from)?;
            lhs.lt_eq(from_expr)
        }
        DateFilterOp::GreaterThan => {
            let (lhs, from_expr) =
                date_comparison_operands(col_id, col_expr, data_type, date_from)?;
            lhs.gt(from_expr)
        }
        DateFilterOp::GreaterThanOrEqual => {
            let (lhs, from_expr) =
                date_comparison_operands(col_id, col_expr, data_type, date_from)?;
            lhs.gt_eq(from_expr)
        }
        _ => unreachable!(),
    };

    Ok(Some(expr))
}

fn is_date_preset(op: DateFilterOp) -> bool {
    matches!(
        op,
        DateFilterOp::Today
            | DateFilterOp::Yesterday
            | DateFilterOp::Tomorrow
            | DateFilterOp::ThisWeek
            | DateFilterOp::LastWeek
            | DateFilterOp::NextWeek
            | DateFilterOp::ThisMonth
            | DateFilterOp::LastMonth
            | DateFilterOp::NextMonth
            | DateFilterOp::ThisQuarter
            | DateFilterOp::LastQuarter
            | DateFilterOp::NextQuarter
            | DateFilterOp::ThisYear
            | DateFilterOp::LastYear
            | DateFilterOp::NextYear
            | DateFilterOp::YearToDate
            | DateFilterOp::Last7Days
            | DateFilterOp::Last30Days
            | DateFilterOp::Last90Days
            | DateFilterOp::Last6Months
            | DateFilterOp::Last12Months
            | DateFilterOp::Last24Months
    )
}

/// Resolves an AG Grid built-in date preset into a half-open `[from, to)` date interval.
fn resolve_date_preset_range(
    op: DateFilterOp,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<(NaiveDate, NaiveDate)> {
    let overflow = || Error::InvalidConfiguration("date preset calculation overflowed".to_owned());

    let add_days = |d: NaiveDate, n: u64| d.checked_add_days(Days::new(n)).ok_or_else(overflow);
    let sub_days = |d: NaiveDate, n: u64| d.checked_sub_days(Days::new(n)).ok_or_else(overflow);
    let add_months =
        |d: NaiveDate, n: u32| d.checked_add_months(Months::new(n)).ok_or_else(overflow);
    let sub_months =
        |d: NaiveDate, n: u32| d.checked_sub_months(Months::new(n)).ok_or_else(overflow);

    let tomorrow = add_days(today, 1)?;

    match op {
        DateFilterOp::Today => Ok((today, tomorrow)),
        DateFilterOp::Yesterday => Ok((sub_days(today, 1)?, today)),
        DateFilterOp::Tomorrow => Ok((tomorrow, add_days(today, 2)?)),
        DateFilterOp::ThisWeek | DateFilterOp::LastWeek | DateFilterOp::NextWeek => {
            let offset = if week_start_monday {
                today.weekday().num_days_from_monday()
            } else {
                today.weekday().num_days_from_sunday()
            };
            let this_week_start = sub_days(today, u64::from(offset))?;
            match op {
                DateFilterOp::ThisWeek => Ok((this_week_start, add_days(this_week_start, 7)?)),
                DateFilterOp::LastWeek => Ok((sub_days(this_week_start, 7)?, this_week_start)),
                DateFilterOp::NextWeek => {
                    let next_week_start = add_days(this_week_start, 7)?;
                    Ok((next_week_start, add_days(next_week_start, 7)?))
                }
                _ => unreachable!(),
            }
        }
        DateFilterOp::ThisMonth | DateFilterOp::LastMonth | DateFilterOp::NextMonth => {
            let this_month_start =
                NaiveDate::from_ymd_opt(today.year(), today.month(), 1).ok_or_else(overflow)?;
            match op {
                DateFilterOp::ThisMonth => Ok((this_month_start, add_months(this_month_start, 1)?)),
                DateFilterOp::LastMonth => Ok((sub_months(this_month_start, 1)?, this_month_start)),
                DateFilterOp::NextMonth => {
                    let next_month_start = add_months(this_month_start, 1)?;
                    Ok((next_month_start, add_months(next_month_start, 1)?))
                }
                _ => unreachable!(),
            }
        }
        DateFilterOp::ThisQuarter | DateFilterOp::LastQuarter | DateFilterOp::NextQuarter => {
            let quarter_start_month = ((today.month() - 1) / 3) * 3 + 1;
            let this_quarter_start = NaiveDate::from_ymd_opt(today.year(), quarter_start_month, 1)
                .ok_or_else(overflow)?;
            match op {
                DateFilterOp::ThisQuarter => {
                    Ok((this_quarter_start, add_months(this_quarter_start, 3)?))
                }
                DateFilterOp::LastQuarter => {
                    Ok((sub_months(this_quarter_start, 3)?, this_quarter_start))
                }
                DateFilterOp::NextQuarter => {
                    let next_quarter_start = add_months(this_quarter_start, 3)?;
                    Ok((next_quarter_start, add_months(next_quarter_start, 3)?))
                }
                _ => unreachable!(),
            }
        }
        DateFilterOp::ThisYear | DateFilterOp::LastYear | DateFilterOp::NextYear => {
            let this_year_start =
                NaiveDate::from_ymd_opt(today.year(), 1, 1).ok_or_else(overflow)?;
            let next_year_start =
                NaiveDate::from_ymd_opt(today.year() + 1, 1, 1).ok_or_else(overflow)?;
            match op {
                DateFilterOp::ThisYear => Ok((this_year_start, next_year_start)),
                DateFilterOp::LastYear => {
                    let last_year_start =
                        NaiveDate::from_ymd_opt(today.year() - 1, 1, 1).ok_or_else(overflow)?;
                    Ok((last_year_start, this_year_start))
                }
                DateFilterOp::NextYear => {
                    let year_after_next =
                        NaiveDate::from_ymd_opt(today.year() + 2, 1, 1).ok_or_else(overflow)?;
                    Ok((next_year_start, year_after_next))
                }
                _ => unreachable!(),
            }
        }
        DateFilterOp::YearToDate => {
            let this_year_start =
                NaiveDate::from_ymd_opt(today.year(), 1, 1).ok_or_else(overflow)?;
            Ok((this_year_start, tomorrow))
        }
        DateFilterOp::Last7Days => Ok((sub_days(today, 7)?, tomorrow)),
        DateFilterOp::Last30Days => Ok((sub_days(today, 30)?, tomorrow)),
        DateFilterOp::Last90Days => Ok((sub_days(today, 90)?, tomorrow)),
        DateFilterOp::Last6Months => Ok((sub_months(today, 6)?, tomorrow)),
        DateFilterOp::Last12Months => Ok((sub_months(today, 12)?, tomorrow)),
        DateFilterOp::Last24Months => Ok((sub_months(today, 24)?, tomorrow)),
        _ => unreachable!(),
    }
}

/// Compiles a half-open `[from_date, to_date)` predicate against Date, Timestamp, or Utf8 columns.
fn compile_half_open_date_range(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    from_date: NaiveDate,
    to_date: NaiveDate,
) -> Result<Expr> {
    let from_str = from_date.format("%Y-%m-%d").to_string();
    let to_str = to_date.format("%Y-%m-%d").to_string();

    match data_type {
        DataType::Date32 | DataType::Date64 => {
            let from_lit = cast(lit(from_str), data_type.clone());
            let to_lit = cast(lit(to_str), data_type.clone());
            Ok(col_expr
                .clone()
                .gt_eq(from_lit)
                .and(col_expr.clone().lt(to_lit)))
        }
        DataType::Timestamp(_, _) => {
            let from_lit = cast(lit(format!("{from_str}T00:00:00")), data_type.clone());
            let to_lit = cast(lit(format!("{to_str}T00:00:00")), data_type.clone());
            Ok(col_expr
                .clone()
                .gt_eq(from_lit)
                .and(col_expr.clone().lt(to_lit)))
        }
        dt if is_string_type(dt) => {
            let col_date = cast(col_expr.clone(), DataType::Date32);
            let from_lit = cast(lit(from_str), DataType::Date32);
            let to_lit = cast(lit(to_str), DataType::Date32);
            Ok(col_date.clone().gt_eq(from_lit).and(col_date.lt(to_lit)))
        }
        other => Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("date filter is not supported on column type {other:?}"),
        }),
    }
}

fn compile_boolean_filter(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    model: &BooleanFilterModel,
) -> Result<Option<Expr>> {
    let op = model.filter_op.unwrap_or(BooleanFilterOp::Equals);
    match op {
        BooleanFilterOp::Blank => Ok(Some(blank_expr(col_expr, data_type))),
        BooleanFilterOp::NotBlank => Ok(Some(not_blank_expr(col_expr, data_type))),
        BooleanFilterOp::Empty => Ok(None),
        BooleanFilterOp::True => Ok(Some(boolean_eq_expr(col_id, col_expr, data_type, true)?)),
        BooleanFilterOp::False => Ok(Some(boolean_eq_expr(col_id, col_expr, data_type, false)?)),
        BooleanFilterOp::Equals => {
            let Some(b) = model.filter else {
                return Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: "boolean `equals` filter requires a `filter` boolean value".to_owned(),
                });
            };
            Ok(Some(boolean_eq_expr(col_id, col_expr, data_type, b)?))
        }
        BooleanFilterOp::NotEqual => {
            let Some(b) = model.filter else {
                return Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: "boolean `notEqual` filter requires a `filter` boolean value"
                        .to_owned(),
                });
            };
            Ok(Some(!boolean_eq_expr(col_id, col_expr, data_type, b)?))
        }
    }
}

fn boolean_eq_expr(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    value: bool,
) -> Result<Expr> {
    if matches!(data_type, DataType::Boolean) {
        Ok(col_expr.clone().eq(lit(value)))
    } else if is_string_type(data_type) {
        Ok(lower(col_expr.clone()).eq(lit(if value { "true" } else { "false" })))
    } else {
        Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("boolean filter is not supported on column type {data_type:?}"),
        })
    }
}

fn blank_expr(col_expr: &Expr, data_type: &DataType) -> Expr {
    if is_string_type(data_type) {
        col_expr
            .clone()
            .is_null()
            .or(btrim(vec![col_expr.clone()]).eq(lit("")))
    } else {
        col_expr.clone().is_null()
    }
}

fn not_blank_expr(col_expr: &Expr, data_type: &DataType) -> Expr {
    if is_string_type(data_type) {
        col_expr
            .clone()
            .is_not_null()
            .and(btrim(vec![col_expr.clone()]).not_eq(lit("")))
    } else {
        col_expr.clone().is_not_null()
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

/// Normalizes an AG Grid date string (`"YYYY-MM-DD HH:mm:ss"` or `"YYYY-MM-DD"`) and builds
/// matching `(lhs_col_expr, rhs_literal_expr)` for the column's Arrow [`DataType`].
fn date_comparison_operands(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    raw_date: &str,
) -> Result<(Expr, Expr)> {
    let trimmed = raw_date.trim();
    match data_type {
        DataType::Date32 | DataType::Date64 => {
            let date_part = extract_date_part(trimmed);
            Ok((col_expr.clone(), cast(lit(date_part), data_type.clone())))
        }
        DataType::Timestamp(_, _) => {
            // If AG Grid sends a midnight timestamp (or date-only string), compare on Date32 if
            // the input has no non-zero time component, otherwise compare as the column's Timestamp.
            if is_date_only_or_midnight(trimmed) {
                let date_part = extract_date_part(trimmed);
                Ok((
                    cast(col_expr.clone(), DataType::Date32),
                    cast(lit(date_part), DataType::Date32),
                ))
            } else {
                let iso = normalize_timestamp_str(trimmed);
                Ok((col_expr.clone(), cast(lit(iso), data_type.clone())))
            }
        }
        dt if is_string_type(dt) => {
            // For ISO date strings stored in Utf8 columns, compare via Date32 when the filter
            // is a date / midnight value so "2024-01-15 00:00:00" matches "2024-01-15".
            let date_part = extract_date_part(trimmed);
            Ok((
                cast(col_expr.clone(), DataType::Date32),
                cast(lit(date_part), DataType::Date32),
            ))
        }
        other => Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("date filter is not supported on column type {other:?}"),
        }),
    }
}

fn extract_date_part(s: &str) -> &str {
    s.split([' ', 'T']).next().unwrap_or(s)
}

fn is_date_only_or_midnight(s: &str) -> bool {
    match s.split_once([' ', 'T']) {
        None => true,
        Some((_, time)) => {
            let time = time.trim_end_matches('Z');
            matches!(
                time,
                "00:00:00" | "00:00:00.000" | "00:00:00.000000" | "00:00"
            )
        }
    }
}

fn normalize_timestamp_str(s: &str) -> String {
    if s.contains(' ') && !s.contains('T') {
        s.replacen(' ', "T", 1)
    } else {
        s.to_owned()
    }
}

fn f64_fits_integer_exact(val: f64, data_type: &DataType) -> bool {
    if !val.is_finite() || val.fract() != 0.0 {
        return false;
    }
    match data_type {
        DataType::Int8 => (f64::from(i8::MIN)..=f64::from(i8::MAX)).contains(&val),
        DataType::Int16 => (f64::from(i16::MIN)..=f64::from(i16::MAX)).contains(&val),
        DataType::Int32 => (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&val),
        // 2^63 is exact in f64; i64::MAX rounds up to 2^63 so use an exclusive upper bound.
        DataType::Int64 => (-9223372036854775808.0..9223372036854775808.0).contains(&val),
        DataType::UInt8 => (0.0..=f64::from(u8::MAX)).contains(&val),
        DataType::UInt16 => (0.0..=f64::from(u16::MAX)).contains(&val),
        DataType::UInt32 => (0.0..=f64::from(u32::MAX)).contains(&val),
        // 2^64 is exact in f64; u64::MAX rounds up to 2^64 so use an exclusive upper bound.
        DataType::UInt64 => (0.0..18446744073709551616.0).contains(&val),
        _ => false,
    }
}

fn numeric_f64_to_col_expr(col_id: &str, value: f64, data_type: &DataType) -> Result<Expr> {
    if !value.is_finite() {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("non-finite numeric filter value `{value}`"),
        });
    }

    if is_integer_type(data_type) && !f64_fits_integer_exact(value, data_type) {
        return Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!(
                "numeric value `{value}` cannot be represented exactly as {data_type:?}"
            ),
        });
    }

    match data_type {
        DataType::Int8 => Ok(lit(value as i8)),
        DataType::Int16 => Ok(lit(value as i16)),
        DataType::Int32 => Ok(lit(value as i32)),
        DataType::Int64 => Ok(lit(value as i64)),
        DataType::UInt8 => Ok(lit(value as u8)),
        DataType::UInt16 => Ok(lit(value as u16)),
        DataType::UInt32 => Ok(lit(value as u32)),
        DataType::UInt64 => Ok(lit(value as u64)),
        DataType::Float16 | DataType::Float32 => Ok(cast(lit(value), data_type.clone())),
        DataType::Float64 => Ok(lit(value)),
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            Ok(cast(lit(value), data_type.clone()))
        }
        dt if is_string_type(dt) => Ok(lit(value.to_string())),
        other => Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("numeric filter is not supported on column type {other:?}"),
        }),
    }
}

fn numeric_i64_to_col_expr(col_id: &str, value: i64, data_type: &DataType) -> Result<Expr> {
    match data_type {
        DataType::Int8 => i8::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::Int16 => i16::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::Int32 => i32::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::Int64 => Ok(lit(value)),
        DataType::UInt8 => u8::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::UInt16 => u16::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::UInt32 => u32::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::UInt64 => u64::try_from(value)
            .map(lit)
            .map_err(|_| out_of_range(col_id, value, data_type)),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            Ok(cast(lit(value), data_type.clone()))
        }
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            Ok(cast(lit(value), data_type.clone()))
        }
        dt if is_string_type(dt) => Ok(lit(value.to_string())),
        other => Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("bigint filter is not supported on column type {other:?}"),
        }),
    }
}

fn out_of_range(col_id: &str, value: i64, data_type: &DataType) -> Error {
    Error::UnsupportedFilter {
        col_id: col_id.to_owned(),
        message: format!("integer value {value} is out of range for {data_type:?}"),
    }
}

/// Parses a string value (from a Set Filter or stringified GroupKey) into a DataFusion [`Expr`]
/// whose type matches `data_type`.
pub(crate) fn parse_string_to_col_expr(
    col_id: &str,
    raw: &str,
    data_type: &DataType,
) -> Result<Expr> {
    let trimmed = raw.trim();
    match data_type {
        DataType::Utf8 => Ok(lit(raw)),
        DataType::LargeUtf8 => Ok(lit(ScalarValue::LargeUtf8(Some(raw.to_owned())))),
        DataType::Utf8View => Ok(lit(ScalarValue::Utf8View(Some(raw.to_owned())))),
        DataType::Boolean => {
            let b = parse_bool(trimmed).ok_or_else(|| Error::UnsupportedFilter {
                col_id: col_id.to_owned(),
                message: format!("cannot parse `{raw}` as boolean"),
            })?;
            Ok(lit(b))
        }
        DataType::Int8 => trimmed
            .parse::<i8>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::Int16 => trimmed
            .parse::<i16>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::Int32 => trimmed
            .parse::<i32>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::Int64 => trimmed
            .parse::<i64>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::UInt8 => trimmed
            .parse::<u8>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::UInt16 => trimmed
            .parse::<u16>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::UInt32 => trimmed
            .parse::<u32>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::UInt64 => trimmed
            .parse::<u64>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::Float32 => trimmed
            .parse::<f32>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::Float64 => trimmed
            .parse::<f64>()
            .map(lit)
            .map_err(|e| parse_err(col_id, raw, data_type, e)),
        DataType::Float16 | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            Ok(cast(lit(trimmed), data_type.clone()))
        }
        DataType::Date32 | DataType::Date64 => {
            let date_part = extract_date_part(trimmed);
            Ok(cast(lit(date_part), data_type.clone()))
        }
        DataType::Timestamp(_, _) => {
            let iso = normalize_timestamp_str(trimmed);
            Ok(cast(lit(iso), data_type.clone()))
        }
        _ => Ok(cast(lit(raw), data_type.clone())),
    }
}

fn parse_bool(s: &str) -> Option<bool> {
    match s.to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

fn parse_err(col_id: &str, raw: &str, data_type: &DataType, err: impl std::fmt::Display) -> Error {
    Error::UnsupportedFilter {
        col_id: col_id.to_owned(),
        message: format!("cannot parse `{raw}` as {data_type:?}: {err}"),
    }
}
