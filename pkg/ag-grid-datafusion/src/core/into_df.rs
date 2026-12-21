//! Translation from normalized [`Request`] to DataFusion [`LogicalPlan`]s and execution.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::{
    common::ScalarValue,
    functions_aggregate::expr_fn::{avg, count, first_value, last_value, max, min, sum},
    logical_expr::{
        ExprFunctionExt, LogicalPlan, LogicalPlanBuilder, SortExpr, expr::NullTreatment,
        expr_fn::when,
    },
    prelude::{DataFrame, Expr, lit},
};
use serde_json::Value;

use crate::core::into_wire::record_batches_to_json_rows;
use crate::core::{AggFunc, Aggregation, GroupBy, Request, Response, Sort};
use crate::error::{Error, Result};
use crate::filter::{
    compile_filter, compile_group_key_filter, lookup_column_type, resolve_col_name, unqualified_col,
};

/// Default separator between pivot values and value column IDs (`serverSidePivotResultFieldSeparator`).
const PIVOT_SEPARATOR: &str = "_";

impl Request {
    /// Executes this normalized [`Request`] against `df`, returning a normalized [`Response`].
    pub async fn execute(&self, df: DataFrame) -> Result<Response> {
        let (state, base_plan) = df.into_parts();
        let (rows_lp, pivot_fields, gt_lp) = if self.is_pivoting() {
            let tuples_lp = pivot_tuples_plan(base_plan.clone(), self)?;
            let tuples = DataFrame::new(state.clone(), tuples_lp).collect().await?;
            let (rows_lp, fields) = pivot_rows_plan(base_plan.clone(), self, &tuples)?;
            let gt_lp = pivot_grand_total_plan(base_plan.clone(), self, &tuples)?;
            (rows_lp, Some(fields), gt_lp)
        } else {
            let rows_lp = rows_plan(base_plan.clone(), self)?;
            let gt_lp = grand_total_plan(base_plan.clone(), self)?;
            (rows_lp, None, gt_lp)
        };

        let count_lp = count_plan(base_plan, self)?;
        let batches = DataFrame::new(state.clone(), rows_lp).collect().await?;
        let total = DataFrame::new(state.clone(), count_lp).count().await?;
        let gt_batches = match gt_lp {
            Some(lp) => Some(DataFrame::new(state, lp).collect().await?),
            None => None,
        };

        Ok(Response::from_batches(
            batches,
            Some(total),
            pivot_fields,
            gt_batches,
        ))
    }
}

fn rows_plan(plan: LogicalPlan, norm: &Request) -> Result<LogicalPlan> {
    let plan = prepare_plan(plan, norm, true)?;
    let mut plan = build_non_pivot_base(plan, norm)?;

    plan = apply_sort_and_tiebreakers(
        plan,
        &norm.sort,
        &norm.col_id_map,
        norm.is_grouping(),
        norm.active_group_col(),
    )?;

    apply_limit(plan, norm.skip, norm.fetch)
}

fn count_plan(plan: LogicalPlan, norm: &Request) -> Result<LogicalPlan> {
    let plan = prepare_plan(plan, norm, true)?;

    match &norm.group_by {
        Some(GroupBy {
            group_col: Some(group_col),
            pivot_cols,
            ..
        }) if !pivot_cols.is_empty() => Ok(LogicalPlanBuilder::from(plan)
            .project(vec![unqualified_col(group_col)])?
            .distinct()?
            .build()?),
        Some(GroupBy {
            group_col: None,
            pivot_cols,
            aggregations,
            ..
        }) if !pivot_cols.is_empty() => {
            if aggregations.is_empty() {
                Ok(LogicalPlanBuilder::from(plan).limit(0, Some(0))?.build()?)
            } else {
                let aggr_exprs = build_deduped_aggr_exprs(aggregations, &HashSet::new())?;
                Ok(LogicalPlanBuilder::from(plan)
                    .aggregate(Vec::<Expr>::new(), aggr_exprs)?
                    .build()?)
            }
        }
        None | Some(_) => build_non_pivot_base(plan, norm),
    }
}

fn grand_total_plan(plan: LogicalPlan, norm: &Request) -> Result<Option<LogicalPlan>> {
    let aggregations = match &norm.group_by {
        Some(GroupBy {
            aggregations,
            grand_total: true,
            ..
        }) if !aggregations.is_empty() => aggregations.as_slice(),
        _ => return Ok(None),
    };

    let plan = prepare_plan(plan, norm, false)?;
    let gt_aggrs = build_deduped_aggr_exprs(aggregations, &HashSet::new())?;
    let gt_plan = LogicalPlanBuilder::from(plan)
        .aggregate(Vec::<Expr>::new(), gt_aggrs)?
        .build()?;
    Ok(Some(gt_plan))
}

fn pivot_tuples_plan(plan: LogicalPlan, norm: &Request) -> Result<LogicalPlan> {
    let pivot_cols = match &norm.group_by {
        Some(GroupBy { pivot_cols, .. }) if !pivot_cols.is_empty() => pivot_cols,
        _ => {
            return Err(Error::InvalidConfiguration(
                "pivot_tuples requires pivotCols to be non-empty".to_owned(),
            ));
        }
    };

    let plan = prepare_plan(plan, norm, false)?;
    let pivot_exprs: Vec<Expr> = pivot_cols.iter().map(|c| unqualified_col(c)).collect();
    let pivot_sort_exprs: Vec<SortExpr> = pivot_exprs
        .iter()
        .map(|expr| SortExpr::new(expr.clone(), true, false))
        .collect();

    Ok(LogicalPlanBuilder::from(plan)
        .project(pivot_exprs)?
        .distinct()?
        .sort(pivot_sort_exprs)?
        .build()?)
}

fn pivot_rows_plan(
    plan: LogicalPlan,
    norm: &Request,
    pivot_tuples: &[RecordBatch],
) -> Result<(LogicalPlan, Vec<String>)> {
    let (group_col, pivot_cols, aggregations) = match &norm.group_by {
        Some(GroupBy {
            group_col,
            pivot_cols,
            aggregations,
            ..
        }) if !pivot_cols.is_empty() => (
            group_col.as_deref(),
            pivot_cols.as_slice(),
            aggregations.as_slice(),
        ),
        _ => {
            return Err(Error::InvalidConfiguration(
                "pivot_rows requires pivotMode=true and non-empty pivotCols".to_owned(),
            ));
        }
    };

    let plan = prepare_plan(plan, norm, true)?;

    if aggregations.is_empty() {
        let plan = if let Some(group_col) = group_col {
            let distinct_plan = LogicalPlanBuilder::from(plan)
                .project(vec![unqualified_col(group_col)])?
                .distinct()?
                .build()?;
            apply_sort_and_tiebreakers(
                distinct_plan,
                &norm.sort,
                &norm.col_id_map,
                true,
                Some(group_col),
            )?
        } else {
            LogicalPlanBuilder::from(plan).limit(0, Some(0))?.build()?
        };

        return Ok((apply_limit(plan, norm.skip, norm.fetch)?, Vec::new()));
    }

    let (pivot_result_fields, pivot_aggr_exprs) =
        build_pivot_aggr_exprs(pivot_cols, aggregations, pivot_tuples, group_col)?;

    let plan = if pivot_aggr_exprs.is_empty() && group_col.is_none() {
        LogicalPlanBuilder::from(plan).limit(0, Some(0))?.build()?
    } else {
        let group_exprs = match group_col {
            Some(group_col) => vec![unqualified_col(group_col)],
            None => Vec::new(),
        };
        let agg_plan = LogicalPlanBuilder::from(plan)
            .aggregate(group_exprs, pivot_aggr_exprs)?
            .build()?;
        apply_sort_and_tiebreakers(agg_plan, &norm.sort, &norm.col_id_map, true, group_col)?
    };

    Ok((
        apply_limit(plan, norm.skip, norm.fetch)?,
        pivot_result_fields,
    ))
}

fn pivot_grand_total_plan(
    plan: LogicalPlan,
    norm: &Request,
    pivot_tuples: &[RecordBatch],
) -> Result<Option<LogicalPlan>> {
    let (pivot_cols, aggregations) = match &norm.group_by {
        Some(GroupBy {
            pivot_cols,
            aggregations,
            grand_total: true,
            ..
        }) if !pivot_cols.is_empty() && !aggregations.is_empty() => {
            (pivot_cols.as_slice(), aggregations.as_slice())
        }
        _ => return Ok(None),
    };

    let plan = prepare_plan(plan, norm, false)?;
    let (_, pivot_aggr_exprs) =
        build_pivot_aggr_exprs(pivot_cols, aggregations, pivot_tuples, None)?;
    if pivot_aggr_exprs.is_empty() {
        return Ok(None);
    }

    let gt_plan = LogicalPlanBuilder::from(plan)
        .aggregate(Vec::<Expr>::new(), pivot_aggr_exprs)?
        .build()?;
    Ok(Some(gt_plan))
}

fn apply_limit(plan: LogicalPlan, skip: usize, fetch: Option<usize>) -> Result<LogicalPlan> {
    if skip > 0 || fetch.is_some() {
        Ok(LogicalPlanBuilder::from(plan).limit(skip, fetch)?.build()?)
    } else {
        Ok(plan)
    }
}

/// Validates schema references for `norm` and applies the base filter (and optional group-key
/// drill-down filter) to `plan`.
fn prepare_plan(
    mut plan: LogicalPlan,
    norm: &Request,
    apply_group_keys: bool,
) -> Result<LogicalPlan> {
    let schema = Arc::clone(plan.schema());

    if let Some(group_col) = norm.active_group_col() {
        let _ = lookup_column_type(&schema, group_col)?;
    }

    if let Some(GroupBy {
        pivot_cols,
        aggregations,
        grand_total,
        group_col,
    }) = &norm.group_by
    {
        for pivot_col in pivot_cols {
            let _ = lookup_column_type(&schema, pivot_col)?;
        }
        if !pivot_cols.is_empty() || group_col.is_none() || *grand_total {
            for agg in aggregations {
                let _ = lookup_column_type(&schema, &agg.col_name)?;
            }
        }
    }

    if let Some(ref filter) = norm.filter {
        let predicate = compile_filter(filter, &schema, &norm.col_id_map)?;
        plan = LogicalPlanBuilder::from(plan).filter(predicate)?.build()?;
    }

    if apply_group_keys && !norm.group_filters.is_empty() {
        let mut group_preds = Vec::with_capacity(norm.group_filters.len());
        for (col_name, key) in &norm.group_filters {
            group_preds.push(compile_group_key_filter(col_name, key, &schema)?);
        }
        if let Some(pred) = group_preds.into_iter().reduce(Expr::and) {
            plan = LogicalPlanBuilder::from(plan).filter(pred)?.build()?;
        }
    }

    Ok(plan)
}

fn build_non_pivot_base(plan: LogicalPlan, norm: &Request) -> Result<LogicalPlan> {
    match &norm.group_by {
        None => Ok(plan),
        Some(GroupBy {
            group_col: Some(group_col),
            aggregations,
            ..
        }) => {
            let schema = Arc::clone(plan.schema());
            for agg in aggregations {
                let _ = lookup_column_type(&schema, &agg.col_name)?;
            }
            let mut seen_aliases = HashSet::new();
            seen_aliases.insert(group_col.clone());
            let aggr_exprs = build_deduped_aggr_exprs(aggregations, &seen_aliases)?;

            Ok(LogicalPlanBuilder::from(plan)
                .aggregate(vec![unqualified_col(group_col)], aggr_exprs)?
                .build()?)
        }
        Some(GroupBy {
            group_col: None,
            aggregations,
            ..
        }) => {
            if !aggregations.is_empty() {
                let aggr_exprs = build_deduped_aggr_exprs(aggregations, &HashSet::new())?;
                Ok(LogicalPlanBuilder::from(plan)
                    .aggregate(Vec::<Expr>::new(), aggr_exprs)?
                    .build()?)
            } else {
                Ok(LogicalPlanBuilder::from(plan).limit(0, Some(0))?.build()?)
            }
        }
    }
}

fn build_pivot_aggr_exprs(
    pivot_col_names: &[String],
    aggregations: &[Aggregation],
    tuple_batches: &[RecordBatch],
    active_group_col: Option<&str>,
) -> Result<(Vec<String>, Vec<Expr>)> {
    let tuple_json_rows = record_batches_to_json_rows(tuple_batches)?;

    let mut pivot_result_fields = Vec::new();
    let mut pivot_aggr_exprs = Vec::new();
    let mut seen_aliases = HashSet::new();
    if let Some(group_col) = active_group_col {
        seen_aliases.insert(group_col.to_owned());
    }

    let mut json_row_offset = 0;
    for batch in tuple_batches {
        for row_idx in 0..batch.num_rows() {
            let json_row = &tuple_json_rows[json_row_offset + row_idx];
            let mut segments = Vec::with_capacity(pivot_col_names.len());
            let mut tuple_preds = Vec::with_capacity(pivot_col_names.len());

            for (col_idx, col_name) in pivot_col_names.iter().enumerate() {
                let scalar = ScalarValue::try_from_array(batch.column(col_idx), row_idx)?;
                let segment = if scalar.is_null() {
                    "null".to_owned()
                } else {
                    match json_row.get(col_name) {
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

            let prefix = segments.join(PIVOT_SEPARATOR);
            let cond = tuple_preds.into_iter().reduce(Expr::and).ok_or_else(|| {
                Error::InvalidConfiguration("pivotCols must not be empty".to_owned())
            })?;

            for agg in aggregations {
                let field_key = format!("{prefix}{PIVOT_SEPARATOR}{}", agg.id);
                if !seen_aliases.insert(field_key.clone()) {
                    continue;
                }

                let masked = when(cond.clone(), unqualified_col(&agg.col_name)).end()?;
                let agg_expr =
                    build_agg_expr_with_options(agg.func, masked, true)?.alias(&field_key);
                pivot_result_fields.push(field_key);
                pivot_aggr_exprs.push(agg_expr);
            }
        }
        json_row_offset += batch.num_rows();
    }

    Ok((pivot_result_fields, pivot_aggr_exprs))
}

fn apply_sort_and_tiebreakers(
    plan: LogicalPlan,
    sort: &[Sort],
    col_id_map: &HashMap<String, String>,
    is_grouping: bool,
    active_group_col: Option<&str>,
) -> Result<LogicalPlan> {
    let schema = Arc::clone(plan.schema());
    let mut sort_exprs = Vec::with_capacity(sort.len() + 1);
    let mut sorted_cols: HashSet<&str> = HashSet::new();

    for item in sort {
        let col = resolve_col_name(item.col(), &schema, col_id_map);
        if schema.field_with_unqualified_name(col).is_err() {
            if is_grouping {
                // When grouping/pivoting, AG Grid may retain sort state on non-aggregated columns.
                continue;
            }
            return Err(Error::UnknownColumn(col.to_owned()));
        }

        sorted_cols.insert(col);
        sort_exprs.push(SortExpr::new(unqualified_col(col), item.is_asc(), false));
    }

    if let Some(group_col) = active_group_col
        && !sorted_cols.contains(group_col)
    {
        sort_exprs.push(SortExpr::new(unqualified_col(group_col), true, false));
    }

    if sort_exprs.is_empty() {
        return Ok(plan);
    }

    Ok(LogicalPlanBuilder::from(plan).sort(sort_exprs)?.build()?)
}

fn build_deduped_aggr_exprs(
    aggregations: &[Aggregation],
    reserved: &HashSet<String>,
) -> Result<Vec<Expr>> {
    let mut seen = reserved.clone();
    let mut exprs = Vec::with_capacity(aggregations.len());
    for agg in aggregations {
        if !seen.insert(agg.col_name.clone()) {
            continue;
        }
        let col_expr = unqualified_col(&agg.col_name);
        exprs.push(build_agg_expr_with_options(agg.func, col_expr, false)?.alias(&agg.col_name));
    }
    Ok(exprs)
}

fn build_agg_expr_with_options(
    func: AggFunc,
    input_expr: Expr,
    ignore_nulls_for_first_last: bool,
) -> Result<Expr> {
    let agg = match func {
        AggFunc::Sum => sum(input_expr),
        AggFunc::Avg => avg(input_expr),
        AggFunc::Min => min(input_expr),
        AggFunc::Max => max(input_expr),
        AggFunc::Count => count(input_expr),
        AggFunc::First => {
            let expr = first_value(input_expr, vec![]);
            if ignore_nulls_for_first_last {
                expr.null_treatment(NullTreatment::IgnoreNulls).build()?
            } else {
                expr
            }
        }
        AggFunc::Last => {
            let expr = last_value(input_expr, vec![]);
            if ignore_nulls_for_first_last {
                expr.null_treatment(NullTreatment::IgnoreNulls).build()?
            } else {
                expr
            }
        }
    };
    Ok(agg)
}
