//! Conversion and validation from [`RequestJson`] into normalized [`Request`].

use std::collections::HashMap;

use chrono::{Datelike, Days, Months, NaiveDate, Utc};

use crate::core::{AggFunc, Aggregation, CmpOp, Filter, GroupBy, Request, Scalar, Sort, TextOp};
use crate::error::{Error, Result};
use crate::wire::{
    AdvancedFilterNode, BigIntFilterModel, BooleanFilterModel, BooleanFilterOp, ColumnFilter,
    ColumnVO, CombinedColumnFilter, DateComparisonOp, DateFilterModel, DateFilterOp, DatePreset,
    FilterModelRepr, GroupKey, LogicalOperator, MultiColumnFilter, NumberFilterModel,
    NumberFilterOp, RequestJson, SetAdvancedFilterOp, SimpleColumnFilter, SortDirection,
    TextFilterModel, TextFilterOp,
};

/// AG Grid's synthetic Auto Group Column identifier.
const AG_GRID_AUTO_COLUMN: &str = "ag-Grid-AutoColumn";

impl Request {
    /// Validates and normalizes a wire [`RequestJson`] into an owned [`Request`].
    pub fn from_wire(request: &RequestJson) -> Result<Self> {
        Self::from_wire_with_today(request, Utc::now().date_naive())
    }

    pub(crate) fn from_wire_with_today(request: &RequestJson, today: NaiveDate) -> Result<Self> {
        if let (Some(start), Some(end)) = (request.start_row, request.end_row)
            && end < start
        {
            return Err(Error::InvalidRowRange {
                start_row: request.start_row,
                end_row: request.end_row,
            });
        }

        if request.group_keys.len() > request.row_group_cols.len() {
            return Err(Error::InvalidGroupKeys {
                group_keys_len: request.group_keys.len(),
                row_group_cols_len: request.row_group_cols.len(),
            });
        }

        let mut col_id_map: HashMap<String, String> = HashMap::new();
        for col in request
            .row_group_cols
            .iter()
            .chain(request.value_cols.iter())
            .chain(request.pivot_cols.iter())
        {
            let resolved = col.col_name();
            if col.id.as_str() != resolved {
                col_id_map.insert(col.id.clone(), resolved.to_owned());
            }
        }

        let group_filters: Vec<(String, Scalar)> = request
            .group_keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                let col_name = request.row_group_cols[i].col_name().to_owned();
                let key = match key {
                    GroupKey::Null => Scalar::Null,
                    GroupKey::Bool(b) => Scalar::Bool(*b),
                    GroupKey::Int(n) => Scalar::Int(*n),
                    GroupKey::Float(n) => Scalar::Float(*n),
                    GroupKey::String(s) => Scalar::String(s.clone()),
                };
                (col_name, key)
            })
            .collect();

        let active_group_col = request
            .row_group_cols
            .get(request.group_keys.len())
            .map(|c| c.col_name().to_owned());

        let grand_total = request.needs_grand_total && request.group_keys.is_empty();

        // Keep original col_id so schema-direct matches take precedence over aliases
        // (e.g. a generated pivot column or real column sharing an id with a mapped ColumnVO).
        let sort = request
            .sort_model
            .iter()
            .filter_map(|item| {
                let col = if item.col_id == AG_GRID_AUTO_COLUMN {
                    active_group_col.as_deref()?
                } else {
                    item.col_id.as_str()
                };
                Some(match item.sort {
                    SortDirection::Asc => Sort::Asc(col.to_owned()),
                    SortDirection::Desc => Sort::Desc(col.to_owned()),
                })
            })
            .collect();

        let group_by = if request.pivot_mode {
            Some(GroupBy {
                group_col: active_group_col,
                pivot_cols: request
                    .pivot_cols
                    .iter()
                    .map(|c| c.col_name().to_owned())
                    .collect(),
                aggregations: parse_aggregations(&request.value_cols)?,
                grand_total,
            })
        } else if let Some(group_col) = active_group_col {
            Some(GroupBy {
                group_col: Some(group_col),
                pivot_cols: Vec::new(),
                aggregations: parse_aggregations(&request.value_cols)?,
                grand_total,
            })
        } else {
            None
        };

        let filter = match request.filter_model.as_ref().filter(|fm| !fm.is_empty()) {
            Some(fm) => normalize_filter_model(&fm.0, today, true)?,
            None => None,
        };

        let skip = request.start_row.unwrap_or(0);
        let fetch = request.end_row.map(|end| end - skip);

        Ok(Self {
            col_id_map,
            filter,
            group_filters,
            sort,
            skip,
            fetch,
            group_by,
        })
    }
}

fn parse_aggregations(value_cols: &[ColumnVO]) -> Result<Vec<Aggregation>> {
    let mut aggregations = Vec::with_capacity(value_cols.len());
    for col in value_cols {
        let Some(agg_name) = col.agg_func.as_deref() else {
            continue;
        };
        let func = match agg_name.to_ascii_lowercase().as_str() {
            "sum" => AggFunc::Sum,
            "avg" => AggFunc::Avg,
            "min" => AggFunc::Min,
            "max" => AggFunc::Max,
            "count" => AggFunc::Count,
            "first" => AggFunc::First,
            "last" => AggFunc::Last,
            other => return Err(Error::UnsupportedAggFunc(other.to_owned())),
        };
        aggregations.push(Aggregation {
            id: col.id.clone(),
            col_name: col.col_name().to_owned(),
            func,
        });
    }
    Ok(aggregations)
}

fn normalize_filter_model(
    repr: &FilterModelRepr,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<Option<Filter>> {
    match repr {
        FilterModelRepr::Columns(columns) => {
            let mut col_ids: Vec<&String> = columns.keys().collect();
            col_ids.sort();
            let mut filters = Vec::with_capacity(col_ids.len());
            for col_id in col_ids {
                if let Some(f) =
                    normalize_column_filter(col_id, &columns[col_id], today, week_start_monday)?
                {
                    filters.push(f);
                }
            }
            Ok(combine_and(filters))
        }
        FilterModelRepr::Advanced(node) => {
            normalize_advanced_filter(node, today, week_start_monday)
        }
    }
}

fn normalize_column_filter(
    col_id: &str,
    filter: &ColumnFilter,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<Option<Filter>> {
    match filter {
        ColumnFilter::Combined(c) => normalize_combined_filter(col_id, c, today, week_start_monday),
        ColumnFilter::Multi(m) => normalize_multi_filter(col_id, m, today, week_start_monday),
        ColumnFilter::Set(s) => Ok(Some(Filter::In {
            col: col_id.to_owned(),
            values: s.values.clone(),
            negated: false,
        })),
        ColumnFilter::Simple(s) => normalize_simple_filter(col_id, s, today, week_start_monday),
    }
}

fn normalize_combined_filter(
    col_id: &str,
    combined: &CombinedColumnFilter,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<Option<Filter>> {
    let mut filters = Vec::with_capacity(combined.conditions.len());
    for cond in &combined.conditions {
        if let Some(f) = normalize_simple_filter(col_id, cond, today, week_start_monday)? {
            filters.push(f);
        }
    }
    Ok(match combined.operator {
        LogicalOperator::And => combine_and(filters),
        LogicalOperator::Or => combine_or(filters),
    })
}

fn normalize_multi_filter(
    col_id: &str,
    multi: &MultiColumnFilter,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<Option<Filter>> {
    let Some(models) = &multi.filter_models else {
        return Ok(None);
    };
    let mut filters = Vec::new();
    for child in models.iter().flatten() {
        if let Some(f) = normalize_column_filter(col_id, child, today, week_start_monday)? {
            filters.push(f);
        }
    }
    Ok(combine_and(filters))
}

fn normalize_advanced_filter(
    node: &AdvancedFilterNode,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<Option<Filter>> {
    match node {
        AdvancedFilterNode::Join(join) => {
            let mut filters = Vec::with_capacity(join.conditions.len());
            for child in &join.conditions {
                if let Some(f) = normalize_advanced_filter(child, today, week_start_monday)? {
                    filters.push(f);
                }
            }
            Ok(match join.join_type {
                LogicalOperator::And => combine_and(filters),
                LogicalOperator::Or => combine_or(filters),
            })
        }
        AdvancedFilterNode::Text(f) | AdvancedFilterNode::Object(f) => {
            let model = TextFilterModel {
                filter_op: f.filter_op,
                filter: f.filter.clone(),
                filter_to: None,
            };
            normalize_simple_filter(
                &f.col_id,
                &SimpleColumnFilter::Text(model),
                today,
                week_start_monday,
            )
        }
        AdvancedFilterNode::Number(f) => {
            let model = NumberFilterModel {
                filter_op: f.filter_op,
                filter: f.filter,
                filter_to: None,
            };
            normalize_simple_filter(
                &f.col_id,
                &SimpleColumnFilter::Number(model),
                today,
                week_start_monday,
            )
        }
        AdvancedFilterNode::BigInt(f) => {
            let model = BigIntFilterModel {
                filter_op: f.filter_op,
                filter: f.filter,
                filter_to: None,
            };
            normalize_simple_filter(
                &f.col_id,
                &SimpleColumnFilter::BigInt(model),
                today,
                week_start_monday,
            )
        }
        AdvancedFilterNode::Date(f)
        | AdvancedFilterNode::DateString(f)
        | AdvancedFilterNode::DateTime(f)
        | AdvancedFilterNode::DateTimeString(f) => {
            let model = DateFilterModel {
                filter_op: f.filter_op,
                date_from: f.filter.clone(),
                date_to: f.date_to.clone(),
            };
            normalize_simple_filter(
                &f.col_id,
                &SimpleColumnFilter::Date(model),
                today,
                week_start_monday,
            )
        }
        AdvancedFilterNode::Boolean(f) => {
            let model = BooleanFilterModel {
                filter_op: Some(f.filter_op),
                filter: None,
            };
            normalize_simple_filter(
                &f.col_id,
                &SimpleColumnFilter::Boolean(model),
                today,
                week_start_monday,
            )
        }
        AdvancedFilterNode::Set(f) => Ok(Some(Filter::In {
            col: f.col_id.clone(),
            values: f.values.clone(),
            negated: matches!(f.filter_op, SetAdvancedFilterOp::IsNoneOf),
        })),
    }
}

fn normalize_simple_filter(
    col_id: &str,
    simple: &SimpleColumnFilter,
    today: NaiveDate,
    week_start_monday: bool,
) -> Result<Option<Filter>> {
    let col = || col_id.to_owned();

    match simple {
        SimpleColumnFilter::Text(m) => {
            let need = || {
                m.filter.clone().ok_or_else(|| Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: format!("text filter `{:?}` requires a `filter` value", m.filter_op),
                })
            };
            Ok(match m.filter_op {
                TextFilterOp::Empty => None,
                TextFilterOp::Blank => Some(Filter::IsBlank(col())),
                TextFilterOp::NotBlank => Some(Filter::Not(Box::new(Filter::IsBlank(col())))),
                TextFilterOp::Equals => Some(Filter::Text {
                    col: col(),
                    op: TextOp::Eq,
                    value: need()?,
                }),
                TextFilterOp::NotEqual => Some(Filter::Not(Box::new(Filter::Text {
                    col: col(),
                    op: TextOp::Eq,
                    value: need()?,
                }))),
                TextFilterOp::Contains => Some(Filter::Text {
                    col: col(),
                    op: TextOp::Contains,
                    value: need()?,
                }),
                TextFilterOp::NotContains => Some(Filter::Not(Box::new(Filter::Text {
                    col: col(),
                    op: TextOp::Contains,
                    value: need()?,
                }))),
                TextFilterOp::StartsWith => Some(Filter::Text {
                    col: col(),
                    op: TextOp::StartsWith,
                    value: need()?,
                }),
                TextFilterOp::EndsWith => Some(Filter::Text {
                    col: col(),
                    op: TextOp::EndsWith,
                    value: need()?,
                }),
            })
        }
        SimpleColumnFilter::Number(m) => {
            let need_f64 = |v: Option<f64>, msg: &str| -> Result<f64> {
                let val = v.ok_or_else(|| Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: msg.to_owned(),
                })?;
                if !val.is_finite() {
                    return Err(Error::UnsupportedFilter {
                        col_id: col_id.to_owned(),
                        message: format!("non-finite numeric filter value `{val}`"),
                    });
                }
                Ok(val)
            };
            let need = || {
                need_f64(
                    m.filter,
                    &format!(
                        "number filter `{:?}` requires a `filter` value",
                        m.filter_op
                    ),
                )
            };
            let cmp = |op| -> Result<Option<Filter>> {
                Ok(Some(Filter::Cmp {
                    col: col(),
                    op,
                    val: Scalar::Float(need()?),
                }))
            };
            match m.filter_op {
                NumberFilterOp::Empty => Ok(None),
                NumberFilterOp::Blank => Ok(Some(Filter::IsBlank(col()))),
                NumberFilterOp::NotBlank => Ok(Some(Filter::Not(Box::new(Filter::IsBlank(col()))))),
                NumberFilterOp::Equals => cmp(CmpOp::Eq),
                NumberFilterOp::NotEqual => cmp(CmpOp::Ne),
                NumberFilterOp::LessThan => cmp(CmpOp::Lt),
                NumberFilterOp::LessThanOrEqual => cmp(CmpOp::Le),
                NumberFilterOp::GreaterThan => cmp(CmpOp::Gt),
                NumberFilterOp::GreaterThanOrEqual => cmp(CmpOp::Ge),
                NumberFilterOp::InRange => {
                    let a = need()?;
                    let b = need_f64(m.filter_to, "number `inRange` filter requires `filterTo`")?;
                    let (low, high) = if a <= b { (a, b) } else { (b, a) };
                    Ok(Some(Filter::Between {
                        col: col(),
                        low: Scalar::Float(low),
                        high: Scalar::Float(high),
                    }))
                }
            }
        }
        SimpleColumnFilter::BigInt(m) => {
            let need = || {
                m.filter.ok_or_else(|| Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: format!(
                        "bigint filter `{:?}` requires a `filter` value",
                        m.filter_op
                    ),
                })
            };
            let cmp = |op| -> Result<Option<Filter>> {
                Ok(Some(Filter::Cmp {
                    col: col(),
                    op,
                    val: Scalar::Int(need()?),
                }))
            };
            match m.filter_op {
                NumberFilterOp::Empty => Ok(None),
                NumberFilterOp::Blank => Ok(Some(Filter::IsBlank(col()))),
                NumberFilterOp::NotBlank => Ok(Some(Filter::Not(Box::new(Filter::IsBlank(col()))))),
                NumberFilterOp::Equals => cmp(CmpOp::Eq),
                NumberFilterOp::NotEqual => cmp(CmpOp::Ne),
                NumberFilterOp::LessThan => cmp(CmpOp::Lt),
                NumberFilterOp::LessThanOrEqual => cmp(CmpOp::Le),
                NumberFilterOp::GreaterThan => cmp(CmpOp::Gt),
                NumberFilterOp::GreaterThanOrEqual => cmp(CmpOp::Ge),
                NumberFilterOp::InRange => {
                    let a = need()?;
                    let b = m.filter_to.ok_or_else(|| Error::UnsupportedFilter {
                        col_id: col_id.to_owned(),
                        message: "bigint `inRange` filter requires `filterTo`".to_owned(),
                    })?;
                    let (low, high) = if a <= b { (a, b) } else { (b, a) };
                    Ok(Some(Filter::Between {
                        col: col(),
                        low: Scalar::Int(low),
                        high: Scalar::Int(high),
                    }))
                }
            }
        }
        SimpleColumnFilter::Date(m) => {
            let op = match m.filter_op {
                DateFilterOp::Preset(preset) => {
                    let (from, to) = resolve_date_preset_range(preset, today, week_start_monday)?;
                    return Ok(Some(Filter::DateRange {
                        col: col(),
                        from,
                        to,
                    }));
                }
                DateFilterOp::Comparison(op) => op,
            };
            let need_from = || {
                m.date_from
                    .as_deref()
                    .ok_or_else(|| Error::UnsupportedFilter {
                        col_id: col_id.to_owned(),
                        message: format!("date filter `{op:?}` requires `dateFrom`"),
                    })
            };
            let cmp = |cmp_op| -> Result<Option<Filter>> {
                Ok(Some(Filter::Cmp {
                    col: col(),
                    op: cmp_op,
                    val: Scalar::Timestamp(need_from()?.to_owned()),
                }))
            };
            match op {
                DateComparisonOp::Empty => Ok(None),
                DateComparisonOp::Blank => Ok(Some(Filter::IsBlank(col()))),
                DateComparisonOp::NotBlank => {
                    Ok(Some(Filter::Not(Box::new(Filter::IsBlank(col())))))
                }
                DateComparisonOp::Equals => cmp(CmpOp::Eq),
                DateComparisonOp::NotEqual => cmp(CmpOp::Ne),
                DateComparisonOp::LessThan => cmp(CmpOp::Lt),
                DateComparisonOp::LessThanOrEqual => cmp(CmpOp::Le),
                DateComparisonOp::GreaterThan => cmp(CmpOp::Gt),
                DateComparisonOp::GreaterThanOrEqual => cmp(CmpOp::Ge),
                DateComparisonOp::InRange => {
                    let from = need_from()?.to_owned();
                    let to = m
                        .date_to
                        .as_deref()
                        .ok_or_else(|| Error::UnsupportedFilter {
                            col_id: col_id.to_owned(),
                            message: "date `inRange` filter requires `dateTo`".to_owned(),
                        })?
                        .to_owned();
                    Ok(Some(Filter::Between {
                        col: col(),
                        low: Scalar::Timestamp(from),
                        high: Scalar::Timestamp(to),
                    }))
                }
            }
        }
        SimpleColumnFilter::Boolean(m) => {
            let op = m.filter_op.unwrap_or(BooleanFilterOp::Equals);
            match op {
                BooleanFilterOp::Empty => Ok(None),
                BooleanFilterOp::Blank => Ok(Some(Filter::IsBlank(col()))),
                BooleanFilterOp::NotBlank => {
                    Ok(Some(Filter::Not(Box::new(Filter::IsBlank(col())))))
                }
                BooleanFilterOp::True => Ok(Some(Filter::Cmp {
                    col: col(),
                    op: CmpOp::Eq,
                    val: Scalar::Bool(true),
                })),
                BooleanFilterOp::False => Ok(Some(Filter::Cmp {
                    col: col(),
                    op: CmpOp::Eq,
                    val: Scalar::Bool(false),
                })),
                BooleanFilterOp::Equals => {
                    let b = m.filter.ok_or_else(|| Error::UnsupportedFilter {
                        col_id: col_id.to_owned(),
                        message: "boolean `equals` filter requires a `filter` boolean value"
                            .to_owned(),
                    })?;
                    Ok(Some(Filter::Cmp {
                        col: col(),
                        op: CmpOp::Eq,
                        val: Scalar::Bool(b),
                    }))
                }
                BooleanFilterOp::NotEqual => {
                    let b = m.filter.ok_or_else(|| Error::UnsupportedFilter {
                        col_id: col_id.to_owned(),
                        message: "boolean `notEqual` filter requires a `filter` boolean value"
                            .to_owned(),
                    })?;
                    Ok(Some(Filter::Cmp {
                        col: col(),
                        op: CmpOp::Ne,
                        val: Scalar::Bool(b),
                    }))
                }
            }
        }
    }
}

fn combine_and(mut filters: Vec<Filter>) -> Option<Filter> {
    match filters.len() {
        0 => None,
        1 => filters.pop(),
        _ => Some(Filter::And(filters)),
    }
}

fn combine_or(mut filters: Vec<Filter>) -> Option<Filter> {
    match filters.len() {
        0 => None,
        1 => filters.pop(),
        _ => Some(Filter::Or(filters)),
    }
}

/// Resolves an AG Grid built-in date preset into a half-open `[from, to)` date interval.
fn resolve_date_preset_range(
    preset: DatePreset,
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

    let week_start = || -> Result<NaiveDate> {
        let offset = if week_start_monday {
            today.weekday().num_days_from_monday()
        } else {
            today.weekday().num_days_from_sunday()
        };
        sub_days(today, u64::from(offset))
    };
    let month_start =
        || NaiveDate::from_ymd_opt(today.year(), today.month(), 1).ok_or_else(overflow);
    let quarter_start = || {
        let m = ((today.month() - 1) / 3) * 3 + 1;
        NaiveDate::from_ymd_opt(today.year(), m, 1).ok_or_else(overflow)
    };
    let year_start = |y: i32| NaiveDate::from_ymd_opt(y, 1, 1).ok_or_else(overflow);
    let tomorrow = add_days(today, 1)?;

    match preset {
        DatePreset::Today => Ok((today, tomorrow)),
        DatePreset::Yesterday => Ok((sub_days(today, 1)?, today)),
        DatePreset::Tomorrow => Ok((tomorrow, add_days(today, 2)?)),
        DatePreset::ThisWeek => {
            let s = week_start()?;
            Ok((s, add_days(s, 7)?))
        }
        DatePreset::LastWeek => {
            let s = week_start()?;
            Ok((sub_days(s, 7)?, s))
        }
        DatePreset::NextWeek => {
            let s = add_days(week_start()?, 7)?;
            Ok((s, add_days(s, 7)?))
        }
        DatePreset::ThisMonth => {
            let s = month_start()?;
            Ok((s, add_months(s, 1)?))
        }
        DatePreset::LastMonth => {
            let s = month_start()?;
            Ok((sub_months(s, 1)?, s))
        }
        DatePreset::NextMonth => {
            let s = add_months(month_start()?, 1)?;
            Ok((s, add_months(s, 1)?))
        }
        DatePreset::ThisQuarter => {
            let s = quarter_start()?;
            Ok((s, add_months(s, 3)?))
        }
        DatePreset::LastQuarter => {
            let s = quarter_start()?;
            Ok((sub_months(s, 3)?, s))
        }
        DatePreset::NextQuarter => {
            let s = add_months(quarter_start()?, 3)?;
            Ok((s, add_months(s, 3)?))
        }
        DatePreset::ThisYear => Ok((year_start(today.year())?, year_start(today.year() + 1)?)),
        DatePreset::LastYear => Ok((year_start(today.year() - 1)?, year_start(today.year())?)),
        DatePreset::NextYear => Ok((year_start(today.year() + 1)?, year_start(today.year() + 2)?)),
        DatePreset::YearToDate => Ok((year_start(today.year())?, tomorrow)),
        DatePreset::Last7Days => Ok((sub_days(today, 7)?, tomorrow)),
        DatePreset::Last30Days => Ok((sub_days(today, 30)?, tomorrow)),
        DatePreset::Last90Days => Ok((sub_days(today, 90)?, tomorrow)),
        DatePreset::Last6Months => Ok((sub_months(today, 6)?, tomorrow)),
        DatePreset::Last12Months => Ok((sub_months(today, 12)?, tomorrow)),
        DatePreset::Last24Months => Ok((sub_months(today, 24)?, tomorrow)),
    }
}
