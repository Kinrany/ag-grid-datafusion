//! Schema-aware compiler from normalized [`Filter`] expressions to DataFusion [`Expr`]s.

use std::collections::HashMap;

use arrow_schema::DataType;
use chrono::NaiveDate;
use datafusion::{
    common::{Column, DFSchema, ScalarValue},
    functions::string::expr_fn::{btrim, lower},
    prelude::{Expr, cast, lit},
};

use crate::{
    core::{CmpOp, Filter, Scalar, TextOp},
    error::{Error, Result},
};

/// Compiles a normalized [`Filter`] into a DataFusion [`Expr`].
pub(crate) fn compile_filter(
    filter: &Filter,
    schema: &DFSchema,
    col_id_map: &HashMap<String, String>,
) -> Result<Expr> {
    match filter {
        Filter::And(items) => items
            .iter()
            .map(|f| compile_filter(f, schema, col_id_map))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .reduce(Expr::and)
            .ok_or_else(|| Error::InvalidConfiguration("empty AND filter".to_owned())),
        Filter::Or(items) => items
            .iter()
            .map(|f| compile_filter(f, schema, col_id_map))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .reduce(Expr::or)
            .ok_or_else(|| Error::InvalidConfiguration("empty OR filter".to_owned())),
        Filter::Not(inner) => match inner.as_ref() {
            // Preserve exact NULL semantics for NOT blank and NOT text contains/eq:
            // - NOT blank => col IS NOT NULL AND btrim(col) != ''
            // - NOT text  => !expr (matches SQL NOT LIKE / != semantics)
            Filter::IsBlank(col_id) => {
                let col_name = resolve_col_name(col_id, schema, col_id_map);
                let data_type = lookup_column_type(schema, col_name)?;
                let col_expr = unqualified_col(col_name);
                Ok(not_blank_expr(&col_expr, data_type))
            }
            Filter::Text { col, op, value } => {
                let col_name = resolve_col_name(col, schema, col_id_map);
                let data_type = lookup_column_type(schema, col_name)?;
                let col_expr = unqualified_col(col_name);
                let (lhs, needle) = text_operands(&col_expr, data_type, value);
                let expr = match op {
                    TextOp::Eq => lhs.not_eq(lit(needle)),
                    TextOp::Contains => lhs.not_like(lit(format!("%{}%", escape_like(&needle)))),
                    TextOp::StartsWith => lhs.not_like(lit(format!("{}%", escape_like(&needle)))),
                    TextOp::EndsWith => lhs.not_like(lit(format!("%{}", escape_like(&needle)))),
                };
                Ok(expr)
            }
            other => Ok(!compile_filter(other, schema, col_id_map)?),
        },
        Filter::IsBlank(col_id) => {
            let col_name = resolve_col_name(col_id, schema, col_id_map);
            let data_type = lookup_column_type(schema, col_name)?;
            let col_expr = unqualified_col(col_name);
            Ok(blank_expr(&col_expr, data_type))
        }
        Filter::Cmp { col, op, val } => {
            let col_name = resolve_col_name(col, schema, col_id_map);
            let data_type = lookup_column_type(schema, col_name)?;
            let col_expr = unqualified_col(col_name);
            let (lhs, rhs) = scalar_operands(col_name, &col_expr, data_type, val)?;
            Ok(match op {
                CmpOp::Eq => lhs.eq(rhs),
                CmpOp::Ne => lhs.not_eq(rhs),
                CmpOp::Lt => lhs.lt(rhs),
                CmpOp::Le => lhs.lt_eq(rhs),
                CmpOp::Gt => lhs.gt(rhs),
                CmpOp::Ge => lhs.gt_eq(rhs),
            })
        }
        Filter::Between { col, low, high } => {
            let col_name = resolve_col_name(col, schema, col_id_map);
            let data_type = lookup_column_type(schema, col_name)?;
            let col_expr = unqualified_col(col_name);
            compile_between(col_name, &col_expr, data_type, low, high)
        }
        Filter::DateRange { col, from, to } => {
            let col_name = resolve_col_name(col, schema, col_id_map);
            let data_type = lookup_column_type(schema, col_name)?;
            let col_expr = unqualified_col(col_name);
            compile_half_open_date_range(col_name, &col_expr, data_type, *from, *to)
        }
        Filter::Text { col, op, value } => {
            let col_name = resolve_col_name(col, schema, col_id_map);
            let data_type = lookup_column_type(schema, col_name)?;
            let col_expr = unqualified_col(col_name);
            let (lhs, needle) = text_operands(&col_expr, data_type, value);
            Ok(match op {
                TextOp::Eq => lhs.eq(lit(needle)),
                TextOp::Contains => lhs.like(lit(format!("%{}%", escape_like(&needle)))),
                TextOp::StartsWith => lhs.like(lit(format!("{}%", escape_like(&needle)))),
                TextOp::EndsWith => lhs.like(lit(format!("%{}", escape_like(&needle)))),
            })
        }
        Filter::In {
            col,
            values,
            negated,
        } => {
            let col_name = resolve_col_name(col, schema, col_id_map);
            let data_type = lookup_column_type(schema, col_name)?;
            let col_expr = unqualified_col(col_name);
            compile_set_values(col_name, &col_expr, data_type, values, *negated)
        }
    }
}

/// Resolves an AG Grid `colId` to a schema column name using `col_id_map` if not directly present.
pub(crate) fn resolve_col_name<'a>(
    col_id: &'a str,
    schema: &DFSchema,
    col_id_map: &'a HashMap<String, String>,
) -> &'a str {
    if schema.field_with_unqualified_name(col_id).is_ok() {
        col_id
    } else {
        col_id_map.get(col_id).map(String::as_str).unwrap_or(col_id)
    }
}

/// Compiles an equality predicate for a `groupKeys` drill-down entry.
pub(crate) fn compile_group_key_filter(
    col_name: &str,
    key: &Scalar,
    schema: &DFSchema,
) -> Result<Expr> {
    let data_type = lookup_column_type(schema, col_name)?;
    let col_expr = unqualified_col(col_name);

    match key {
        Scalar::Null => Ok(col_expr.is_null()),
        Scalar::String(s) if s.is_empty() && !is_string_type(data_type) => {
            // AG Grid sends "" for null group buckets on non-string columns.
            Ok(col_expr.is_null())
        }
        Scalar::String(s) => {
            if is_string_type(data_type) {
                Ok(col_expr.eq(lit(s.as_str())))
            } else {
                let literal = parse_string_to_col_expr(col_name, s, data_type)?;
                Ok(col_expr.eq(literal))
            }
        }
        Scalar::Int(n) => Ok(col_expr.eq(numeric_i64_to_col_expr(col_name, *n, data_type)?)),
        Scalar::Float(n) => Ok(col_expr.eq(numeric_f64_to_col_expr(col_name, *n, data_type)?)),
        Scalar::Bool(b) => Ok(boolean_eq_expr(col_name, &col_expr, data_type, *b)?),
        Scalar::Timestamp(raw) => {
            let (lhs, rhs) = date_comparison_operands(col_name, &col_expr, data_type, raw)?;
            Ok(lhs.eq(rhs))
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

fn text_operands(col_expr: &Expr, data_type: &DataType, raw: &str) -> (Expr, String) {
    let target_col = if is_string_type(data_type) {
        col_expr.clone()
    } else {
        cast(col_expr.clone(), DataType::Utf8)
    };
    (lower(target_col), raw.to_lowercase())
}

fn scalar_operands(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    val: &Scalar,
) -> Result<(Expr, Expr)> {
    match val {
        Scalar::Float(v) => {
            // For integer columns compared against fractional or out-of-range floats, cast
            // column to Float64 to avoid precision loss or saturating casts.
            if is_integer_type(data_type) && !f64_fits_integer_exact(*v, data_type) {
                Ok((cast(col_expr.clone(), DataType::Float64), lit(*v)))
            } else {
                Ok((
                    col_expr.clone(),
                    numeric_f64_to_col_expr(col_id, *v, data_type)?,
                ))
            }
        }
        Scalar::Int(v) => Ok((
            col_expr.clone(),
            numeric_i64_to_col_expr(col_id, *v, data_type)?,
        )),
        Scalar::Bool(b) => {
            if matches!(data_type, DataType::Boolean) {
                Ok((col_expr.clone(), lit(*b)))
            } else if is_string_type(data_type) {
                Ok((
                    lower(col_expr.clone()),
                    lit(if *b { "true" } else { "false" }),
                ))
            } else {
                Err(Error::UnsupportedFilter {
                    col_id: col_id.to_owned(),
                    message: format!(
                        "boolean filter is not supported on column type {data_type:?}"
                    ),
                })
            }
        }
        Scalar::Timestamp(raw) => date_comparison_operands(col_id, col_expr, data_type, raw),
        Scalar::String(raw) => Ok((
            col_expr.clone(),
            parse_string_to_col_expr(col_id, raw, data_type)?,
        )),
        Scalar::Null => Err(Error::InvalidConfiguration(
            "cannot compare scalar NULL with comparison operator".to_owned(),
        )),
    }
}

fn compile_between(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    low: &Scalar,
    high: &Scalar,
) -> Result<Expr> {
    match (low, high) {
        (Scalar::Float(l), Scalar::Float(h)) => {
            if is_integer_type(data_type)
                && (!f64_fits_integer_exact(*l, data_type)
                    || !f64_fits_integer_exact(*h, data_type))
            {
                Ok(cast(col_expr.clone(), DataType::Float64).between(lit(*l), lit(*h)))
            } else {
                let low_expr = numeric_f64_to_col_expr(col_id, *l, data_type)?;
                let high_expr = numeric_f64_to_col_expr(col_id, *h, data_type)?;
                Ok(col_expr.clone().between(low_expr, high_expr))
            }
        }
        (Scalar::Int(l), Scalar::Int(h)) => {
            let low_expr = numeric_i64_to_col_expr(col_id, *l, data_type)?;
            let high_expr = numeric_i64_to_col_expr(col_id, *h, data_type)?;
            Ok(col_expr.clone().between(low_expr, high_expr))
        }
        (Scalar::Timestamp(date_from), Scalar::Timestamp(date_to)) => {
            if matches!(data_type, DataType::Timestamp(_, _)) {
                let from_trimmed = date_from.trim();
                let to_trimmed = date_to.trim();
                if is_date_only_or_midnight(from_trimmed) && is_date_only_or_midnight(to_trimmed) {
                    let from_expr = cast(lit(extract_date_part(from_trimmed)), DataType::Date32);
                    let to_expr = cast(lit(extract_date_part(to_trimmed)), DataType::Date32);
                    Ok(cast(col_expr.clone(), DataType::Date32).between(from_expr, to_expr))
                } else {
                    let from_expr = cast(
                        lit(normalize_timestamp_str(from_trimmed)),
                        data_type.clone(),
                    );
                    let to_expr = cast(lit(normalize_timestamp_str(to_trimmed)), data_type.clone());
                    Ok(col_expr.clone().between(from_expr, to_expr))
                }
            } else {
                let (lhs, from_expr) =
                    date_comparison_operands(col_id, col_expr, data_type, date_from)?;
                let (_, to_expr) = date_comparison_operands(col_id, col_expr, data_type, date_to)?;
                Ok(lhs.between(from_expr, to_expr))
            }
        }
        _ => {
            let (lhs, low_expr) = scalar_operands(col_id, col_expr, data_type, low)?;
            let (_, high_expr) = scalar_operands(col_id, col_expr, data_type, high)?;
            Ok(lhs.between(low_expr, high_expr))
        }
    }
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

fn boolean_eq_expr(
    col_id: &str,
    col_expr: &Expr,
    data_type: &DataType,
    value: bool,
) -> Result<Expr> {
    if matches!(data_type, DataType::Boolean) {
        Ok(col_expr.clone().eq(lit(value)))
    } else if is_string_type(data_type) {
        Ok(col_expr.clone().eq(lit(value.to_string())))
    } else {
        Err(Error::UnsupportedFilter {
            col_id: col_id.to_owned(),
            message: format!("cannot compare boolean group key against {data_type:?}"),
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
        DataType::Int64 => (-9223372036854775808.0..9223372036854775808.0).contains(&val),
        DataType::UInt8 => (0.0..=f64::from(u8::MAX)).contains(&val),
        DataType::UInt16 => (0.0..=f64::from(u16::MAX)).contains(&val),
        DataType::UInt32 => (0.0..=f64::from(u32::MAX)).contains(&val),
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

fn parse_string_to_col_expr(col_id: &str, raw: &str, data_type: &DataType) -> Result<Expr> {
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
