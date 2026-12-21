//! Normalized internal request and response types.

mod from_df;
mod from_wire;
mod into_df;
pub(crate) mod into_wire;

use std::collections::HashMap;

use chrono::NaiveDate;

/// Normalized request containing only owned, AG-Grid-independent query semantics.
#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    /// Column ID (`colId`) → dataset column (`field`) aliases from `ColumnVO` entries where `id != field`.
    pub col_id_map: HashMap<String, String>,
    /// Filter predicate applied before grouping, pivoting, or slicing.
    pub filter: Option<Filter>,
    /// Equality predicates restricting rows to the expanded parent group path (`groupKeys`).
    pub group_filters: Vec<(String, Scalar)>,
    /// Requested sort order, applied after grouping/aggregation (with deterministic tie-breakers
    /// appended for the active group column).
    pub sort: Vec<Sort>,
    /// Row slice to return (`startRow`..`endRow`).
    pub skip: usize,
    pub fetch: Option<usize>,
    /// Aggregation/pivoting specification; `None` returns unaggregated leaf rows.
    pub group_by: Option<GroupBy>,
}

/// Grouping, pivoting, and aggregation configuration for a [`Request`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupBy {
    pub group_col: Option<String>,
    pub pivot_cols: Vec<String>,
    pub aggregations: Vec<Aggregation>,
    pub grand_total: bool,
}

/// A scalar value used in group keys, set filters, and comparison filters.
#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Timestamp(String),
}

/// Normalized filter expression with relative date presets and empty filters already resolved.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    /// Value is `NULL`, or (for string columns) empty/whitespace-only.
    IsBlank(String),
    Cmp {
        col: String,
        op: CmpOp,
        val: Scalar,
    },
    /// Inclusive lower and upper bounds (`BETWEEN`).
    Between {
        col: String,
        low: Scalar,
        high: Scalar,
    },
    /// Half-open date interval `[from, to)` resolved from relative date presets.
    DateRange {
        col: String,
        from: NaiveDate,
        to: NaiveDate,
    },
    /// Case-insensitive text match (`LIKE` pattern escaping handled by compiler).
    Text {
        col: String,
        op: TextOp,
        value: String,
    },
    /// Discrete set membership against stringified values (`None` represents `NULL`).
    /// When `negated`, evaluates `col NOT IN (...)` treating `NULL` as a distinct bucket.
    In {
        col: String,
        values: Vec<Option<String>>,
        negated: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextOp {
    Eq,
    Contains,
    StartsWith,
    EndsWith,
}

/// A single aggregation requested via `valueCols`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Aggregation {
    pub id: String,
    pub col_name: String,
    pub func: AggFunc,
}

/// A single sort clause on a resolved dataset column (or generated pivot column).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sort {
    Asc(String),
    Desc(String),
}

impl Sort {
    pub(crate) fn col(&self) -> &str {
        match self {
            Self::Asc(col) | Self::Desc(col) => col.as_str(),
        }
    }

    pub(crate) fn is_asc(&self) -> bool {
        matches!(self, Self::Asc(_))
    }
}

/// Supported aggregation functions for `valueCols`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Sum,
    Avg,
    Min,
    Max,
    Count,
    First,
    Last,
}

impl Request {
    pub(crate) fn active_group_col(&self) -> Option<&str> {
        self.group_by.as_ref()?.group_col.as_deref()
    }

    pub(crate) fn is_grouping(&self) -> bool {
        self.active_group_col().is_some()
    }

    pub(crate) fn is_pivoting(&self) -> bool {
        self.group_by
            .as_ref()
            .is_some_and(|g| !g.pivot_cols.is_empty())
    }
}

/// Normalized response holding executed Arrow batches and metadata.
#[derive(Debug, Clone)]
pub struct Response {
    /// Rows for the requested block.
    pub rows: Vec<arrow_array::RecordBatch>,
    /// Total row count available at the current filter & group level.
    pub row_count: Option<usize>,
    /// Generated secondary pivot column keys when pivoting is active.
    pub pivot_result_fields: Option<Vec<String>>,
    /// Optional aggregated grand total row batches.
    pub grand_total: Option<Vec<arrow_array::RecordBatch>>,
}
