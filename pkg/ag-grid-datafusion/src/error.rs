//! Error types for `ag-grid-datafusion`.

use thiserror::Error;

/// Result alias for `ag-grid-datafusion` operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned while validating, planning, or executing an AG Grid SSRM request.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum Error {
    /// Underlying Apache DataFusion error.
    #[error("DataFusion error: {0}")]
    DataFusion(#[from] datafusion::error::DataFusionError),

    /// Underlying Apache Arrow error.
    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),

    /// JSON serialization or deserialization error.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// A column referenced in the request does not exist in the DataFrame schema.
    #[error("unknown column `{0}`")]
    UnknownColumn(String),

    /// A filter definition is unsupported or contains an invalid value for the column's type.
    #[error("unsupported or invalid filter on column `{col_id}`: {message}")]
    UnsupportedFilter {
        /// The AG Grid column identifier.
        col_id: String,
        /// Explanation of why the filter could not be compiled.
        message: String,
    },

    /// An aggregation function name requested by AG Grid is not supported.
    #[error("unsupported aggregation function `{0}`")]
    UnsupportedAggFunc(String),

    /// `groupKeys` had more entries than `rowGroupCols`.
    #[error(
        "invalid groupKeys: received {group_keys_len} group key(s) but only {row_group_cols_len} rowGroupCols"
    )]
    InvalidGroupKeys {
        /// Length of `request.group_keys`.
        group_keys_len: usize,
        /// Length of `request.row_group_cols`.
        row_group_cols_len: usize,
    },

    /// `startRow` / `endRow` specified an invalid range (e.g., `endRow < startRow`).
    #[error("invalid row range: startRow={start_row:?}, endRow={end_row:?}")]
    InvalidRowRange {
        /// Requested inclusive start row index.
        start_row: Option<usize>,
        /// Requested exclusive end row index.
        end_row: Option<usize>,
    },

    /// Requested pivot column configuration is invalid.
    #[error("invalid configuration: {0}")]
    InvalidConfiguration(String),
}
