//! Serve AG Grid Server-Side Row Model (SSRM) and Community Infinite Row Model requests
//! using [Apache DataFusion](https://datafusion.apache.org/).
//!
//! # Quick Start
//!
//! ```no_run
//! use ag_grid_datafusion::GetRowsRequest;
//! use datafusion::prelude::SessionContext;
//!
//! # async fn example() -> ag_grid_datafusion::Result<()> {
//! let ctx = SessionContext::new();
//! // Register any DataFusion table, Parquet file, CSV, or in-memory RecordBatch:
//! // ctx.register_batch("athletes", batch)?;
//! let df = ctx.table("athletes").await?;
//!
//! let request: GetRowsRequest = serde_json::from_str(r#"{
//!     "startRow": 0,
//!     "endRow": 100,
//!     "sortModel": [{ "colId": "gold", "sort": "desc" }]
//! }"#)?;
//!
//! let response = ag_grid_datafusion::get_rows(df, &request).await?;
//! println!("returned {} of {:?} rows", response.row_data.len(), response.row_count);
//! # Ok(())
//! # }
//! ```

pub mod error;
pub mod filter;
pub mod query;
pub mod types;

pub use error::{Error, Result};
pub use query::{
    Options, PlannedQuery, distinct_values, distinct_values_with_options, get_rows,
    get_rows_with_options, plan_get_rows,
};
pub use types::{
    BigIntFilterModel, BooleanFilterModel, BooleanFilterOp, ColumnFilter, ColumnVO,
    CombinedColumnFilter, DateFilterModel, DateFilterOp, GetRowsRequest, GetRowsResponse, GroupKey,
    InfiniteRowsResponse, LogicalOperator, MultiColumnFilter, NumberFilterModel, NumberFilterOp,
    SetColumnFilter, SimpleColumnFilter, SortDirection, SortModelItem, TextFilterModel,
    TextFilterOp,
};
