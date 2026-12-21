//! Serve AG Grid Server-Side Row Model (SSRM) requests using
//! [Apache DataFusion](https://datafusion.apache.org/).
//!
//! # Quick Start
//!
//! ```no_run
//! use ag_grid_datafusion::RequestJson;
//! use datafusion::prelude::SessionContext;
//!
//! # async fn example() -> ag_grid_datafusion::Result<()> {
//! let ctx = SessionContext::new();
//! // Register any DataFusion table, Parquet file, CSV, or in-memory RecordBatch:
//! // ctx.register_batch("athletes", batch)?;
//! let df = ctx.table("athletes").await?;
//!
//! let request: RequestJson = serde_json::from_str(r#"{
//!     "startRow": 0,
//!     "endRow": 100,
//!     "sortModel": [{ "colId": "gold", "sort": "desc" }]
//! }"#)?;
//!
//! let response = request.execute(df).await?;
//! println!("returned {} of {:?} rows", response.row_data.len(), response.row_count);
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "axum")]
mod axum;
pub mod core;
mod error;
mod filter;
pub mod wire;

#[cfg(feature = "axum")]
pub use axum::AxumHandler;
pub use core::{Request, Response};
pub use error::{Error, Result};
pub use wire::{RequestJson, ResponseJson};
