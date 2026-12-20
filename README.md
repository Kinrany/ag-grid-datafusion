# ag-grid-datafusion

[![Crates.io](https://img.shields.io/crates/v/ag-grid-datafusion.svg)](https://crates.io/crates/ag-grid-datafusion)
[![docs.rs](https://docs.rs/ag-grid-datafusion/badge.svg)](https://docs.rs/ag-grid-datafusion)
[![CI](https://github.com/kinrany/ag-grid-datafusion/actions/workflows/ci.yml/badge.svg)](https://github.com/kinrany/ag-grid-datafusion/actions/workflows/ci.yml)
[![Live Demo](https://img.shields.io/badge/demo-live-blue)](https://kinrany.github.io/ag-grid-datafusion/)

Serve [AG Grid](https://www.ag-grid.com/) Server-Side Row Model (SSRM) and Community Infinite Row Model requests directly from [Apache DataFusion](https://datafusion.apache.org/).

Pass any DataFusion `DataFrame` (Parquet, CSV, Arrow `RecordBatch`, object stores, or custom `TableProvider`) and translate AG Grid `GetRowsRequest` payloads into DataFusion logical plans and JSON row responses. Also compiles cleanly to `wasm32-unknown-unknown`!

## Features (`v0.1.0`)

| Feature | Details |
| --- | --- |
| **Pagination** | Block slicing (`startRow`, `endRow`) with accurate `rowCount` |
| **Sorting** | Multi-column sorting, configurable null ordering, and `ag-Grid-AutoColumn` mapping when grouping |
| **Column Filters** | Schema-aware `text` (case-insensitive or sensitive, `LIKE` escaping, `blank`/`notBlank`), `number` & `bigint`, `date` (`Date32`/`Date64`/`Timestamp`/`Utf8`), `boolean`, `set` (including `null` buckets + `distinct_values` helper), `multi`, and combined (`AND`/`OR`) filters |
| **Row Grouping & Aggregations** | Multi-level `rowGroupCols` + `groupKeys` drill-down with `sum`, `avg`, `min`, `max`, `count`, `first`, and `last` |
| **Infinite Row Model** | AG Grid Community compatibility via `GetRowsResponse::into_infinite_rows()` |
| **Plan Inspection** | Inspect generated DataFusion logical plans via `plan_get_rows` |

## Installation

```sh
cargo add ag-grid-datafusion
```

Optional Cargo features:

- `parquet` — enables `datafusion/parquet`
- `sql` — enables `datafusion/sql`

## Quick Start

```rust
use ag_grid_datafusion::GetRowsRequest;
use datafusion::prelude::SessionContext;

#[tokio::main]
async fn main() -> ag_grid_datafusion::Result<()> {
    let ctx = SessionContext::new();
    // Register any DataFusion table, Parquet file, CSV, or in-memory RecordBatch:
    // ctx.register_batch("athletes", batch)?;
    let df = ctx.table("athletes").await?;

    let request: GetRowsRequest = serde_json::from_str(
        r#"{
            "startRow": 0,
            "endRow": 100,
            "sortModel": [{ "colId": "gold", "sort": "desc" }]
        }"#,
    )?;

    let response = ag_grid_datafusion::get_rows(df, &request).await?;
    println!(
        "returned {} of {:?} rows",
        response.row_data.len(),
        response.row_count
    );

    // For AG Grid Community Infinite Row Model:
    // let infinite = response.into_infinite_rows();
    Ok(())
}
```

### Axum Integration

HTTP integration is a thin wrapper around `ag_grid_datafusion::get_rows`:

```rust,ignore
use ag_grid_datafusion::{GetRowsRequest, GetRowsResponse};
use axum::{Json, extract::State, http::StatusCode};
use datafusion::prelude::DataFrame;

async fn rows(
    State(df): State<DataFrame>,
    Json(req): Json<GetRowsRequest>,
) -> Result<Json<GetRowsResponse>, StatusCode> {
    ag_grid_datafusion::get_rows(df, &req)
        .await
        .map(Json)
        .map_err(|_| StatusCode::BAD_REQUEST)
}
```

## Interactive WASM Demo

Run the in-browser DataFusion + AG Grid demo locally (requires [just](https://just.systems/), [uv](https://docs.astral.sh/uv/), the `wasm32-unknown-unknown` Rust target, and `wasm-bindgen-cli` matching `Cargo.lock`):

```sh
just serve-demo
```

Then open <http://localhost:8080>, or try the [live demo](https://kinrany.github.io/ag-grid-datafusion/).

## Workspace & Development

This repository is a Cargo workspace with two crates under `pkg/`:

- `pkg/ag-grid-datafusion` — the publishable `ag-grid-datafusion` library crate
- `pkg/demo` — the in-browser WASM demo (`ag-grid-datafusion-demo`) and static web app (`pkg/demo/web`)

Common tasks are defined in the root `justfile` (run `just` to list all recipes):

```sh
just ci             # run the exact CI suite (check + package-check)
just check          # fmt check, clippy (native + wasm32), tests, and rustdoc
just build-demo     # build the WASM demo into pkg/demo/web/pkg
just serve-demo     # build and serve the demo on http://localhost:8080
just package-check  # verify the crates.io package builds cleanly
```

## AI Disclosure

This crate, its test suite, and the interactive WASM demo were developed with AI assistance from **Gemini (Google)** via the **GitHub Copilot SDK in VS Code** — orchestrated by Gemini 4 Carbon with Gemini 4 Neon and Gemini Helium subagents — under the direction, review, and maintenance of [@kinrany](https://github.com/kinrany).

## License

Dual-licensed under [MIT](https://opensource.org/licenses/MIT) OR [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0).
