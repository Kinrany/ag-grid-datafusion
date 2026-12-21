# ag-grid-datafusion

[![Crates.io](https://img.shields.io/crates/v/ag-grid-datafusion.svg)](https://crates.io/crates/ag-grid-datafusion)
[![docs.rs](https://docs.rs/ag-grid-datafusion/badge.svg)](https://docs.rs/ag-grid-datafusion)
[![CI](https://github.com/kinrany/ag-grid-datafusion/actions/workflows/ci.yml/badge.svg)](https://github.com/kinrany/ag-grid-datafusion/actions/workflows/ci.yml)
[![Live Demo](https://img.shields.io/badge/demo-live-blue)](https://kinrany.github.io/ag-grid-datafusion/)

Serve [AG Grid](https://www.ag-grid.com/) Server-Side Row Model (SSRM) and Community Infinite Row Model requests directly from [Apache DataFusion](https://datafusion.apache.org/).

Pass any DataFusion `DataFrame` (Parquet, CSV, Arrow `RecordBatch`, object stores, or custom `TableProvider`) and execute AG Grid `Request` payloads via `Request::execute(df)` to receive a JSON-ready `Response`.

## Features (`v0.2.0`)

| Feature | Details |
| --- | --- |
| **DataFrame-Native Execution** | Single `Request::execute(df)` method handling leaf, grouped, pivoted, count, and grand total queries |
| **Pagination** | Block slicing (`startRow`, `endRow`) with separate row count calculation for `rowCount` and deterministic tie-breaker sorting |
| **Sorting** | Multi-column sorting and `ag-Grid-AutoColumn` mapping when grouping |
| **Column Filters** | Schema-aware `text` (case-insensitive, `LIKE` escaping, `blank`/`notBlank`), `number` & `bigint`, `date` (`Date32`/`Date64`/`Timestamp`/`Utf8`), `boolean`, `set` (including `null` buckets), `multi`, and combined (`AND`/`OR`) filters |
| **Advanced Filter & Date Presets** | Full recursive `AdvancedFilterModel` (`enableAdvancedFilter: true` — `join`, `text`, `object`, `number`, `bigint`, `date`, `dateTime`, `boolean`, `set` `isAnyOf`/`isNoneOf`) plus all 22 AG Grid relative date presets (`today`, `last7Days`, `thisQuarter`, `yearToDate`, `last6Months`, etc.) |
| **Row Grouping & Aggregations** | Multi-level `rowGroupCols` + `groupKeys` drill-down with `sum`, `avg`, `min`, `max`, `count`, `first`, and `last` |
| **Server-Side Pivoting** | `pivotMode` + single/multi-column `pivotCols` with automatic pivot tuple discovery, expanded `pivotResultFields`, and sorting by generated pivot columns |
| **Grand Total Row** | `grandTotalData` / `needsGrandTotal` computation across both grouped and pivoted queries |
| **Typed API** | Re-exports `Request`, `Response`, `Error`, `Result`, and (with `axum`) `AxumHandler` |

## Installation

```sh
cargo add ag-grid-datafusion
```

Optional Cargo features:

- `axum` — enables `AxumHandler::rows` and `axum::response::IntoResponse` for `Error`
- `parquet` — enables `datafusion/parquet`
- `sql` — enables `datafusion/sql`

## Quick Start

```rust
use ag_grid_datafusion::Request;
use datafusion::prelude::SessionContext;

#[tokio::main]
async fn main() -> ag_grid_datafusion::Result<()> {
    let ctx = SessionContext::new();
    // Register any DataFusion table, Parquet file, CSV, or in-memory RecordBatch:
    // ctx.register_batch("athletes", batch)?;
    let df = ctx.table("athletes").await?;

    let request: Request = serde_json::from_str(
        r#"{
            "startRow": 0,
            "endRow": 100,
            "sortModel": [{ "colId": "gold", "sort": "desc" }]
        }"#,
    )?;

    let response = request.execute(df).await?;
    println!(
        "returned {} of {:?} rows",
        response.row_data.len(),
        response.row_count
    );
    Ok(())
}
```

### Axum Integration

Enable the optional `axum` feature (`cargo add ag-grid-datafusion --features axum`) to mount `AxumHandler::rows` directly on a `Router` without a wrapper closure:

```rust,ignore
use ag_grid_datafusion::AxumHandler;
use axum::{Router, routing::post};
use datafusion::prelude::SessionContext;

let ctx = SessionContext::new();
// Register tables/batches on `ctx`...
let df = ctx.table("athletes").await?;
let handler = AxumHandler::new(df);

let app: Router = Router::new()
    .route("/rows", post(AxumHandler::rows))
    .with_state(handler);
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
