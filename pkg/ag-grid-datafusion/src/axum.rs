//! Optional Axum HTTP integration (behind the `axum` Cargo feature).

use axum::{Json, debug_handler, extract::State, http::StatusCode, response::IntoResponse};
use datafusion::prelude::DataFrame;

use crate::{
    error::Error,
    wire::{RequestJson, ResponseJson},
};

impl IntoResponse for Error {
    fn into_response(self) -> axum::response::Response {
        let status = match &self {
            Self::UnknownColumn(_)
            | Self::UnsupportedFilter { .. }
            | Self::UnsupportedAggFunc(_)
            | Self::InvalidGroupKeys { .. }
            | Self::InvalidRowRange { .. }
            | Self::InvalidConfiguration(_) => StatusCode::BAD_REQUEST,
            Self::DataFusion(_) | Self::Arrow(_) | Self::Json(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, self.to_string()).into_response()
    }
}

/// Reusable Axum state for serving AG Grid SSRM `POST` requests against a DataFusion
/// [`DataFrame`].
///
/// Pass [`AxumHandler::rows`] directly to an Axum router without a wrapper closure:
///
/// ```no_run
/// use ag_grid_datafusion::AxumHandler;
/// use axum::{Router, routing::post};
/// use datafusion::prelude::SessionContext;
///
/// # async fn example() -> ag_grid_datafusion::Result<()> {
/// let ctx = SessionContext::new();
/// // Register tables/batches on `ctx`...
/// let df = ctx.table("athletes").await?;
/// let handler = AxumHandler::new(df);
///
/// let app: Router = Router::new()
///     .route("/rows", post(AxumHandler::rows))
///     .with_state(handler);
/// # let _ = app;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct AxumHandler {
    df: DataFrame,
}

impl AxumHandler {
    /// Creates a new [`AxumHandler`] backed by `df`.
    pub fn new(df: DataFrame) -> Self {
        Self { df }
    }

    /// Axum handler accepting a JSON [`RequestJson`] and returning a JSON [`ResponseJson`].
    ///
    /// Automatically handles leaf rows, grouped rows, active pivoting, and root-level grand totals.
    pub async fn rows(
        state: State<AxumHandler>,
        req: Json<RequestJson>,
    ) -> Result<Json<ResponseJson>, Error> {
        rows_handler(state, req).await
    }
}

#[debug_handler]
async fn rows_handler(
    State(handler): State<AxumHandler>,
    Json(request): Json<RequestJson>,
) -> Result<Json<ResponseJson>, Error> {
    let response = request.execute(handler.df).await?;
    Ok(Json(response))
}
