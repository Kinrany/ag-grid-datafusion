//! Conversion from Arrow [`RecordBatch`] results into [`Response`].

use arrow_array::RecordBatch;

use crate::core::Response;

impl Response {
    /// Wraps already-executed Arrow [`RecordBatch`] slices into a normalized [`Response`].
    pub fn from_batches(
        rows: Vec<RecordBatch>,
        row_count: Option<usize>,
        pivot_result_fields: Option<Vec<String>>,
        grand_total: Option<Vec<RecordBatch>>,
    ) -> Self {
        Self {
            rows,
            row_count,
            pivot_result_fields,
            grand_total,
        }
    }
}
