//! Conversion from [`Response`] into the AG Grid wire type [`ResponseJson`].

use arrow_array::RecordBatch;
use arrow_json::WriterBuilder;
use serde_json::{Map, Value};

use crate::core::Response;
use crate::error::Result;
use crate::wire::ResponseJson;

impl Response {
    /// Converts this normalized [`Response`] into its JSON-serializable AG Grid wire form.
    pub fn into_wire(self) -> Result<ResponseJson> {
        let row_data = record_batches_to_json_rows(&self.rows)?;
        let grand_total_data = match self.grand_total {
            Some(gt_batches) => record_batches_to_json_rows(&gt_batches)?.into_iter().next(),
            None => None,
        };

        Ok(ResponseJson {
            row_data,
            row_count: self.row_count,
            pivot_result_fields: self.pivot_result_fields,
            grand_total_data,
        })
    }
}

/// Serializes Arrow [`RecordBatch`] slices into JSON row objects using `arrow-json`.
pub(crate) fn record_batches_to_json_rows(
    batches: &[RecordBatch],
) -> Result<Vec<Map<String, Value>>> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if total_rows == 0 {
        return Ok(Vec::new());
    }

    let mut buf = Vec::new();
    {
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow_json::writer::JsonArray>(&mut buf);
        let batch_refs: Vec<&RecordBatch> = batches.iter().collect();
        writer.write_batches(&batch_refs)?;
        writer.finish()?;
    }

    let rows: Vec<Map<String, Value>> = serde_json::from_slice(&buf)?;
    Ok(rows)
}
