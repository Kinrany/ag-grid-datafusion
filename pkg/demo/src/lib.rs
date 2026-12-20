use std::sync::Arc;

use ag_grid_datafusion::{GetRowsRequest, GetRowsResponse, Options};
use arrow_array::{BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use serde::Serialize;
use wasm_bindgen::prelude::*;

const REGIONS: &[(&str, &[&str])] = &[
    ("North America", &["United States", "Canada", "Mexico"]),
    (
        "Europe",
        &[
            "United Kingdom",
            "Germany",
            "France",
            "Netherlands",
            "Sweden",
            "Switzerland",
        ],
    ),
    (
        "Asia-Pacific",
        &["Japan", "Australia", "Singapore", "South Korea", "India"],
    ),
    ("Latin America", &["Brazil", "Colombia", "Chile"]),
    (
        "Middle East",
        &["United Arab Emirates", "Israel", "Saudi Arabia"],
    ),
];

const CATEGORIES: &[(&str, f64, f64)] = &[
    ("Cloud Compute", 450.0, 58.0),
    ("AI Inference", 920.0, 64.0),
    ("Storage", 180.0, 72.0),
    ("Networking", 260.0, 61.0),
    ("Security", 540.0, 76.0),
    ("Analytics", 610.0, 69.0),
];

const CUSTOMER_PREFIXES: &[&str] = &[
    "Apex", "Nimbus", "Vanguard", "Helios", "Kestrel", "Stratos", "Meridian", "Quantum", "Cobalt",
    "Solstice", "Aether", "Redwood", "Polaris", "Vertex", "Cascade", "Aurora",
];

const CUSTOMER_SUFFIXES: &[&str] = &[
    "Systems",
    "Labs",
    "Cloud",
    "Dynamics",
    "Holdings",
    "Bio",
    "Capital",
    "Logistics",
    "Robotics",
    "Digital",
    "Health",
    "Energy",
];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryResultPayload {
    response: GetRowsResponse,
    logical_plan: String,
    execution_ms: f64,
    is_grouping: bool,
}

/// Deterministic PRNG (xorshift64*) so dataset generation is fast, reproducible,
/// and has zero dependency on OS entropy.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }

    fn next_f64(&mut self) -> f64 {
        // 53-bit uniform float in [0, 1)
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }
}

fn now_ms() -> f64 {
    #[cfg(target_arch = "wasm32")]
    {
        web_sys::window()
            .and_then(|w| w.performance())
            .map(|p| p.now())
            .unwrap_or_else(js_sys::Date::now)
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        0.0
    }
}

fn generate_dataset(row_count: usize) -> Result<RecordBatch, String> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("customer", DataType::Utf8, true),
        Field::new("deal_date", DataType::Date32, false),
        Field::new("units", DataType::Int64, false),
        Field::new("revenue", DataType::Float64, false),
        Field::new("margin_pct", DataType::Float64, false),
        Field::new("enterprise", DataType::Boolean, false),
    ]));

    let mut rng = Rng::new(0xA6_61D0_DA7A_F051);

    let mut ids = Vec::with_capacity(row_count);
    let mut regions = Vec::with_capacity(row_count);
    let mut countries = Vec::with_capacity(row_count);
    let mut categories = Vec::with_capacity(row_count);
    let mut customers: Vec<Option<String>> = Vec::with_capacity(row_count);
    let mut deal_dates = Vec::with_capacity(row_count);
    let mut units_vec = Vec::with_capacity(row_count);
    let mut revenues = Vec::with_capacity(row_count);
    let mut margins = Vec::with_capacity(row_count);
    let mut enterprises = Vec::with_capacity(row_count);

    // 2023-01-01 is 19358 days since 1970-01-01; span ~4 years (1460 days through end of 2026).
    const START_DAY: i32 = 19_358;
    const DAY_SPAN: usize = 1_460;

    for i in 0..row_count {
        ids.push((i + 1) as i64);

        let (region, country_list) = REGIONS[rng.next_usize(REGIONS.len())];
        let country = country_list[rng.next_usize(country_list.len())];
        let (category, base_price, base_margin) = CATEGORIES[rng.next_usize(CATEGORIES.len())];

        regions.push(region);
        countries.push(country);
        categories.push(category);

        // ~3% NULL customers and ~1.5% empty strings to showcase blank / notBlank filters.
        let customer_roll = rng.next_usize(200);
        if customer_roll < 6 {
            customers.push(None);
        } else if customer_roll < 9 {
            customers.push(Some(String::new()));
        } else {
            let prefix = CUSTOMER_PREFIXES[rng.next_usize(CUSTOMER_PREFIXES.len())];
            let suffix = CUSTOMER_SUFFIXES[rng.next_usize(CUSTOMER_SUFFIXES.len())];
            let tier = (rng.next_usize(40) + 1) as u32;
            customers.push(Some(format!("{prefix} {suffix} #{tier}")));
        }

        deal_dates.push(START_DAY + rng.next_usize(DAY_SPAN) as i32);

        let enterprise = rng.next_usize(100) < 42;
        enterprises.push(enterprise);

        let units = if enterprise {
            (rng.next_usize(240) + 20) as i64
        } else {
            (rng.next_usize(35) + 1) as i64
        };
        units_vec.push(units);

        let price_factor = 0.65 + rng.next_f64() * 0.9;
        let raw_rev = (units as f64) * base_price * price_factor;
        let revenue = (raw_rev * 100.0).round() / 100.0;
        revenues.push(revenue);

        let margin_delta = (rng.next_f64() - 0.5) * 24.0;
        let margin = ((base_margin + margin_delta).clamp(12.0, 92.0) * 10.0).round() / 10.0;
        margins.push(margin);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
            Arc::new(StringArray::from(countries)),
            Arc::new(StringArray::from(categories)),
            Arc::new(StringArray::from(customers)),
            Arc::new(Date32Array::from(deal_dates)),
            Arc::new(Int64Array::from(units_vec)),
            Arc::new(Float64Array::from(revenues)),
            Arc::new(Float64Array::from(margins)),
            Arc::new(BooleanArray::from(enterprises)),
        ],
    )
    .map_err(|e| format!("failed to build RecordBatch: {e}"))
}

#[wasm_bindgen]
pub struct WasmGridEngine {
    df: DataFrame,
    row_count: usize,
}

#[wasm_bindgen]
impl WasmGridEngine {
    #[wasm_bindgen(constructor)]
    pub fn new(row_count: usize) -> Result<WasmGridEngine, JsError> {
        let count = row_count.clamp(1, 500_000);
        let batch = generate_dataset(count).map_err(|e| JsError::new(&e))?;

        let config = SessionConfig::new().with_target_partitions(1);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .map_err(|e| JsError::new(&format!("failed to build RuntimeEnv: {e}")))?;

        let ctx = SessionContext::new_with_config_rt(config, runtime_env);
        let df = ctx
            .read_batch(batch)
            .map_err(|e| JsError::new(&format!("failed to register table: {e}")))?;

        Ok(Self {
            df,
            row_count: count,
        })
    }

    #[wasm_bindgen(getter)]
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub async fn get_rows(&self, request_json: &str) -> Result<String, JsError> {
        let request: GetRowsRequest = serde_json::from_str(request_json)
            .map_err(|e| JsError::new(&format!("invalid GetRowsRequest JSON: {e}")))?;

        let start = now_ms();
        let options = Options::default();
        let planned = ag_grid_datafusion::plan_get_rows(self.df.clone(), &request, &options)
            .map_err(|e| JsError::new(&format!("query planning failed: {e}")))?;

        let logical_plan = format!("{}", planned.rows_df.logical_plan().display_indent());
        let is_grouping = planned.is_grouping;

        let response = planned
            .execute(&options)
            .await
            .map_err(|e| JsError::new(&format!("query execution failed: {e}")))?;
        let execution_ms = (now_ms() - start).max(0.0);

        let payload = QueryResultPayload {
            response,
            logical_plan,
            execution_ms,
            is_grouping,
        };

        serde_json::to_string(&payload)
            .map_err(|e| JsError::new(&format!("failed to serialize response: {e}")))
    }

    pub async fn distinct_values(&self, col_id: &str) -> Result<String, JsError> {
        let values = ag_grid_datafusion::distinct_values(self.df.clone(), col_id, None)
            .await
            .map_err(|e| JsError::new(&format!("distinct_values failed: {e}")))?;

        serde_json::to_string(&values)
            .map_err(|e| JsError::new(&format!("failed to serialize distinct values: {e}")))
    }
}
