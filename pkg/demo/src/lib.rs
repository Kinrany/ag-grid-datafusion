use std::sync::Arc;

use ag_grid_datafusion::{GetRowsRequest, GetRowsResponse, Options};
use arrow_array::{BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::Column;
use datafusion::datasource::MemTable;
use datafusion::datasource::default_table_source::provider_as_source;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{JoinType, LogicalPlanBuilder};
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext, col};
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

const PRODUCTS: &[(&str, &str, f64, f64)] = &[
    ("Cloud Compute", "GPU Cluster A100", 1250.0, 56.0),
    ("Cloud Compute", "Elastic VM Fleet", 420.0, 60.0),
    ("Cloud Compute", "Serverless Functions", 240.0, 62.0),
    ("AI Inference", "LLM Inference API", 1180.0, 63.0),
    ("AI Inference", "Embedding Engine", 560.0, 67.0),
    ("AI Inference", "Vision Batch Pipeline", 890.0, 61.0),
    ("Storage", "Object Store Archive", 140.0, 74.0),
    ("Storage", "NVMe Block Volume", 260.0, 69.0),
    ("Storage", "Vector Index Store", 480.0, 71.0),
    ("Networking", "Global Edge CDN", 210.0, 64.0),
    ("Networking", "Private Mesh Gateway", 340.0, 58.0),
    ("Networking", "Dedicated Fiber Link", 490.0, 60.0),
    ("Security", "Zero-Trust IAM", 520.0, 78.0),
    ("Security", "DDoS Shield Pro", 460.0, 74.0),
    ("Security", "Secrets Vault Cloud", 380.0, 79.0),
    ("Analytics", "Lakehouse SQL Engine", 720.0, 68.0),
    ("Analytics", "Stream Telemetry Hub", 540.0, 70.0),
    ("Analytics", "BI Query Accelerator", 480.0, 71.0),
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
    optimized_plan: String,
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

struct StarSchemaBatches {
    regions: RecordBatch,
    products: RecordBatch,
    customers: RecordBatch,
    orders: RecordBatch,
}

fn generate_star_schema(row_count: usize) -> Result<StarSchemaBatches, String> {
    let mut rng = Rng::new(0xA6_61D0_DA7A_F051);

    // 1. regions (~20 rows)
    let regions_schema = Arc::new(Schema::new(vec![
        Field::new("region_id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
    ]));
    let mut region_ids = Vec::new();
    let mut region_names = Vec::new();
    let mut country_names = Vec::new();
    let mut next_region_id: i64 = 1;
    for (region, countries) in REGIONS {
        for country in *countries {
            region_ids.push(next_region_id);
            region_names.push(*region);
            country_names.push(*country);
            next_region_id += 1;
        }
    }
    let num_regions = region_ids.len();
    let regions_batch = RecordBatch::try_new(
        regions_schema,
        vec![
            Arc::new(Int64Array::from(region_ids)),
            Arc::new(StringArray::from(region_names)),
            Arc::new(StringArray::from(country_names)),
        ],
    )
    .map_err(|e| format!("failed to build regions RecordBatch: {e}"))?;

    // 2. products (18 rows across 6 categories)
    let products_schema = Arc::new(Schema::new(vec![
        Field::new("product_id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("product_name", DataType::Utf8, false),
        Field::new("unit_price", DataType::Float64, false),
        Field::new("base_margin", DataType::Float64, false),
    ]));
    let mut product_ids = Vec::with_capacity(PRODUCTS.len());
    let mut categories = Vec::with_capacity(PRODUCTS.len());
    let mut product_names = Vec::with_capacity(PRODUCTS.len());
    let mut unit_prices = Vec::with_capacity(PRODUCTS.len());
    let mut base_margins = Vec::with_capacity(PRODUCTS.len());
    for (idx, (category, product_name, unit_price, base_margin)) in PRODUCTS.iter().enumerate() {
        product_ids.push((idx + 1) as i64);
        categories.push(*category);
        product_names.push(*product_name);
        unit_prices.push(*unit_price);
        base_margins.push(*base_margin);
    }
    let products_batch = RecordBatch::try_new(
        products_schema,
        vec![
            Arc::new(Int64Array::from(product_ids)),
            Arc::new(StringArray::from(categories)),
            Arc::new(StringArray::from(product_names)),
            Arc::new(Float64Array::from(unit_prices)),
            Arc::new(Float64Array::from(base_margins)),
        ],
    )
    .map_err(|e| format!("failed to build products RecordBatch: {e}"))?;

    // 3. customers (scale between 500 and 2,000 based on row_count)
    let num_customers = (row_count / 25).clamp(500, 2_000);
    let customers_schema = Arc::new(Schema::new(vec![
        Field::new("customer_id", DataType::Int64, false),
        Field::new("customer", DataType::Utf8, true),
        Field::new("enterprise", DataType::Boolean, false),
        Field::new("region_id", DataType::Int64, false),
    ]));
    let mut customer_ids = Vec::with_capacity(num_customers);
    let mut customer_names: Vec<Option<String>> = Vec::with_capacity(num_customers);
    let mut customer_enterprises = Vec::with_capacity(num_customers);
    let mut customer_region_ids = Vec::with_capacity(num_customers);
    for i in 0..num_customers {
        customer_ids.push((i + 1) as i64);

        // ~3% NULL customers and ~1.5% empty strings to showcase blank / notBlank filters.
        let customer_roll = rng.next_usize(200);
        if customer_roll < 6 {
            customer_names.push(None);
        } else if customer_roll < 9 {
            customer_names.push(Some(String::new()));
        } else {
            let prefix = CUSTOMER_PREFIXES[rng.next_usize(CUSTOMER_PREFIXES.len())];
            let suffix = CUSTOMER_SUFFIXES[rng.next_usize(CUSTOMER_SUFFIXES.len())];
            let tier = (rng.next_usize(40) + 1) as u32;
            customer_names.push(Some(format!("{prefix} {suffix} #{tier}")));
        }

        let enterprise = rng.next_usize(100) < 42;
        customer_enterprises.push(enterprise);
        customer_region_ids.push((rng.next_usize(num_regions) + 1) as i64);
    }
    let customers_batch = RecordBatch::try_new(
        customers_schema,
        vec![
            Arc::new(Int64Array::from(customer_ids)),
            Arc::new(StringArray::from(customer_names)),
            Arc::new(BooleanArray::from(customer_enterprises.clone())),
            Arc::new(Int64Array::from(customer_region_ids)),
        ],
    )
    .map_err(|e| format!("failed to build customers RecordBatch: {e}"))?;

    // 4. orders (fact table: row_count rows)
    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("customer_id", DataType::Int64, false),
        Field::new("product_id", DataType::Int64, false),
        Field::new("deal_date", DataType::Date32, false),
        Field::new("units", DataType::Int64, false),
        Field::new("revenue", DataType::Float64, false),
        Field::new("margin_pct", DataType::Float64, false),
    ]));
    let mut ids = Vec::with_capacity(row_count);
    let mut order_customer_ids = Vec::with_capacity(row_count);
    let mut order_product_ids = Vec::with_capacity(row_count);
    let mut deal_dates = Vec::with_capacity(row_count);
    let mut units_vec = Vec::with_capacity(row_count);
    let mut revenues = Vec::with_capacity(row_count);
    let mut margins = Vec::with_capacity(row_count);

    // 2023-01-01 is 19358 days since 1970-01-01; span ~4 years (1460 days through end of 2026).
    const START_DAY: i32 = 19_358;
    const DAY_SPAN: usize = 1_460;

    for i in 0..row_count {
        ids.push((i + 1) as i64);

        let customer_idx = rng.next_usize(num_customers);
        let product_idx = rng.next_usize(PRODUCTS.len());
        let (_, _, base_price, base_margin) = PRODUCTS[product_idx];
        let enterprise = customer_enterprises[customer_idx];

        order_customer_ids.push((customer_idx + 1) as i64);
        order_product_ids.push((product_idx + 1) as i64);
        deal_dates.push(START_DAY + rng.next_usize(DAY_SPAN) as i32);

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
    let orders_batch = RecordBatch::try_new(
        orders_schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(order_customer_ids)),
            Arc::new(Int64Array::from(order_product_ids)),
            Arc::new(Date32Array::from(deal_dates)),
            Arc::new(Int64Array::from(units_vec)),
            Arc::new(Float64Array::from(revenues)),
            Arc::new(Float64Array::from(margins)),
        ],
    )
    .map_err(|e| format!("failed to build orders RecordBatch: {e}"))?;

    Ok(StarSchemaBatches {
        regions: regions_batch,
        products: products_batch,
        customers: customers_batch,
        orders: orders_batch,
    })
}

#[wasm_bindgen]
pub struct WasmGridEngine {
    df: DataFrame,
    row_count: usize,
    options: Options,
}

fn register_named_table(
    ctx: &SessionContext,
    name: &str,
    batch: RecordBatch,
) -> Result<DataFrame, JsError> {
    let schema = batch.schema();
    let table = Arc::new(
        MemTable::try_new(schema, vec![vec![batch]])
            .map_err(|e| JsError::new(&format!("failed to create {name} MemTable: {e}")))?,
    );
    ctx.register_table(
        name,
        Arc::clone(&table) as Arc<dyn datafusion::datasource::TableProvider>,
    )
    .map_err(|e| JsError::new(&format!("failed to register {name} table: {e}")))?;
    let plan = LogicalPlanBuilder::scan(
        name,
        provider_as_source(table as Arc<dyn datafusion::datasource::TableProvider>),
        None,
    )
    .and_then(|b| b.build())
    .map_err(|e| JsError::new(&format!("failed to scan {name} table: {e}")))?;
    Ok(DataFrame::new(ctx.state(), plan))
}

#[wasm_bindgen]
impl WasmGridEngine {
    #[wasm_bindgen(constructor)]
    pub fn new(row_count: usize) -> Result<WasmGridEngine, JsError> {
        let count = row_count.clamp(1, 500_000);
        let batches = generate_star_schema(count).map_err(|e| JsError::new(&e))?;

        let config = SessionConfig::new().with_target_partitions(1);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .map_err(|e| JsError::new(&format!("failed to build RuntimeEnv: {e}")))?;

        let ctx = SessionContext::new_with_config_rt(config, runtime_env);
        let regions_df = register_named_table(&ctx, "regions", batches.regions)?;
        let products_df = register_named_table(&ctx, "products", batches.products)?;
        let customers_df = register_named_table(&ctx, "customers", batches.customers)?;
        let orders_df = register_named_table(&ctx, "orders", batches.orders)?;

        let df = orders_df
            .join(
                customers_df,
                JoinType::Inner,
                &["customer_id"],
                &["customer_id"],
                None,
            )
            .map_err(|e| JsError::new(&format!("failed to join customers: {e}")))?
            .join(
                products_df,
                JoinType::Inner,
                &["product_id"],
                &["product_id"],
                None,
            )
            .map_err(|e| JsError::new(&format!("failed to join products: {e}")))?
            .join(
                regions_df,
                JoinType::Inner,
                &["region_id"],
                &["region_id"],
                None,
            )
            .map_err(|e| JsError::new(&format!("failed to join regions: {e}")))?
            .select(vec![
                col(Column::new(Some("orders"), "id")),
                col(Column::new(Some("regions"), "region")),
                col(Column::new(Some("regions"), "country")),
                col(Column::new(Some("products"), "category")),
                col(Column::new(Some("products"), "product_name")),
                col(Column::new(Some("customers"), "customer")),
                col(Column::new(Some("orders"), "deal_date")),
                col(Column::new(Some("orders"), "units")),
                col(Column::new(Some("orders"), "revenue")),
                col(Column::new(Some("orders"), "margin_pct")),
                col(Column::new(Some("customers"), "enterprise")),
            ])
            .map_err(|e| JsError::new(&format!("failed to project joined columns: {e}")))?;

        let options = Options::new()
            .with_id_column("id")
            .with_row_id_field("__row_id");

        Ok(Self {
            df,
            row_count: count,
            options,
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
        let planned = ag_grid_datafusion::plan_get_rows(self.df.clone(), &request, &self.options)
            .await
            .map_err(|e| JsError::new(&format!("query planning failed: {e}")))?;

        let logical_plan = format!("{}", planned.rows_df.logical_plan().display_indent());
        let optimized_plan = match planned.rows_df.clone().into_optimized_plan() {
            Ok(plan) => format!("{}", plan.display_indent()),
            Err(_) => logical_plan.clone(),
        };
        let is_grouping = planned.is_grouping;

        let response = planned
            .execute()
            .await
            .map_err(|e| JsError::new(&format!("query execution failed: {e}")))?;
        let execution_ms = (now_ms() - start).max(0.0);

        let payload = QueryResultPayload {
            response,
            logical_plan,
            optimized_plan,
            execution_ms,
            is_grouping,
        };

        serde_json::to_string(&payload)
            .map_err(|e| JsError::new(&format!("failed to serialize response: {e}")))
    }

    pub async fn distinct_values(&self, col_id: &str) -> Result<String, JsError> {
        let values = ag_grid_datafusion::distinct_values_with_options(
            self.df.clone(),
            col_id,
            None,
            &self.options,
        )
        .await
        .map_err(|e| JsError::new(&format!("distinct_values failed: {e}")))?;

        serde_json::to_string(&values)
            .map_err(|e| JsError::new(&format!("failed to serialize distinct values: {e}")))
    }
}
