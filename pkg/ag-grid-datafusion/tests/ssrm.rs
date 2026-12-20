//! Integration tests for `ag-grid-datafusion`.

use std::sync::Arc;

use ag_grid_datafusion::{Error, RequestJson as Request, ResponseJson as Response};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::{DataFrame, SessionContext};
use serde_json::{Value, json};

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("athlete", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("sport", DataType::Utf8, false),
        Field::new("gold", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("active", DataType::Boolean, true),
        Field::new("event_date", DataType::Date32, true),
        Field::new(
            "recorded_at",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("col with space", DataType::Utf8, true),
    ]));

    // Days since 1970-01-01:
    // 2024-01-15 = 19737
    // 2024-03-10 = 19792
    // 2024-06-20 = 19894
    // 2024-12-01 = 20058
    let d1 = 19737;
    let d2 = 19792;
    let d3 = 19894;
    let d4 = 20058;

    let day_us = 86_400_i64 * 1_000_000;
    let ts1 = i64::from(d1) * day_us + 9 * 3600 * 1_000_000; // 2024-01-15 09:00:00
    let ts2 = i64::from(d2) * day_us + 14 * 3600 * 1_000_000; // 2024-03-10 14:00:00
    let ts3 = i64::from(d3) * day_us + 18 * 3600 * 1_000_000; // 2024-06-20 18:00:00
    let ts4 = i64::from(d4) * day_us + 12 * 3600 * 1_000_000; // 2024-12-01 12:00:00

    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
        Arc::new(StringArray::from(vec![
            Some("Alice"),
            Some("Bob"),
            Some("Charlie"),
            Some("Diana"),
            Some("   "),
            None,
        ])),
        Arc::new(StringArray::from(vec![
            Some("USA"),
            Some("USA"),
            Some("Canada"),
            Some("Canada"),
            Some("UK"),
            None,
        ])),
        Arc::new(StringArray::from(vec![
            "Swimming", "Track", "Swimming", "Track", "Swimming", "Track",
        ])),
        Arc::new(Int64Array::from(vec![
            Some(5),
            Some(2),
            Some(3),
            Some(4),
            Some(1),
            None,
        ])),
        Arc::new(Float64Array::from(vec![
            Some(9.5),
            Some(7.2),
            Some(8.8),
            Some(9.1),
            Some(6.0),
            None,
        ])),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            Some(true),
            Some(false),
            Some(true),
            None,
        ])),
        Arc::new(Date32Array::from(vec![
            Some(d1),
            Some(d2),
            Some(d3),
            Some(d4),
            Some(d1),
            None,
        ])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(ts1),
            Some(ts2),
            Some(ts3),
            Some(ts4),
            Some(ts1),
            None,
        ])),
        Arc::new(StringArray::from(vec![
            Some("alpha_1"),
            Some("beta%2"),
            Some("gamma"),
            Some("delta"),
            Some("epsilon"),
            None,
        ])),
    ];

    RecordBatch::try_new(schema, columns).expect("valid sample batch")
}

async fn setup_df() -> DataFrame {
    let ctx = SessionContext::new();
    ctx.register_batch("athletes", sample_batch())
        .expect("register batch");
    ctx.table("athletes").await.expect("athletes table")
}

fn parse_req(json: Value) -> Request {
    serde_json::from_value(json).expect("valid Request")
}

async fn run_query(df: DataFrame, req: &Request) -> ag_grid_datafusion::Result<Response> {
    req.execute(df).await
}

async fn get_rows(df: DataFrame, req: &Request) -> ag_grid_datafusion::Result<Response> {
    run_query(df, req).await
}

async fn run_distinct(
    df: DataFrame,
    col_id: &str,
    filter_model: Option<&Value>,
) -> ag_grid_datafusion::Result<Vec<Value>> {
    let mut req = json!({
        "rowGroupCols": [{ "id": col_id, "field": col_id }],
        "valueCols": [],
        "sortModel": [{ "colId": col_id, "sort": "asc" }]
    });
    if let Some(fm) = filter_model {
        req["filterModel"] = fm.clone();
    }
    let req: Request = serde_json::from_value(req)?;
    let resp = req.execute(df).await?;
    Ok(resp
        .row_data
        .into_iter()
        .map(|mut map| map.remove(col_id).unwrap_or(Value::Null))
        .collect())
}

async fn distinct_values(
    df: DataFrame,
    col_id: &str,
    filter_model: Option<&Value>,
) -> ag_grid_datafusion::Result<Vec<Value>> {
    run_distinct(df, col_id, filter_model).await
}

#[tokio::test]
async fn pagination_and_infinite_row_model_wire_compat() {
    let df = setup_df().await;

    // Minimal Infinite Row Model payload (no rowGroupCols/valueCols/pivotMode/etc.)
    let req = parse_req(json!({
        "startRow": 1,
        "endRow": 4,
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));

    let resp = get_rows(df, &req).await.unwrap();
    assert_eq!(resp.row_count, Some(6));
    assert_eq!(resp.row_data.len(), 3);
    let ids: Vec<i64> = resp
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![2, 3, 4]);

    assert_eq!(resp.row_count, Some(6));
    assert_eq!(resp.row_data.len(), 3);
}

#[tokio::test]
async fn text_filters_case_insensitive_and_sensitive_and_blanks() {
    let df = setup_df().await;

    // Case-insensitive contains (default)
    let req = parse_req(json!({
        "filterModel": {
            "athlete": { "filterType": "text", "type": "contains", "filter": "ALI" }
        }
    }));
    let resp = get_rows(df.clone(), &req).await.unwrap();
    assert_eq!(resp.row_count, Some(1));
    assert_eq!(resp.row_data[0]["athlete"], json!("Alice"));

    // Special characters in column name + LIKE metacharacters (`%`, `_`) escaped
    let req_special = parse_req(json!({
        "filterModel": {
            "col with space": { "filterType": "text", "type": "contains", "filter": "%" }
        }
    }));
    let resp_special = get_rows(df.clone(), &req_special).await.unwrap();
    assert_eq!(resp_special.row_count, Some(1));
    assert_eq!(resp_special.row_data[0]["id"], json!(2));

    // Blank matches both NULL and whitespace-only strings
    let req_blank = parse_req(json!({
        "filterModel": {
            "athlete": { "filterType": "text", "type": "blank" }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_blank = get_rows(df.clone(), &req_blank).await.unwrap();
    let blank_ids: Vec<i64> = resp_blank
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(blank_ids, vec![5, 6]);

    // NotBlank excludes both NULL and whitespace-only strings
    let req_not_blank = parse_req(json!({
        "filterModel": {
            "athlete": { "filterType": "text", "type": "notBlank" }
        }
    }));
    let resp_not_blank = get_rows(df, &req_not_blank).await.unwrap();
    assert_eq!(resp_not_blank.row_count, Some(4));
}

#[tokio::test]
async fn number_and_bigint_filters_including_fractional_on_int() {
    let df = setup_df().await;

    // Fractional float threshold on Int64 column (`gold > 2.5` => 3, 4, 5)
    let req = parse_req(json!({
        "filterModel": {
            "gold": { "filterType": "number", "type": "greaterThan", "filter": 2.5 }
        },
        "sortModel": [{ "colId": "gold", "sort": "asc" }]
    }));
    let resp = get_rows(df.clone(), &req).await.unwrap();
    let golds: Vec<i64> = resp
        .row_data
        .iter()
        .map(|r| r["gold"].as_i64().unwrap())
        .collect();
    assert_eq!(golds, vec![3, 4, 5]);

    // Number inRange
    let req_range = parse_req(json!({
        "filterModel": {
            "score": { "filterType": "number", "type": "inRange", "filter": 8.0, "filterTo": 9.2 }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_range = get_rows(df.clone(), &req_range).await.unwrap();
    let ids: Vec<i64> = resp_range
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![3, 4]);

    // BigInt filter with stringified integer wire format
    let req_bigint = parse_req(json!({
        "filterModel": {
            "gold": { "filterType": "bigint", "type": "greaterThanOrEqual", "filter": "4" }
        }
    }));
    let resp_bigint = get_rows(df, &req_bigint).await.unwrap();
    assert_eq!(resp_bigint.row_count, Some(2));
}

#[tokio::test]
async fn date_filters_on_date32_and_timestamp() {
    let df = setup_df().await;

    // AG Grid sends "YYYY-MM-DD 00:00:00" for Date Filter
    let req_date32 = parse_req(json!({
        "filterModel": {
            "event_date": { "filterType": "date", "type": "equals", "dateFrom": "2024-01-15 00:00:00" }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp = get_rows(df.clone(), &req_date32).await.unwrap();
    let ids: Vec<i64> = resp
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 5]);

    // Same date string against a Timestamp column with non-midnight time (09:00:00)
    let req_ts = parse_req(json!({
        "filterModel": {
            "recorded_at": { "filterType": "date", "type": "equals", "dateFrom": "2024-01-15 00:00:00" }
        }
    }));
    let resp_ts = get_rows(df.clone(), &req_ts).await.unwrap();
    assert_eq!(resp_ts.row_count, Some(2));

    // Date inRange
    let req_range = parse_req(json!({
        "filterModel": {
            "event_date": {
                "filterType": "date",
                "type": "inRange",
                "dateFrom": "2024-03-01",
                "dateTo": "2024-07-01"
            }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_range = get_rows(df, &req_range).await.unwrap();
    let ids: Vec<i64> = resp_range
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![2, 3]);
}

#[tokio::test]
async fn set_combined_multi_and_boolean_filters() {
    let df = setup_df().await;

    // Set filter on Int64 column with stringified values + null
    let req_set = parse_req(json!({
        "filterModel": {
            "gold": { "filterType": "set", "values": ["5", null] }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_set = get_rows(df.clone(), &req_set).await.unwrap();
    let ids: Vec<i64> = resp_set
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 6]);

    // Empty Set filter matches 0 rows
    let req_empty_set = parse_req(json!({
        "filterModel": {
            "country": { "filterType": "set", "values": [] }
        }
    }));
    let resp_empty_set = get_rows(df.clone(), &req_empty_set).await.unwrap();
    assert_eq!(resp_empty_set.row_count, Some(0));

    // Combined filter (v30+ `conditions` with OR)
    let req_combined = parse_req(json!({
        "filterModel": {
            "country": {
                "filterType": "text",
                "operator": "OR",
                "conditions": [
                    { "filterType": "text", "type": "equals", "filter": "USA" },
                    { "filterType": "text", "type": "equals", "filter": "UK" }
                ]
            }
        }
    }));
    let resp_combined = get_rows(df.clone(), &req_combined).await.unwrap();
    assert_eq!(resp_combined.row_count, Some(3));

    // Legacy combined filter (`condition1` / `condition2`)
    let req_legacy = parse_req(json!({
        "filterModel": {
            "gold": {
                "filterType": "number",
                "operator": "AND",
                "condition1": { "type": "greaterThanOrEqual", "filter": 2 },
                "condition2": { "type": "lessThanOrEqual", "filter": 4 }
            }
        }
    }));
    let resp_legacy = get_rows(df.clone(), &req_legacy).await.unwrap();
    assert_eq!(resp_legacy.row_count, Some(3));

    // Multi filter combining Text + Set
    let req_multi = parse_req(json!({
        "filterModel": {
            "country": {
                "filterType": "multi",
                "filterModels": [
                    { "filterType": "text", "type": "startsWith", "filter": "u" },
                    { "filterType": "set", "values": ["USA", "Canada"] },
                    null
                ]
            }
        }
    }));
    let resp_multi = get_rows(df.clone(), &req_multi).await.unwrap();
    assert_eq!(resp_multi.row_count, Some(2));

    // Boolean filter
    let req_bool = parse_req(json!({
        "filterModel": {
            "active": { "filterType": "boolean", "type": "equals", "filter": false }
        }
    }));
    let resp_bool = get_rows(df, &req_bool).await.unwrap();
    assert_eq!(resp_bool.row_count, Some(2));
}

#[tokio::test]
async fn row_grouping_aggregations_drilldown_and_auto_column_sort() {
    let df = setup_df().await;

    // Top-level group by country, aggregate sum(gold) and avg(score), sorted by ag-Grid-AutoColumn asc
    let req_top = parse_req(json!({
        "rowGroupCols": [
            { "id": "country", "displayName": "Country", "field": "country" },
            { "id": "sport", "displayName": "Sport", "field": "sport" }
        ],
        "valueCols": [
            { "id": "gold", "displayName": "Gold", "field": "gold", "aggFunc": "sum" },
            { "id": "score", "displayName": "Score", "field": "score", "aggFunc": "avg" }
        ],
        "groupKeys": [],
        "sortModel": [
            { "colId": "ag-Grid-AutoColumn", "sort": "asc" }
        ]
    }));

    let resp_top = get_rows(df.clone(), &req_top).await.unwrap();
    assert_eq!(resp_top.row_count, Some(4)); // Canada, UK, USA, null
    assert_eq!(resp_top.row_data[0]["country"], json!("Canada"));
    assert_eq!(resp_top.row_data[0]["gold"], json!(7)); // 3 + 4
    assert_eq!(resp_top.row_data[1]["country"], json!("UK"));
    assert_eq!(resp_top.row_data[1]["gold"], json!(1));
    assert_eq!(resp_top.row_data[2]["country"], json!("USA"));
    assert_eq!(resp_top.row_data[2]["gold"], json!(7)); // 5 + 2
    assert_eq!(resp_top.row_data[3]["country"], Value::Null);

    // Drill into groupKeys: ["USA"] -> groups by sport
    let req_level2 = parse_req(json!({
        "rowGroupCols": [
            { "id": "country", "field": "country" },
            { "id": "sport", "field": "sport" }
        ],
        "valueCols": [
            { "id": "gold", "field": "gold", "aggFunc": "sum" }
        ],
        "groupKeys": ["USA"],
        "sortModel": [
            { "colId": "sport", "sort": "asc" }
        ]
    }));
    let resp_l2 = get_rows(df.clone(), &req_level2).await.unwrap();
    assert_eq!(resp_l2.row_count, Some(2));
    assert_eq!(resp_l2.row_data[0]["sport"], json!("Swimming"));
    assert_eq!(resp_l2.row_data[0]["gold"], json!(5));
    assert_eq!(resp_l2.row_data[1]["sport"], json!("Track"));
    assert_eq!(resp_l2.row_data[1]["gold"], json!(2));

    // Drill into leaf level: groupKeys: ["USA", "Swimming"]
    let req_leaf = parse_req(json!({
        "rowGroupCols": [
            { "id": "country", "field": "country" },
            { "id": "sport", "field": "sport" }
        ],
        "valueCols": [
            { "id": "gold", "field": "gold", "aggFunc": "sum" }
        ],
        "groupKeys": ["USA", "Swimming"],
        "sortModel": [
            { "colId": "ag-Grid-AutoColumn", "sort": "asc" }
        ]
    }));
    let resp_leaf = get_rows(df.clone(), &req_leaf).await.unwrap();
    assert_eq!(resp_leaf.row_count, Some(1));
    assert_eq!(resp_leaf.row_data[0]["athlete"], json!("Alice"));

    // Drill into NULL group bucket
    let req_null_group = parse_req(json!({
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "groupKeys": [null]
    }));
    let resp_null = get_rows(df, &req_null_group).await.unwrap();
    assert_eq!(resp_null.row_count, Some(1));
    assert_eq!(resp_null.row_data[0]["id"], json!(6));
}

#[tokio::test]
async fn distinct_values_for_set_filter() {
    let df = setup_df().await;

    let all_countries = distinct_values(df.clone(), "country", None).await.unwrap();
    assert_eq!(
        all_countries,
        vec![json!("Canada"), json!("UK"), json!("USA"), Value::Null]
    );

    // Distinct values filtered by another column
    let filter_model = json!({
        "sport": { "filterType": "text", "type": "equals", "filter": "Swimming" }
    });
    let swimming_countries = distinct_values(df, "country", Some(&filter_model))
        .await
        .unwrap();
    assert_eq!(
        swimming_countries,
        vec![json!("Canada"), json!("UK"), json!("USA")]
    );
}

#[tokio::test]
async fn validation_and_error_cases() {
    let df = setup_df().await;

    // Unknown column in pivotCols when pivotMode is true
    let req_bad_pivot = parse_req(json!({
        "pivotMode": true,
        "pivotCols": [{ "id": "nonexistent_pivot" }]
    }));
    assert!(matches!(
        get_rows(df.clone(), &req_bad_pivot).await,
        Err(Error::UnknownColumn(c)) if c == "nonexistent_pivot"
    ));

    // pivotCols ignored when pivotMode is false
    let req_pivot_off = parse_req(json!({
        "pivotMode": false,
        "pivotCols": [{ "id": "sport" }]
    }));
    assert!(get_rows(df.clone(), &req_pivot_off).await.is_ok());

    // Unknown column in filterModel
    let req_bad_col = parse_req(json!({
        "filterModel": {
            "nonexistent": { "filterType": "text", "type": "equals", "filter": "x" }
        }
    }));
    assert!(matches!(
        get_rows(df.clone(), &req_bad_col).await,
        Err(Error::UnknownColumn(c)) if c == "nonexistent"
    ));

    // groupKeys longer than rowGroupCols
    let req_bad_keys = parse_req(json!({
        "rowGroupCols": [{ "id": "country" }],
        "groupKeys": ["USA", "Swimming"]
    }));
    assert!(matches!(
        get_rows(df.clone(), &req_bad_keys).await,
        Err(Error::InvalidGroupKeys {
            group_keys_len: 2,
            row_group_cols_len: 1
        })
    ));

    // endRow < startRow
    let req_bad_range = parse_req(json!({
        "startRow": 10,
        "endRow": 5
    }));
    assert!(matches!(
        get_rows(df.clone(), &req_bad_range).await,
        Err(Error::InvalidRowRange { .. })
    ));

    // Unsupported aggFunc
    let req_bad_agg = parse_req(json!({
        "rowGroupCols": [{ "id": "country" }],
        "valueCols": [{ "id": "gold", "aggFunc": "median" }]
    }));
    assert!(matches!(
        get_rows(df, &req_bad_agg).await,
        Err(Error::UnsupportedAggFunc(f)) if f == "median"
    ));
}

#[tokio::test]
async fn execute_request_returns_rows_and_count() {
    let df = setup_df().await;

    let req = parse_req(json!({
        "startRow": 0,
        "endRow": 2,
        "sortModel": [{ "colId": "id", "sort": "desc" }]
    }));

    let resp = req.execute(df).await.unwrap();
    assert_eq!(resp.row_count, Some(6));
    assert_eq!(resp.row_data.len(), 2);
    assert_eq!(resp.row_data[0]["id"], json!(6));
    assert_eq!(resp.row_data[1]["id"], json!(5));
}

#[tokio::test]
async fn timestamp_in_range_mixed_midnight_and_time() {
    let df = setup_df().await;

    // ts1 = 2024-01-15 09:00:00, ts2 = 2024-03-10 14:00:00,
    // ts3 = 2024-06-20 18:00:00, ts4 = 2024-12-01 12:00:00.
    // dateFrom is midnight, dateTo has non-zero time -> both must be compared as Timestamp.
    let req = parse_req(json!({
        "filterModel": {
            "recorded_at": {
                "filterType": "date",
                "type": "inRange",
                "dateFrom": "2024-01-15 00:00:00",
                "dateTo": "2024-03-10 14:00:00"
            }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp = get_rows(df.clone(), &req).await.unwrap();
    let ids: Vec<_> = resp.row_data.iter().map(|r| r["id"].clone()).collect();
    assert_eq!(ids, vec![json!(1), json!(2), json!(5)]);

    // Tighter upper bound excludes ts2 (14:00:00).
    let req_excl = parse_req(json!({
        "filterModel": {
            "recorded_at": {
                "filterType": "date",
                "type": "inRange",
                "dateFrom": "2024-01-15 00:00:00",
                "dateTo": "2024-03-10 13:59:59"
            }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_excl = get_rows(df.clone(), &req_excl).await.unwrap();
    let ids_excl: Vec<_> = resp_excl.row_data.iter().map(|r| r["id"].clone()).collect();
    assert_eq!(ids_excl, vec![json!(1), json!(5)]);

    // Reverse: dateFrom has non-zero time, dateTo is midnight.
    let req_rev = parse_req(json!({
        "filterModel": {
            "recorded_at": {
                "filterType": "date",
                "type": "inRange",
                "dateFrom": "2024-01-15 10:00:00",
                "dateTo": "2024-06-21 00:00:00"
            }
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_rev = get_rows(df, &req_rev).await.unwrap();
    let ids_rev: Vec<_> = resp_rev.row_data.iter().map(|r| r["id"].clone()).collect();
    assert_eq!(ids_rev, vec![json!(2), json!(3)]);
}

#[tokio::test]
async fn number_filter_out_of_range_on_unsigned_and_narrow_ints() {
    use arrow_array::{Int8Array, UInt64Array};

    let schema = Arc::new(Schema::new(vec![
        Field::new("u64_col", DataType::UInt64, false),
        Field::new("i8_col", DataType::Int8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![0_u64, 5, 10])),
            Arc::new(Int8Array::from(vec![-10_i8, 0, 120])),
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let df = ctx.read_batch(batch).unwrap();

    // greaterThan -5 on UInt64 must match all 3 rows (including 0), not saturate -5 to 0.
    let req_gt_neg = parse_req(json!({
        "filterModel": {
            "u64_col": { "filterType": "number", "type": "greaterThan", "filter": -5 }
        },
        "sortModel": [{ "colId": "u64_col", "sort": "asc" }]
    }));
    let resp = get_rows(df.clone(), &req_gt_neg).await.unwrap();
    let vals: Vec<_> = resp.row_data.iter().map(|r| r["u64_col"].clone()).collect();
    assert_eq!(vals, vec![json!(0), json!(5), json!(10)]);

    // equals 1000 on Int8 must match 0 rows, not saturate 1000 to 127.
    let req_eq_big = parse_req(json!({
        "filterModel": {
            "i8_col": { "filterType": "number", "type": "equals", "filter": 1000 }
        }
    }));
    let resp_big = get_rows(df.clone(), &req_eq_big).await.unwrap();
    assert_eq!(resp_big.row_count, Some(0));

    // inRange [-5, 5] on UInt64 must match 0 and 5.
    let req_range = parse_req(json!({
        "filterModel": {
            "u64_col": { "filterType": "number", "type": "inRange", "filter": -5, "filterTo": 5 }
        },
        "sortModel": [{ "colId": "u64_col", "sort": "asc" }]
    }));
    let resp_range = get_rows(df.clone(), &req_range).await.unwrap();
    let range_vals: Vec<_> = resp_range
        .row_data
        .iter()
        .map(|r| r["u64_col"].clone())
        .collect();
    assert_eq!(range_vals, vec![json!(0), json!(5)]);

    // GroupKey::Float out of range on UInt64 must return UnsupportedFilter instead of saturating.
    let req_group_key = parse_req(json!({
        "rowGroupCols": [{ "id": "u64_col", "field": "u64_col" }],
        "groupKeys": [-5.0]
    }));
    assert!(matches!(
        get_rows(df, &req_group_key).await,
        Err(Error::UnsupportedFilter { .. })
    ));
}

#[tokio::test]
async fn col_id_to_field_resolution_for_column_vo_and_aliases() {
    let df = setup_df().await;

    // ColumnVO with id != field: filter and sort by colId should resolve to underlying field.
    let req = parse_req(json!({
        "rowGroupCols": [{ "id": "grp_country", "field": "country" }],
        "valueCols": [{ "id": "sum_gold", "field": "gold", "aggFunc": "sum" }],
        "filterModel": {
            "grp_country": { "filterType": "text", "type": "notBlank" }
        },
        "sortModel": [
            { "colId": "sum_gold", "sort": "desc" },
            { "colId": "grp_country", "sort": "asc" }
        ]
    }));
    let resp = get_rows(df.clone(), &req).await.unwrap();
    assert_eq!(resp.row_count, Some(3));
    assert_eq!(resp.row_data[0]["country"], json!("Canada"));
    assert_eq!(resp.row_data[0]["gold"], json!(7));
    assert_eq!(resp.row_data[1]["country"], json!("USA"));
    assert_eq!(resp.row_data[1]["gold"], json!(7));
    assert_eq!(resp.row_data[2]["country"], json!("UK"));
    assert_eq!(resp.row_data[2]["gold"], json!(1));
}

#[tokio::test]
async fn advanced_filter_nested_joins_all_types_and_set_null_semantics() {
    let df = setup_df().await;

    // Nested join: (country = "USA" OR sport = "Track") AND (gold >= 2 OR active = true)
    // Rows in sample_batch:
    //   1: Alice,   USA,    Swimming, gold=5, score=9.5, active=true,  2024-01-15 09:00
    //   2: Bob,     USA,    Track,    gold=2, score=7.2, active=false, 2024-03-10 14:00
    //   3: Charlie, Canada, Swimming, gold=3, score=8.8, active=true,  2024-06-20 18:00
    //   4: Diana,   Canada, Track,    gold=4, score=9.1, active=false, 2024-12-01 12:00
    //   5: "   ",   UK,     Swimming, gold=1, score=6.0, active=true,  2024-01-15 09:00
    //   6: NULL,    NULL,   Track,    gold=N, score=N,   active=NULL,  NULL
    let req_nested = parse_req(json!({
        "filterModel": {
            "filterType": "join",
            "type": "AND",
            "conditions": [
                {
                    "filterType": "join",
                    "type": "OR",
                    "conditions": [
                        { "filterType": "text", "colId": "country", "type": "equals", "filter": "usa" },
                        { "filterType": "object", "colId": "sport", "type": "equals", "filter": "Track" }
                    ]
                },
                {
                    "filterType": "join",
                    "type": "OR",
                    "conditions": [
                        { "filterType": "bigint", "colId": "gold", "type": "greaterThanOrEqual", "filter": "4" },
                        { "filterType": "boolean", "colId": "active", "type": "false" }
                    ]
                }
            ]
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp = get_rows(df.clone(), &req_nested).await.unwrap();
    let ids: Vec<i64> = resp
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    // 1 matches (USA & gold>=4), 2 matches (USA/Track & active=false), 4 matches (Track & gold>=4/active=false)
    assert_eq!(ids, vec![1, 2, 4]);

    // Number, Date, and DateTime advanced filters (using "filter" field)
    let req_date = parse_req(json!({
        "filterModel": {
            "filterType": "join",
            "type": "AND",
            "conditions": [
                { "filterType": "number", "colId": "score", "type": "greaterThan", "filter": 7.0 },
                { "filterType": "date", "colId": "event_date", "type": "greaterThanOrEqual", "filter": "2024-03-10" },
                { "filterType": "dateTime", "colId": "recorded_at", "type": "lessThan", "filter": "2024-12-01 00:00:00" }
            ]
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_date = get_rows(df.clone(), &req_date).await.unwrap();
    let date_ids: Vec<i64> = resp_date
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(date_ids, vec![2, 3]);

    // Set advanced filter: isAnyOf
    let req_any = parse_req(json!({
        "filterModel": {
            "filterType": "set",
            "colId": "country",
            "type": "isAnyOf",
            "values": ["UK", null]
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_any = get_rows(df.clone(), &req_any).await.unwrap();
    let any_ids: Vec<i64> = resp_any
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(any_ids, vec![5, 6]);

    // Set advanced filter: isNoneOf WITHOUT null -> must include NULL rows (id=6)
    let req_none_keep_null = parse_req(json!({
        "filterModel": {
            "filterType": "set",
            "colId": "country",
            "type": "isNoneOf",
            "values": ["USA", "Canada"]
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_none_keep_null = get_rows(df.clone(), &req_none_keep_null).await.unwrap();
    let none_keep_ids: Vec<i64> = resp_none_keep_null
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(none_keep_ids, vec![5, 6]);

    // Set advanced filter: isNoneOf WITH null -> must exclude NULL rows (id=6)
    let req_none_excl_null = parse_req(json!({
        "filterModel": {
            "filterType": "set",
            "colId": "country",
            "type": "isNoneOf",
            "values": ["USA", "Canada", null]
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_none_excl_null = get_rows(df.clone(), &req_none_excl_null).await.unwrap();
    let none_excl_ids: Vec<i64> = resp_none_excl_null
        .row_data
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(none_excl_ids, vec![5]);

    // Set advanced filter: isNoneOf [null] -> IS NOT NULL
    let req_none_only_null = parse_req(json!({
        "filterModel": {
            "filterType": "set",
            "colId": "country",
            "type": "isNoneOf",
            "values": [null]
        },
        "sortModel": [{ "colId": "id", "sort": "asc" }]
    }));
    let resp_none_only_null = get_rows(df.clone(), &req_none_only_null).await.unwrap();
    assert_eq!(resp_none_only_null.row_count, Some(5));

    // Set advanced filter: isNoneOf [] -> matches all rows
    let req_none_empty = parse_req(json!({
        "filterModel": {
            "filterType": "set",
            "colId": "country",
            "type": "isNoneOf",
            "values": []
        }
    }));
    let resp_none_empty = get_rows(df.clone(), &req_none_empty).await.unwrap();
    assert_eq!(resp_none_empty.row_count, Some(6));

    // Empty join is a no-op (matches all rows)
    let empty_join_req = parse_req(json!({
        "filterModel": {
            "filterType": "join",
            "type": "AND",
            "conditions": []
        }
    }));
    let resp_empty_join = get_rows(df.clone(), &empty_join_req).await.unwrap();
    assert_eq!(resp_empty_join.row_count, Some(6));

    // distinct_values with AdvancedFilterModel
    let adv_filter = json!({
        "filterType": "join",
        "type": "AND",
        "conditions": [
            { "filterType": "text", "colId": "sport", "type": "equals", "filter": "Swimming" },
            { "filterType": "number", "colId": "gold", "type": "greaterThan", "filter": 2 }
        ]
    });
    let distinct = distinct_values(df, "country", Some(&adv_filter))
        .await
        .unwrap();
    assert_eq!(distinct, vec![json!("Canada"), json!("USA")]);
}

#[tokio::test]
async fn server_side_pivoting_single_multi_nulls_sorting_and_caps() {
    let df = setup_df().await;

    // 1. Single-column pivot by `sport`, grouped by `country`, valueCol with id != field (`sum_gold` -> `gold`),
    //    sorted descending by generated pivot column `Swimming_sum_gold`.
    let req_single = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "pivotCols": [{ "id": "sport", "field": "sport" }],
        "valueCols": [{ "id": "sum_gold", "field": "gold", "aggFunc": "sum" }],
        "sortModel": [{ "colId": "Swimming_sum_gold", "sort": "desc" }]
    }));
    let resp = get_rows(df.clone(), &req_single).await.unwrap();
    assert_eq!(resp.row_count, Some(4)); // Canada, UK, USA, null
    assert_eq!(
        resp.pivot_result_fields,
        Some(vec![
            "Swimming_sum_gold".to_owned(),
            "Track_sum_gold".to_owned()
        ])
    );
    // Swimming gold: USA=5, Canada=3, UK=1, null=null
    assert_eq!(resp.row_data[0]["country"], json!("USA"));
    assert_eq!(resp.row_data[0]["Swimming_sum_gold"], json!(5));
    assert_eq!(resp.row_data[0]["Track_sum_gold"], json!(2));
    assert_eq!(resp.row_data[1]["country"], json!("Canada"));
    assert_eq!(resp.row_data[1]["Swimming_sum_gold"], json!(3));
    assert_eq!(resp.row_data[1]["Track_sum_gold"], json!(4));
    assert_eq!(resp.row_data[2]["country"], json!("UK"));
    assert_eq!(resp.row_data[2]["Swimming_sum_gold"], json!(1));
    assert_eq!(resp.row_data[2]["Track_sum_gold"], Value::Null);
    assert_eq!(resp.row_data[3]["country"], Value::Null);

    // 2. Multi-column pivot (`active` + `sport`) including NULL pivot value (default separator `_`).
    let req_multi = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [],
        "pivotCols": [
            { "id": "active", "field": "active" },
            { "id": "sport", "field": "sport" }
        ],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }]
    }));
    let resp_multi = get_rows(df.clone(), &req_multi).await.unwrap();
    // With rowGroupCols empty and valueCols non-empty -> 1 root summary row.
    assert_eq!(resp_multi.row_count, Some(1));
    assert_eq!(resp_multi.row_data.len(), 1);
    let fields = resp_multi.pivot_result_fields.unwrap();
    assert_eq!(
        fields,
        vec!["false_Track_gold", "true_Swimming_gold", "null_Track_gold"]
    );
    assert_eq!(resp_multi.row_data[0]["false_Track_gold"], json!(6)); // 2 + 4
    assert_eq!(resp_multi.row_data[0]["true_Swimming_gold"], json!(9)); // 5 + 3 + 1
    assert_eq!(resp_multi.row_data[0]["null_Track_gold"], Value::Null);

    // 3. pivotMode: true with pivotCols empty -> pure aggregation (never returns raw leaf rows).
    let req_pivot_no_cols = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [],
        "pivotCols": [],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }]
    }));
    let resp_no_cols = get_rows(df.clone(), &req_pivot_no_cols).await.unwrap();
    assert_eq!(resp_no_cols.pivot_result_fields, None);
    assert_eq!(resp_no_cols.row_count, Some(1));
    assert_eq!(resp_no_cols.row_data[0]["gold"], json!(15)); // 5+2+3+4+1

    // pivotMode: true with pivotCols empty AND valueCols empty -> 0 rows.
    let req_pivot_empty = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [],
        "pivotCols": [],
        "valueCols": []
    }));
    let resp_empty = get_rows(df.clone(), &req_pivot_empty).await.unwrap();
    assert_eq!(resp_empty.row_count, Some(0));
    assert!(resp_empty.row_data.is_empty());

    // 4. `pivotCols` non-empty + `valueCols` empty -> `pivotResultFields: []`, distinct group rows.
    let req_no_vals = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "pivotCols": [{ "id": "sport", "field": "sport" }],
        "valueCols": []
    }));
    let resp_no_vals = get_rows(df.clone(), &req_no_vals).await.unwrap();
    assert_eq!(resp_no_vals.pivot_result_fields, Some(vec![]));
    assert_eq!(resp_no_vals.row_count, Some(4));

    // 5. `first` / `last` with IgnoreNulls so non-matching NULL rows do not overwrite values.
    let req_first_last = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "pivotCols": [{ "id": "sport", "field": "sport" }],
        "valueCols": [
            { "id": "first_athlete", "field": "athlete", "aggFunc": "first" },
            { "id": "last_athlete", "field": "athlete", "aggFunc": "last" }
        ],
        "filterModel": {
            "country": { "filterType": "text", "type": "equals", "filter": "USA" }
        }
    }));
    let resp_fl = get_rows(df.clone(), &req_first_last).await.unwrap();
    assert_eq!(resp_fl.row_count, Some(1));
    assert_eq!(
        resp_fl.row_data[0]["Swimming_first_athlete"],
        json!("Alice")
    );
    assert_eq!(resp_fl.row_data[0]["Swimming_last_athlete"], json!("Alice"));
    assert_eq!(resp_fl.row_data[0]["Track_first_athlete"], json!("Bob"));
    assert_eq!(resp_fl.row_data[0]["Track_last_athlete"], json!("Bob"));
}

#[tokio::test]
async fn grand_total_row_non_pivoted_and_pivoted_with_filters() {
    let df = setup_df().await;

    // 1. Non-pivoted grand total via JSON `needsGrandTotal: true`, respecting `filterModel`
    //    and ignoring pagination (`startRow`/`endRow`).
    let req_gt_json = parse_req(json!({
        "startRow": 0,
        "endRow": 1,
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "valueCols": [
            { "id": "gold", "field": "gold", "aggFunc": "sum" },
            { "id": "score", "field": "score", "aggFunc": "max" }
        ],
        "filterModel": {
            "country": { "filterType": "set", "values": ["USA", "Canada"] }
        },
        "needsGrandTotal": true
    }));
    let resp_gt = get_rows(df.clone(), &req_gt_json).await.unwrap();
    assert_eq!(resp_gt.row_data.len(), 1); // paginated
    assert_eq!(resp_gt.row_count, Some(2));
    let gt = resp_gt.grand_total_data.expect("expected grandTotalData");
    assert!(
        !gt.contains_key("__row_id"),
        "grand total must not have row_id_field"
    );
    assert_eq!(gt["gold"], json!(14)); // USA(5+2) + Canada(3+4)
    assert_eq!(gt["score"], json!(9.5));

    // 2. Non-pivoted grand total via `needs_grand_total` field.
    let mut req_builder = parse_req(json!({
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }]
    }));
    req_builder.needs_grand_total = true;
    let resp_builder = get_rows(df.clone(), &req_builder).await.unwrap();
    assert_eq!(resp_builder.grand_total_data.unwrap()["gold"], json!(15));

    // 3. `needsGrandTotal: true` computes grand total on root queries only.
    let req_root = parse_req(json!({
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }],
        "groupKeys": [],
        "needsGrandTotal": true
    }));
    let resp_root = get_rows(df.clone(), &req_root).await.unwrap();
    assert_eq!(resp_root.grand_total_data.unwrap()["gold"], json!(15));

    let req_child = parse_req(json!({
        "rowGroupCols": [
            { "id": "country", "field": "country" },
            { "id": "sport", "field": "sport" }
        ],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }],
        "groupKeys": ["USA"],
        "needsGrandTotal": true
    }));
    let resp_child = get_rows(df.clone(), &req_child).await.unwrap();
    assert_eq!(resp_child.grand_total_data, None);

    // 4. Pivoted grand total reuses pivot aggregation expressions and stays consistent with filterModel.
    let req_pivot_gt = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "pivotCols": [{ "id": "sport", "field": "sport" }],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }],
        "filterModel": {
            "country": { "filterType": "set", "values": ["USA", "Canada"] }
        },
        "needsGrandTotal": true
    }));
    let resp_pivot_gt = get_rows(df, &req_pivot_gt).await.unwrap();
    assert_eq!(
        resp_pivot_gt.pivot_result_fields,
        Some(vec!["Swimming_gold".to_owned(), "Track_gold".to_owned()])
    );
    let pgt = resp_pivot_gt
        .grand_total_data
        .expect("expected pivoted grandTotalData");
    assert_eq!(pgt["Swimming_gold"], json!(8)); // Alice(5) + Charlie(3)
    assert_eq!(pgt["Track_gold"], json!(6)); // Bob(2) + Diana(4)
}
