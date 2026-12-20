//! Integration tests for `ag-grid-datafusion`.

use std::sync::Arc;

use ag_grid_datafusion::{
    Error, FilterModel, GetRowsRequest, Options, RowId, RowSelection, distinct_values,
    distinct_values_with_options, filter_by_row_ids, filter_by_selection, get_rows,
    get_rows_with_options, plan_get_rows,
};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::{DataFrame, SessionContext, col, lit};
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

fn parse_req(json: Value) -> GetRowsRequest {
    serde_json::from_value(json).expect("valid GetRowsRequest")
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

    let infinite = resp.into_infinite_rows();
    assert_eq!(infinite.last_row, Some(6));
    assert_eq!(infinite.rows_this_block.len(), 3);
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

    // Case-sensitive contains
    let opts = Options::new().with_case_insensitive_text_filter(false);
    let resp_cs = get_rows_with_options(df.clone(), &req, &opts)
        .await
        .unwrap();
    assert_eq!(resp_cs.row_count, Some(0));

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
    let filter_model: FilterModel = serde_json::from_value(json!({
        "sport": { "filterType": "text", "type": "equals", "filter": "Swimming" }
    }))
    .unwrap();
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

    // Empty pivot separator rejected
    let opts_empty_sep = Options::new().with_pivot_separator("");
    assert!(matches!(
        get_rows_with_options(df.clone(), &parse_req(json!({})), &opts_empty_sep).await,
        Err(Error::InvalidConfiguration(_))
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
async fn plan_get_rows_and_execute() {
    let df = setup_df().await;

    let req = parse_req(json!({
        "startRow": 0,
        "endRow": 2,
        "sortModel": [{ "colId": "id", "sort": "desc" }]
    }));

    let planned = plan_get_rows(df.clone(), &req, &Options::default())
        .await
        .unwrap();
    assert!(!planned.is_grouping);
    assert_eq!(planned.count_df.clone().count().await.unwrap(), 6);

    let resp = planned.execute().await.unwrap();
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

    // Options column alias for leaf-level filter, sort, and distinct_values.
    let options = Options::new().with_column_alias("athlete_col", "athlete");
    let req_leaf = parse_req(json!({
        "filterModel": {
            "athlete_col": { "filterType": "text", "type": "contains", "filter": "a" }
        },
        "sortModel": [{ "colId": "athlete_col", "sort": "asc" }]
    }));
    let resp_leaf = get_rows_with_options(df.clone(), &req_leaf, &options)
        .await
        .unwrap();
    let names: Vec<_> = resp_leaf
        .row_data
        .iter()
        .map(|r| r["athlete"].clone())
        .collect();
    assert_eq!(
        names,
        vec![json!("Alice"), json!("Charlie"), json!("Diana")]
    );

    let distinct = distinct_values_with_options(df, "athlete_col", None, &options)
        .await
        .unwrap();
    assert!(distinct.contains(&json!("Alice")));
}

#[tokio::test]
async fn deterministic_tie_breaker_pagination_across_partitions() {
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionConfig;

    let batch = sample_batch();
    let schema = batch.schema();
    // Split into 3 separate batches across multiple partitions so execution order would be
    // non-deterministic without a tie-breaker sort.
    let part1 = vec![batch.slice(0, 2)];
    let part2 = vec![batch.slice(2, 2)];
    let part3 = vec![batch.slice(4, 2)];
    let table = MemTable::try_new(schema, vec![part1, part2, part3]).unwrap();

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    ctx.register_table("athletes", Arc::new(table)).unwrap();
    let df = ctx.table("athletes").await.unwrap();

    let options = Options::new().with_id_column("id");

    // Sort by non-unique column `sport ASC`:
    // Swimming -> ids [1, 3, 5], Track -> ids [2, 4, 6]
    let mut collected_ids = Vec::new();
    for (start, end) in [(0, 2), (2, 4), (4, 6)] {
        let req = parse_req(json!({
            "startRow": start,
            "endRow": end,
            "sortModel": [{ "colId": "sport", "sort": "asc" }]
        }));
        let resp = get_rows_with_options(df.clone(), &req, &options)
            .await
            .unwrap();
        assert_eq!(resp.row_count, Some(6));
        assert_eq!(resp.row_data.len(), 2);
        for row in resp.row_data {
            collected_ids.push(row["id"].as_i64().unwrap());
        }
    }
    assert_eq!(collected_ids, vec![1, 3, 5, 2, 4, 6]);

    // Grouped query sorted by non-unique aggregated sum(gold) DESC (Canada=7, USA=7, UK=1, null=null)
    // must deterministically tie-break by active group column (`country ASC`) even with default Options.
    let mut grouped_countries = Vec::new();
    for (start, end) in [(0, 2), (2, 4)] {
        let req = parse_req(json!({
            "startRow": start,
            "endRow": end,
            "rowGroupCols": [{ "id": "country", "field": "country" }],
            "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }],
            "sortModel": [{ "colId": "gold", "sort": "desc" }]
        }));
        let resp = get_rows(df.clone(), &req).await.unwrap();
        assert_eq!(resp.row_count, Some(4));
        assert_eq!(resp.row_data.len(), 2);
        for row in resp.row_data {
            grouped_countries.push(row["country"].clone());
        }
    }
    assert_eq!(
        grouped_countries,
        vec![json!("Canada"), json!("USA"), json!("UK"), Value::Null]
    );
}

#[tokio::test]
async fn synthetic_row_id_field_collision_free_grouping_and_composite_key() {
    use std::collections::HashSet;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, true),
        Field::new("category", DataType::Utf8, true),
    ]));
    // Include NULL, empty string "", literal "null", and delimiter-heavy values.
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec![
                None,
                Some(""),
                Some("null"),
                Some("North/America"),
                Some("Europe:West"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("Storage"),
                Some("Storage"),
                Some("Storage"),
                Some("Storage"),
                Some("Storage"),
            ])),
        ],
    )
    .unwrap();

    let ctx = SessionContext::new();
    let df = ctx.read_batch(batch).unwrap();

    let options = Options::new()
        .with_unique_key(["country", "id"])
        .with_row_id_field("__row_id");

    // 1. Root group level (by country)
    let req_root = parse_req(json!({
        "rowGroupCols": [
            { "id": "country", "field": "country" },
            { "id": "category", "field": "category" }
        ],
        "groupKeys": []
    }));
    let resp_root = get_rows_with_options(df.clone(), &req_root, &options)
        .await
        .unwrap();
    let root_ids: Vec<&str> = resp_root
        .row_data
        .iter()
        .map(|r| r["__row_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        root_ids,
        vec![
            r#"g:[""]"#,
            r#"g:["Europe:West"]"#,
            r#"g:["North/America"]"#,
            r#"g:["null"]"#,
            r#"g:[null]"#,
        ]
    );

    // 2. Second group level under different parent keys with identical child value ("Storage")
    let mut all_ids: HashSet<String> = root_ids.iter().map(|s| (*s).to_owned()).collect();
    for parent_key in [
        json!(null),
        json!(""),
        json!("null"),
        json!("North/America"),
    ] {
        let req_l2 = parse_req(json!({
            "rowGroupCols": [
                { "id": "country", "field": "country" },
                { "id": "category", "field": "category" }
            ],
            "groupKeys": [parent_key]
        }));
        let resp_l2 = get_rows_with_options(df.clone(), &req_l2, &options)
            .await
            .unwrap();
        assert_eq!(resp_l2.row_count, Some(1));
        let id = resp_l2.row_data[0]["__row_id"].as_str().unwrap().to_owned();
        assert!(id.starts_with("g:"));
        assert!(all_ids.insert(id), "duplicate group row ID across parents");
    }

    // 3. Leaf level with composite unique_key ["country", "id"]
    let req_leaf = parse_req(json!({}));
    let resp_leaf = get_rows_with_options(df, &req_leaf, &options)
        .await
        .unwrap();
    assert_eq!(resp_leaf.row_count, Some(5));
    let leaf_ids: Vec<&str> = resp_leaf
        .row_data
        .iter()
        .map(|r| r["__row_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        leaf_ids,
        vec![
            r#"l:["",2]"#,
            r#"l:["Europe:West",5]"#,
            r#"l:["North/America",4]"#,
            r#"l:["null",3]"#,
            r#"l:[null,1]"#,
        ]
    );
    for id in leaf_ids {
        assert!(
            all_ids.insert(id.to_owned()),
            "leaf ID collided with another ID: {id}"
        );
    }
}

#[tokio::test]
async fn unique_key_and_row_id_field_validation_errors() {
    let df = setup_df().await;

    // Nonexistent column in unique_key -> UnknownColumn
    let opts_bad_key = Options::new().with_id_column("does_not_exist");
    let req = parse_req(json!({}));
    assert!(matches!(
        get_rows_with_options(df.clone(), &req, &opts_bad_key).await,
        Err(Error::UnknownColumn(col)) if col == "does_not_exist"
    ));

    // row_id_field without unique_key/unique_exprs on a leaf query falls back to "r:<skip + idx>"
    let opts_missing_key = Options::new().with_row_id_field("__row_id");
    let resp_fallback = get_rows_with_options(df.clone(), &req, &opts_missing_key)
        .await
        .unwrap();
    assert_eq!(resp_fallback.row_count, Some(6));
    let fallback_ids: Vec<&str> = resp_fallback
        .row_data
        .iter()
        .map(|r| r["__row_id"].as_str().unwrap())
        .collect();
    assert_eq!(fallback_ids, vec!["r:0", "r:1", "r:2", "r:3", "r:4", "r:5"]);

    // Offset respects startRow
    let req_offset = parse_req(json!({ "startRow": 100, "endRow": 105 }));
    let resp_offset = get_rows_with_options(df.clone(), &req_offset, &opts_missing_key)
        .await
        .unwrap();
    assert!(resp_offset.row_data.is_empty());

    let req_page = parse_req(json!({ "startRow": 2, "endRow": 4 }));
    let resp_page = get_rows_with_options(df.clone(), &req_page, &opts_missing_key)
        .await
        .unwrap();
    let page_ids: Vec<&str> = resp_page
        .row_data
        .iter()
        .map(|r| r["__row_id"].as_str().unwrap())
        .collect();
    assert_eq!(page_ids, vec!["r:2", "r:3"]);

    // row_id_field without unique_key IS allowed on a grouped query (uses active group column)
    let req_grouped = parse_req(json!({
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "groupKeys": []
    }));
    let resp_grouped = get_rows_with_options(df, &req_grouped, &opts_missing_key)
        .await
        .unwrap();
    assert_eq!(resp_grouped.row_count, Some(4));
    assert!(
        resp_grouped
            .row_data
            .iter()
            .all(|r| r["__row_id"].as_str().unwrap().starts_with("g:"))
    );
}

#[tokio::test]
async fn id_expr_and_hide_unique_key() {
    let df = setup_df().await;

    // 1. with_id_expr projects __ag_df_uid_0 for sorting/IDs and strips it from row_data.
    let opts_expr = Options::new()
        .with_id_expr(col("id") * lit(10_i64))
        .with_row_id_field("__row_id");
    let req = parse_req(json!({
        "sortModel": [{ "colId": "sport", "sort": "asc" }]
    }));
    let resp = get_rows_with_options(df.clone(), &req, &opts_expr)
        .await
        .unwrap();
    assert_eq!(resp.row_count, Some(6));
    let ids: Vec<&str> = resp
        .row_data
        .iter()
        .map(|r| r["__row_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec!["l:[10]", "l:[30]", "l:[50]", "l:[20]", "l:[40]", "l:[60]"]
    );
    for row in &resp.row_data {
        assert!(
            !row.keys().any(|k| k.starts_with("__ag_df_uid_")),
            "temporary uid column leaked into row_data: {:?}",
            row.keys().collect::<Vec<_>>()
        );
    }

    // 2. with_hide_unique_key strips named unique_key columns after populating row_id_field.
    let opts_hidden = Options::new()
        .with_id_column("id")
        .with_hide_unique_key(true)
        .with_row_id_field("__row_id");
    let resp_hidden = get_rows_with_options(df, &parse_req(json!({})), &opts_hidden)
        .await
        .unwrap();
    assert_eq!(resp_hidden.row_count, Some(6));
    assert_eq!(resp_hidden.row_data[0]["__row_id"], json!("l:[1]"));
    for row in &resp_hidden.row_data {
        assert!(!row.contains_key("id"), "hidden unique_key leaked");
    }
}

#[test]
fn row_id_parsing_and_validation() {
    // Valid variants and round-trip Display / serde
    let leaf = RowId::parse(r#"l:[1,"abc",true,null,2.5]"#).unwrap();
    assert_eq!(
        leaf,
        RowId::Leaf(vec![
            json!(1),
            json!("abc"),
            json!(true),
            Value::Null,
            json!(2.5)
        ])
    );
    assert_eq!(leaf.to_string(), r#"l:[1,"abc",true,null,2.5]"#);
    assert_eq!(leaf.as_leaf().unwrap().len(), 5);
    assert!(leaf.as_group().is_none());
    assert!(leaf.clone().into_leaf_arity(5).is_ok());
    assert!(matches!(
        leaf.into_leaf_arity(2),
        Err(Error::InvalidRowId(_))
    ));

    let group = RowId::parse(r#"g:["USA","Swimming"]"#).unwrap();
    assert_eq!(
        group.as_group().unwrap(),
        &[json!("USA"), json!("Swimming")]
    );
    assert_eq!(group.to_string(), r#"g:["USA","Swimming"]"#);

    let offset0 = RowId::parse("r:0").unwrap();
    assert_eq!(offset0, RowId::Offset(0));
    assert_eq!(offset0.to_string(), "r:0");

    let offset42 = RowId::parse("r:42").unwrap();
    assert_eq!(offset42, RowId::Offset(42));
    assert_eq!(offset42.to_string(), "r:42");

    let pivot_root = RowId::parse(r#"g:["__pivot_root__"]"#).unwrap();
    assert_eq!(pivot_root, RowId::PivotRoot);
    assert_eq!(pivot_root.to_string(), r#"g:["__pivot_root__"]"#);

    assert_eq!(RowId::parse("ROOT_NODE_ID").unwrap(), RowId::GrandTotal);
    assert_eq!(
        RowId::parse("rowGroupFooter_ROOT_NODE_ID").unwrap(),
        RowId::GrandTotal
    );

    // Invalid inputs
    for bad in [
        "",
        "x:[1]",
        "l:[]",
        "g:[]",
        "l:1",
        "l:[[1]]",
        "l:[{\"a\":1}]",
        "g:[{\"a\":1}]",
        "r:",
        "r:01",
        "r:-1",
        "r:+1",
        "r:abc",
    ] {
        assert!(
            matches!(RowId::parse(bad), Err(Error::InvalidRowId(_))),
            "expected InvalidRowId for `{bad}`"
        );
    }
}

#[tokio::test]
async fn filter_by_row_ids_and_validation() {
    let df = setup_df().await;
    let opts = Options::new().with_id_column("id");

    // Empty ids -> 0 rows
    let empty_df = filter_by_row_ids(df.clone(), &[], &opts).unwrap();
    assert_eq!(empty_df.count().await.unwrap(), 0);

    // Single-column non-null key matching
    let ids = vec![
        RowId::parse("l:[2]").unwrap(),
        RowId::parse("l:[5]").unwrap(),
    ];
    let filtered = filter_by_row_ids(df.clone(), &ids, &opts).unwrap();
    let mut matched: Vec<i64> = filtered
        .collect()
        .await
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    matched.sort_unstable();
    assert_eq!(matched, vec![2, 5]);

    // Computed unique_expr key works and strips temp columns
    let opts_expr = Options::new().with_id_expr(col("id") * lit(10_i64));
    let expr_ids = vec![RowId::parse("l:[30]").unwrap()];
    let expr_df = filter_by_row_ids(df.clone(), &expr_ids, &opts_expr).unwrap();
    assert!(
        !expr_df
            .schema()
            .fields()
            .iter()
            .any(|f| f.name().starts_with("__ag_df_uid_"))
    );
    assert_eq!(expr_df.count().await.unwrap(), 1);

    // Non-leaf RowIds rejected with InvalidSelection
    for non_leaf in [
        RowId::Offset(0),
        RowId::Group(vec![json!("USA")]),
        RowId::PivotRoot,
        RowId::GrandTotal,
    ] {
        assert!(matches!(
            filter_by_row_ids(df.clone(), &[non_leaf], &opts),
            Err(Error::InvalidSelection(_))
        ));
    }

    // Wrong arity / type mismatch rejected with InvalidRowId
    assert!(matches!(
        filter_by_row_ids(df.clone(), &[RowId::parse("l:[1,2]").unwrap()], &opts),
        Err(Error::InvalidRowId(_))
    ));
    assert!(matches!(
        filter_by_row_ids(df, &[RowId::parse(r#"l:["not_an_int"]"#).unwrap()], &opts),
        Err(Error::InvalidRowId(_))
    ));
}

#[tokio::test]
async fn filter_by_selection_flat_hierarchical_and_nullable() {
    let df = setup_df().await;
    let opts = Options::new().with_id_column("id");

    let collect_ids = |d: DataFrame| async move {
        let mut out: Vec<i64> = d
            .collect()
            .await
            .unwrap()
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        out.sort_unstable();
        out
    };

    // 1. Plain Vec<RowId> via From<Vec<RowId>> for RowSelection
    let sel_vec: RowSelection = vec![
        RowId::parse("l:[1]").unwrap(),
        RowId::parse("l:[4]").unwrap(),
    ]
    .into();
    let res_vec = filter_by_selection(df.clone(), &sel_vec, &[] as &[&str], None, &opts).unwrap();
    assert_eq!(collect_ids(res_vec).await, vec![1, 4]);

    // 2. Flat selectAll: true excluding a row, ignoring ROOT_NODE_ID
    let sel_all: RowSelection = serde_json::from_value(json!({
        "selectAll": true,
        "toggledNodes": ["l:[2]", "ROOT_NODE_ID"]
    }))
    .unwrap();
    let res_all = filter_by_selection(df.clone(), &sel_all, &[] as &[&str], None, &opts).unwrap();
    assert_eq!(collect_ids(res_all).await, vec![1, 3, 4, 5, 6]);

    // 3. Nullable group column with selectAll: true excluding a non-null group MUST keep NULL row (id=6)!
    let sel_nullable: RowSelection = serde_json::from_value(json!({
        "selectAll": true,
        "toggledNodes": [r#"g:["USA"]"#]
    }))
    .unwrap();
    let group_cols = vec!["country".to_owned()];
    let res_nullable =
        filter_by_selection(df.clone(), &sel_nullable, &group_cols, None, &opts).unwrap();
    assert_eq!(collect_ids(res_nullable).await, vec![3, 4, 5, 6]);

    // 4. Hierarchical selection: selectAll: false, Canada selected except id=4; USA partially selected (id=1)
    let sel_hier: RowSelection = serde_json::from_value(json!({
        "selectAll": false,
        "toggledNodes": [
            {
                "nodeId": r#"g:["Canada"]"#,
                "selectAllChildren": true,
                "toggledNodes": ["l:[4]"]
            },
            {
                "nodeId": r#"g:["USA"]"#,
                "selectAllChildren": false,
                "toggledNodes": ["l:[1]"]
            }
        ]
    }))
    .unwrap();
    let res_hier = filter_by_selection(df.clone(), &sel_hier, &["country"], None, &opts).unwrap();
    assert_eq!(collect_ids(res_hier).await, vec![1, 3]);

    // 5. FilterModel applied before selection
    let fm: FilterModel = serde_json::from_value(json!({
        "sport": { "filterType": "text", "type": "equals", "filter": "Swimming" }
    }))
    .unwrap();
    let sel_all_plain: RowSelection = serde_json::from_value(json!({
        "selectAll": true,
        "toggledNodes": []
    }))
    .unwrap();
    let res_filtered =
        filter_by_selection(df, &sel_all_plain, &[] as &[&str], Some(&fm), &opts).unwrap();
    assert_eq!(collect_ids(res_filtered).await, vec![1, 3, 5]);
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

    // Empty join is a no-op (is_empty() == true, matches all rows)
    let empty_join_fm: FilterModel = serde_json::from_value(json!({
        "filterType": "join",
        "type": "AND",
        "conditions": []
    }))
    .unwrap();
    assert!(empty_join_fm.is_empty());

    // Round-trip serialization preserves exact AG Grid AdvancedFilterModel wire format
    let adv_json = json!({
        "filterType": "join",
        "type": "OR",
        "conditions": [
            { "filterType": "text", "colId": "country", "type": "equals", "filter": "USA" },
            { "filterType": "boolean", "colId": "active", "type": "true" }
        ]
    });
    let parsed: FilterModel = serde_json::from_value(adv_json.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed).unwrap(), adv_json);

    // distinct_values_with_options with AdvancedFilterModel
    let adv_filter: FilterModel = serde_json::from_value(json!({
        "filterType": "join",
        "type": "AND",
        "conditions": [
            { "filterType": "text", "colId": "sport", "type": "equals", "filter": "Swimming" },
            { "filterType": "number", "colId": "gold", "type": "greaterThan", "filter": 2 }
        ]
    }))
    .unwrap();
    let distinct = distinct_values_with_options(df, "country", Some(&adv_filter), &Options::new())
        .await
        .unwrap();
    assert_eq!(distinct, vec![json!("Canada"), json!("USA")]);
}

#[tokio::test]
async fn date_preset_filters_and_month_clamping() {
    // Build a dataset spanning 2023-08-30 through 2024-03-16 on both Date32 and Timestamp columns
    // to exercise today, yesterday, thisWeek (Mon vs Sun), thisMonth, lastMonth, thisQuarter,
    // yearToDate, last7Days, and last6Months (with month-end / leap-year clamping).
    let dates = [
        (1, "2023-08-30", 19600), // before Aug 31 - 6m? (for 2024-03-10 -> 2023-09-10)
        (2, "2023-09-10", 19611), // exactly 6 months before 2024-03-10
        (3, "2024-01-01", 19723), // start of 2024 / Q1
        (4, "2024-02-28", 19781), // Feb 28 (clamped 6m before 2024-08-31 is Feb 29 in leap 2024)
        (5, "2024-02-29", 19782), // leap day 2024-02-29
        (6, "2024-03-03", 19785), // Sunday, 7 days before 2024-03-10
        (7, "2024-03-04", 19786), // Monday of week containing 2024-03-10 (Mon-start)
        (8, "2024-03-09", 19791), // Saturday, yesterday relative to 2024-03-10
        (9, "2024-03-10", 19792), // Sunday, "today" = 2024-03-10
        (10, "2024-03-11", 19793), // Monday, tomorrow relative to 2024-03-10
        (11, "2024-03-16", 19798), // Saturday of week starting Sunday 2024-03-10
        (12, "2024-08-31", 19966), // Aug 31 (used to test month-end clamping)
    ];

    let day_us = 86_400_i64 * 1_000_000;
    let ids: Vec<i64> = dates.iter().map(|(id, _, _)| *id).collect();
    let d32s: Vec<i32> = dates.iter().map(|(_, _, d)| *d).collect();
    // Place timestamps at 23:59:59 to verify half-open `[from 00:00:00, to 00:00:00)` includes late-day rows.
    let ts: Vec<i64> = dates
        .iter()
        .map(|(_, _, d)| i64::from(*d) * day_us + (23 * 3600 + 59 * 60 + 59) * 1_000_000)
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Date32, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Date32Array::from(d32s)),
            Arc::new(TimestampMicrosecondArray::from(ts)),
        ],
    )
    .unwrap();
    let ctx = SessionContext::new();
    let df = ctx.read_batch(batch).unwrap();

    let run_preset = |col: &str, preset: &str, opts: Options| {
        let df = df.clone();
        let req = parse_req(json!({
            "filterModel": {
                col: { "filterType": "date", "type": preset }
            },
            "sortModel": [{ "colId": "id", "sort": "asc" }]
        }));
        async move {
            let resp = get_rows_with_options(df, &req, &opts).await.unwrap();
            resp.row_data
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect::<Vec<_>>()
        }
    };

    // Reference date: Sunday, 2024-03-10
    let opts = Options::new().with_today(2024, 3, 10);

    // today -> [2024-03-10, 2024-03-11) on both Date32 and Timestamp
    assert_eq!(run_preset("d", "today", opts.clone()).await, vec![9]);
    assert_eq!(run_preset("ts", "today", opts.clone()).await, vec![9]);

    // yesterday -> [2024-03-09, 2024-03-10)
    assert_eq!(run_preset("d", "yesterday", opts.clone()).await, vec![8]);
    assert_eq!(run_preset("ts", "yesterday", opts.clone()).await, vec![8]);

    // thisWeek with Monday start (default): Sunday 2024-03-10 belongs to [2024-03-04, 2024-03-11)
    assert_eq!(
        run_preset("d", "thisWeek", opts.clone()).await,
        vec![7, 8, 9]
    );
    // thisWeek with Sunday start: Sunday 2024-03-10 starts [2024-03-10, 2024-03-17)
    let opts_sun = opts.clone().with_week_start_monday(false);
    assert_eq!(run_preset("d", "thisWeek", opts_sun).await, vec![9, 10, 11]);

    // thisMonth -> [2024-03-01, 2024-04-01)
    assert_eq!(
        run_preset("d", "thisMonth", opts.clone()).await,
        vec![6, 7, 8, 9, 10, 11]
    );

    // lastMonth -> [2024-02-01, 2024-03-01)
    assert_eq!(run_preset("d", "lastMonth", opts.clone()).await, vec![4, 5]);

    // thisQuarter -> [2024-01-01, 2024-04-01)
    assert_eq!(
        run_preset("d", "thisQuarter", opts.clone()).await,
        vec![3, 4, 5, 6, 7, 8, 9, 10, 11]
    );

    // yearToDate -> [2024-01-01, 2024-03-11)
    assert_eq!(
        run_preset("d", "yearToDate", opts.clone()).await,
        vec![3, 4, 5, 6, 7, 8, 9]
    );

    // last7Days -> [2024-03-03, 2024-03-11)
    assert_eq!(
        run_preset("d", "last7Days", opts.clone()).await,
        vec![6, 7, 8, 9]
    );
    assert_eq!(
        run_preset("ts", "last7Days", opts.clone()).await,
        vec![6, 7, 8, 9]
    );

    // last6Months from 2024-03-10 -> [2023-09-10, 2024-03-11)
    assert_eq!(
        run_preset("d", "last6Months", opts.clone()).await,
        vec![2, 3, 4, 5, 6, 7, 8, 9]
    );

    // Month-end clamping: 2024-08-31 minus 6 months -> 2024-02-29 (leap year), excludes 2024-02-28 (id=4)
    let opts_aug31 = Options::new().with_today(2024, 8, 31);
    assert_eq!(
        run_preset("d", "last6Months", opts_aug31).await,
        vec![5, 6, 7, 8, 9, 10, 11, 12]
    );

    // Invalid reference date -> Error::InvalidConfiguration
    let opts_bad = Options::new().with_today(2024, 2, 30);
    let req_today = parse_req(json!({
        "filterModel": {
            "d": { "filterType": "date", "type": "today" }
        }
    }));
    assert!(matches!(
        get_rows_with_options(df, &req_today, &opts_bad).await,
        Err(Error::InvalidConfiguration(_))
    ));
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

    // 2. Multi-column pivot (`active` + `sport`) including NULL pivot value and custom separator `|`.
    let opts_sep = Options::new()
        .with_pivot_separator("|")
        .with_row_id_field("__row_id");
    let req_multi = parse_req(json!({
        "pivotMode": true,
        "rowGroupCols": [],
        "pivotCols": [
            { "id": "active", "field": "active" },
            { "id": "sport", "field": "sport" }
        ],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }]
    }));
    let resp_multi = get_rows_with_options(df.clone(), &req_multi, &opts_sep)
        .await
        .unwrap();
    // With rowGroupCols empty and valueCols non-empty -> 1 root summary row with synthetic row ID.
    assert_eq!(resp_multi.row_count, Some(1));
    assert_eq!(resp_multi.row_data.len(), 1);
    assert_eq!(
        resp_multi.row_data[0]["__row_id"],
        json!(r#"g:["__pivot_root__"]"#)
    );
    let fields = resp_multi.pivot_result_fields.unwrap();
    assert_eq!(
        fields,
        vec!["false|Track|gold", "true|Swimming|gold", "null|Track|gold"]
    );
    assert_eq!(resp_multi.row_data[0]["false|Track|gold"], json!(6)); // 2 + 4
    assert_eq!(resp_multi.row_data[0]["true|Swimming|gold"], json!(9)); // 5 + 3 + 1
    assert_eq!(resp_multi.row_data[0]["null|Track|gold"], Value::Null);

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

    // 6. `max_pivot_columns` safety cap returns Error::TooManyPivotColumns.
    let opts_cap = Options::new().with_max_pivot_columns(Some(1));
    assert!(matches!(
        get_rows_with_options(df, &req_single, &opts_cap).await,
        Err(Error::TooManyPivotColumns { count: 2, max: 1 })
    ));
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
    let opts_rid = Options::new().with_row_id_field("__row_id");
    let resp_gt = get_rows_with_options(df.clone(), &req_gt_json, &opts_rid)
        .await
        .unwrap();
    assert_eq!(resp_gt.row_data.len(), 1); // paginated
    assert_eq!(resp_gt.row_count, Some(2));
    let gt = resp_gt.grand_total_data.expect("expected grandTotalData");
    assert!(
        !gt.contains_key("__row_id"),
        "grand total must not have row_id_field"
    );
    assert_eq!(gt["gold"], json!(14)); // USA(5+2) + Canada(3+4)
    assert_eq!(gt["score"], json!(9.5));

    // 2. Non-pivoted grand total via builder `.with_needs_grand_total(true)`.
    let req_builder = parse_req(json!({
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }]
    }))
    .with_needs_grand_total(true);
    assert!(req_builder.needs_grand_total());
    let resp_builder = get_rows(df.clone(), &req_builder).await.unwrap();
    assert_eq!(resp_builder.grand_total_data.unwrap()["gold"], json!(15));

    // 3. `Options::new().with_grand_total(true)` computes grand total on root queries only.
    let opts_gt = Options::new().with_grand_total(true);
    let req_root = parse_req(json!({
        "rowGroupCols": [{ "id": "country", "field": "country" }],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }],
        "groupKeys": []
    }));
    let resp_root = get_rows_with_options(df.clone(), &req_root, &opts_gt)
        .await
        .unwrap();
    assert_eq!(resp_root.grand_total_data.unwrap()["gold"], json!(15));

    let req_child = parse_req(json!({
        "rowGroupCols": [
            { "id": "country", "field": "country" },
            { "id": "sport", "field": "sport" }
        ],
        "valueCols": [{ "id": "gold", "field": "gold", "aggFunc": "sum" }],
        "groupKeys": ["USA"]
    }));
    let resp_child = get_rows_with_options(df.clone(), &req_child, &opts_gt)
        .await
        .unwrap();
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
