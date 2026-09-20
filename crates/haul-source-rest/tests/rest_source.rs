//! RestSource against a local mock HTTP server: real requests, real
//! pagination, no external network.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "a failed setup step should fail the test loudly"
)]

use std::collections::HashMap;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use haul_core::ErrorCode;
use haul_core::config::ReadOptions;
use haul_core::source::{ReadRequest, Source};
use haul_core::state::{CursorValue, StreamState};
use haul_core::sync::ResolvedSyncMode;
use haul_core::types::CursorKind;
use haul_source_rest::{HttpMode, RestOptions, RestSource};
use serde_json::json;
use wiremock::matchers::{body_partial_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const KEY_VAR: &str = "HAUL_REST_TEST_KEY";

fn manifest(name: &str, body: &str) -> PathBuf {
    // The key comes from an installed .env rather than the process
    // environment, which tests running on other threads may be reading.
    haul_core::env::install(haul_core::env::parse(&format!("{KEY_VAR}=test-key")).unwrap());
    let dir = std::env::temp_dir().join(format!("haul-rest-{}-{}", name, std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join(format!("{name}.yaml"));
    let yaml = format!(
        "version: 1\nname: {name}\nbase_url: https://api.example.test/v1\nauth: {{ type: bearer, token: \"${{secret:{KEY_VAR}}}\" }}\n{body}"
    );
    std::fs::write(&file, yaml).unwrap();
    file
}

fn live(server: &MockServer) -> RestOptions {
    RestOptions {
        mode: HttpMode::Live,
        base_url: Some(format!("{}/v1", server.uri())),
    }
}

/// Rows per table for one read of `stream`.
async fn read(source: &RestSource, stream: &str, cursor: Option<CursorValue>) -> HashMap<String, usize> {
    let catalog = source.discover().await.expect("discover");
    let table = catalog.find_qualified(stream).expect("table").clone();
    let children = catalog.children_of(stream).into_iter().cloned().collect();
    let mode = match (&cursor, &table.hints.cursor) {
        (Some(_), Some(column)) => ResolvedSyncMode::Cursor {
            column: column.clone(),
            kind: CursorKind::Timestamp,
            lookback_seconds: 0,
        },
        _ => ResolvedSyncMode::FullRefresh,
    };
    source.reset_metrics();
    let mut batches = source
        .read(ReadRequest {
            table,
            children,
            mode,
            state: StreamState {
                cursor,
                ..Default::default()
            },
            options: ReadOptions::default(),
            row_limit: None,
            now: Utc::now(),
        })
        .await
        .expect("read");
    let mut rows = HashMap::new();
    while let Some(item) = batches.next().await {
        let item = item.expect("batch");
        *rows.entry(item.table).or_default() += item.batch.num_rows();
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn offset_pages_auth_blocking_and_child_tables() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/users"))
        .and(query_param("offset", "0"))
        .and(header("authorization", "Bearer test-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"id": "u1", "private_metadata": {"x": 1}, "email_addresses": [{"id": "e1"}, {"id": "e2"}], "updated_at": 1_700_000_000_000i64},
            {"id": "u2", "private_metadata": {}, "email_addresses": [{"id": "e3"}], "updated_at": 1_700_000_100_000i64}
        ])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/users"))
        .and(query_param("offset", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"id": "u3", "email_addresses": [], "updated_at": 1_700_000_200_000i64}
        ])))
        .mount(&server)
        .await;

    let file = manifest(
        "offsets",
        "defaults:\n  paginator: { type: offset, limit_param: limit, offset_param: offset, page_size: 2 }\n  timestamps: epoch_ms\n  block: [private_metadata]\nstreams:\n  users:\n    path: /users\n    primary_key: id\n    flatten:\n      email_addresses: { table: user_email_addresses, primary_key: id, parent_key: user_id }\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let catalog = source.discover().await.unwrap();
    let users = catalog.find_qualified("users").unwrap();
    assert!(
        users.column("private_metadata").is_none(),
        "blocked fields never reach the schema"
    );
    assert_eq!(
        users.column("updated_at").unwrap().canonical,
        haul_core::types::CanonicalType::Instant
    );

    let rows = read(&source, "users", None).await;
    assert_eq!(rows["users"], 3);
    assert_eq!(rows["user_email_addresses"], 3);
    let metrics = &source.metrics()["users"];
    assert_eq!(metrics.pages, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn ordered_walk_stops_at_the_saved_cursor() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/users"))
        .and(query_param("offset", "0"))
        .and(query_param("order_by", "-updated_at"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"id": "new", "updated_at": 3_000},
            {"id": "old", "updated_at": 1_000}
        ])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/users"))
        .and(query_param("offset", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": "older", "updated_at": 500}])))
        .expect(0)
        .mount(&server)
        .await;

    let file = manifest(
        "walk",
        "defaults:\n  paginator: { type: offset, limit_param: limit, offset_param: offset, page_size: 2 }\n  timestamps: epoch_ms\nstreams:\n  users:\n    path: /users\n    params: { order_by: \"-updated_at\" }\n    primary_key: id\n    incremental: { mode: ordered_walk, cursor: updated_at }\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let saved = DateTime::<Utc>::from_timestamp_millis(2_000).unwrap();
    let rows = read(&source, "users", Some(CursorValue::Instant(saved))).await;
    assert_eq!(rows["users"], 1, "only the record newer than the cursor");
}

#[tokio::test(flavor = "multi_thread")]
async fn post_body_cursor_and_map_flattening() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/customers.list"))
        .and(body_partial_json(json!({"limit": 2})))
        .and(header("x-api-version", "2.4.0"))
        .respond_with(|req: &wiremock::Request| {
            let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            if body.get("start_cursor").is_none() {
                ResponseTemplate::new(200).set_body_json(json!({
                    "list": [
                        {"id": "org_1", "balances": {"live_requests": {"remaining": 10}, "dataset_requests": {"remaining": 2}}},
                        {"id": "org_2", "balances": {}}
                    ],
                    "next_cursor": "c2"
                }))
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "list": [{"id": "org_3", "balances": {"live_requests": {"remaining": 0}}}],
                    "next_cursor": null
                }))
            }
        })
        .mount(&server)
        .await;

    let file = manifest(
        "autumnish",
        "headers: { x-api-version: \"2.4.0\" }\ndefaults:\n  method: POST\n  records: list\n  paginator: { type: cursor, in: body, cursor_param: start_cursor, cursor_path: next_cursor, limit_param: limit, page_size: 2 }\nstreams:\n  customers:\n    path: /customers.list\n    primary_key: id\n    flatten:\n      balances: { table: customer_balances, kind: map, key_column: feature_id, primary_key: [customer_id, feature_id], parent_key: customer_id }\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let rows = read(&source, "customers", None).await;
    assert_eq!(rows["customers"], 3);
    assert_eq!(rows["customer_balances"], 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn children_fan_out_over_parent_records() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/organizations"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [{"id": "org_a"}, {"id": "org_b"}], "total_count": 2})),
        )
        .mount(&server)
        .await;
    for (org, keys) in [("org_a", 2), ("org_b", 1)] {
        let data: Vec<_> = (0..keys)
            .map(|i| json!({"id": format!("ak_{org}_{i}"), "subject": org}))
            .collect();
        Mock::given(method("GET"))
            .and(path("/v1/api_keys"))
            .and(query_param("subject", org))
            .and(query_param("include_invalid", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": data})))
            .mount(&server)
            .await;
    }
    let file = manifest(
        "fanout",
        "defaults:\n  records: data\nstreams:\n  organizations: { path: /organizations, primary_key: id }\n  api_keys:\n    path: /api_keys\n    parent: organizations\n    params: { subject: \"{parent.id}\", include_invalid: \"true\" }\n    primary_key: id\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let rows = read(&source, "api_keys", None).await;
    assert_eq!(rows["api_keys"], 3);
    assert_eq!(source.metrics()["api_keys"].parent_calls, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_after_429_then_succeeds() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/things"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "0"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/things"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .with_priority(2)
        .mount(&server)
        .await;
    let file = manifest("retry", "streams:\n  things: { path: /things, primary_key: id }\n");
    let source = RestSource::open(&file, live(&server)).unwrap();
    let rows = read(&source, "things", None).await;
    assert_eq!(rows["things"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn unauthorized_is_an_auth_error_that_names_the_secret() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(401).set_body_json(json!({"errors": [{"message": "invalid key"}]})))
        .mount(&server)
        .await;
    let file = manifest(
        "unauthorized",
        "streams:\n  things: { path: /things, primary_key: id }\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let err = source.discover().await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Auth);
    assert!(err.fix.unwrap().contains(KEY_VAR));
}

#[tokio::test(flavor = "multi_thread")]
async fn configured_statuses_are_skipped() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/gated"))
        .respond_with(ResponseTemplate::new(402))
        .mount(&server)
        .await;
    let file = manifest(
        "skips",
        "streams:\n  gated:\n    path: /gated\n    primary_key: id\n    on_status: { \"402\": skip }\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let rows = read(&source, "gated", None).await;
    assert_eq!(rows.get("gated").copied().unwrap_or(0), 0);
    assert_eq!(source.metrics()["gated"].skipped, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn filter_incremental_sends_the_saved_cursor_in_the_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/events.list"))
        .and(body_partial_json(json!({"custom_range": {"start": 5_000}})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"list": [{"id": "ev_2", "timestamp": 6_000}], "next_cursor": null})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/events.list"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"list": [{"id": "ev_1", "timestamp": 1_000}, {"id": "ev_2", "timestamp": 6_000}], "next_cursor": null})))
        .with_priority(10)
        .mount(&server)
        .await;
    let file = manifest(
        "filtered",
        "defaults:\n  method: POST\n  records: list\n  timestamps: epoch_ms\n  paginator: { type: cursor, in: body, cursor_param: start_cursor, cursor_path: next_cursor }\nstreams:\n  events:\n    path: /events.list\n    primary_key: id\n    body: { custom_range: { start: \"{incremental.start}\", end: \"{incremental.end}\" } }\n    incremental: { mode: filter, cursor: timestamp }\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let saved = DateTime::<Utc>::from_timestamp_millis(5_000).unwrap();
    let rows = read(&source, "events", Some(CursorValue::Instant(saved))).await;
    assert_eq!(rows["events"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recording_replays_offline_without_secrets() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/items"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [{"id": "i1", "email": "a@b.co"}, {"id": "i2", "email": "c@d.co"}]})),
        )
        .mount(&server)
        .await;
    let file = manifest(
        "recorded",
        "defaults:\n  records: data\nstreams:\n  items: { path: /items, primary_key: id }\ntests:\n  redact: [email]\n",
    );
    let cassette = file.parent().unwrap().join("cassette.json");

    let recorder = RestSource::open(
        &file,
        RestOptions {
            mode: HttpMode::Record(cassette.clone()),
            base_url: Some(format!("{}/v1", server.uri())),
        },
    )
    .unwrap();
    assert_eq!(read(&recorder, "items", None).await["items"], 2);
    recorder.finish().unwrap();
    drop(server);

    let raw = std::fs::read_to_string(&cassette).unwrap();
    assert!(!raw.contains("test-key"), "credentials never reach the cassette");
    assert!(!raw.contains("a@b.co"), "redacted fields are hashed");

    // Point the manifest at a secret nobody set: replays never need secrets.
    let yaml = std::fs::read_to_string(&file)
        .unwrap()
        .replace(KEY_VAR, "HAUL_REST_NEVER_SET");
    std::fs::write(&file, yaml).unwrap();
    let replay = RestSource::open(
        &file,
        RestOptions {
            mode: HttpMode::Replay(cassette),
            base_url: Some("http://127.0.0.1:9/v1".into()),
        },
    )
    .unwrap();
    assert_eq!(read(&replay, "items", None).await["items"], 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn parent_fan_out_runs_calls_concurrently() {
    let server = MockServer::start().await;
    let orgs: Vec<_> = (0..12).map(|i| json!({"id": format!("org_{i}")})).collect();
    Mock::given(method("GET"))
        .and(path("/v1/organizations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": orgs})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/api_keys"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data": [{"id": "k"}]}))
                .set_delay(std::time::Duration::from_millis(250)),
        )
        .mount(&server)
        .await;
    let file = manifest(
        "concurrent",
        "defaults:\n  records: data\nstreams:\n  organizations: { path: /organizations, primary_key: id }\n  api_keys:\n    path: /api_keys\n    parent: organizations\n    params: { subject: \"{parent.id}\" }\n    concurrency: 6\n",
    );
    let source = RestSource::open(&file, live(&server)).unwrap();
    let started = std::time::Instant::now();
    let rows = read(&source, "api_keys", None).await;
    let elapsed = started.elapsed();
    assert_eq!(rows["api_keys"], 12);
    assert_eq!(source.metrics()["api_keys"].parent_calls, 12);
    // Sequential would take at least 12 x 250 ms plus discovery; six at a
    // time takes about 500 ms.
    assert!(elapsed < std::time::Duration::from_millis(2_000), "took {elapsed:?}");
}
