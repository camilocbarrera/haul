//! Integration tests against a real Postgres. They read `HAUL_TEST_PG_URL`
//! and skip when it is unset. The `haul_test` database is expected to hold the
//! tables created by `scripts/seed-test-db.sql`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "a failed setup step should fail the test loudly"
)]

use futures::StreamExt;
use haul_core::config::ReadOptions;
use haul_core::schema::TableKind;
use haul_core::source::{ReadRequest, Source};
use haul_core::state::{CursorValue, StreamState};
use haul_core::sync::ResolvedSyncMode;
use haul_core::types::{CanonicalType, CursorKind};
use haul_source_postgres::PostgresSource;

fn source() -> Option<PostgresSource> {
    let url = std::env::var("HAUL_TEST_PG_URL").ok()?;
    Some(PostgresSource::new(&url).expect("valid url"))
}

#[tokio::test(flavor = "multi_thread")]
async fn check_reports_server_facts() {
    let Some(source) = source() else { return };
    let report = source.check().await.unwrap();
    assert!(report.ok);
    assert!(report.details.iter().any(|d| d.contains("PostgreSQL")));
}

#[tokio::test(flavor = "multi_thread")]
async fn discover_finds_tables_keys_and_cursors() {
    let Some(source) = source() else { return };
    let catalog = source.discover().await.unwrap();

    let requests = catalog.find("public", "requests").expect("requests table");
    assert_eq!(requests.kind, TableKind::Table);
    assert_eq!(requests.primary_key, vec!["_id"]);
    assert!(requests.estimated_rows.unwrap_or(0) > 100_000);

    let created = requests.cursor_candidate("created_at").expect("created_at candidate");
    assert_eq!(created.kind, CursorKind::Timestamp);
    assert!(created.indexed, "created_at leads an index");

    let by_name = |n: &str| requests.column(n).unwrap().canonical.clone();
    assert_eq!(by_name("_id"), CanonicalType::String);
    assert_eq!(by_name("status"), CanonicalType::Int);
    assert_eq!(by_name("cache_hit"), CanonicalType::Boolean);
    assert_eq!(by_name("kind"), CanonicalType::String, "enum maps to string");
    assert_eq!(by_name("tags"), CanonicalType::Json, "array maps to json");
    assert_eq!(by_name("meta"), CanonicalType::Json);
    assert_eq!(
        by_name("amount"),
        CanonicalType::BigDecimal {
            precision: Some(12),
            scale: Some(4)
        }
    );
    assert_eq!(by_name("created_at"), CanonicalType::LocalDateTime);

    // What the database documents about itself.
    assert_eq!(
        catalog.description.as_deref(),
        Some("Fixture database for haul integration tests.")
    );
    assert_eq!(requests.description.as_deref(), Some("One row per API call."));
    assert_eq!(
        requests.column("duration_ms").unwrap().meta.description.as_deref(),
        Some("Time to answer, in milliseconds.")
    );
    assert_eq!(requests.column("kind").unwrap().meta.values, vec!["live", "dataset"]);
    let terms = catalog.find("public", "terms_acceptances").expect("terms_acceptances");
    assert_eq!(
        terms
            .column("organization_clerk_id")
            .unwrap()
            .meta
            .references
            .as_deref(),
        Some("public.organizations.clerk_id")
    );

    let no_key = catalog.find("public", "no_key_log").expect("no_key_log");
    assert!(no_key.primary_key.is_empty());
    assert_eq!(no_key.column("seen_at").unwrap().canonical, CanonicalType::Instant);
}

#[tokio::test(flavor = "multi_thread")]
async fn full_refresh_reads_every_row_across_partitions() {
    let Some(source) = source() else { return };
    let catalog = source.discover().await.unwrap();
    let table = catalog.find("public", "requests").unwrap().clone();
    let expected = count("SELECT count(*) FROM requests", &[]).await;

    let mut stream = source
        .read(ReadRequest {
            table: table.clone(),
            mode: ResolvedSyncMode::FullRefresh,
            state: StreamState::default(),
            options: ReadOptions {
                partitions: 4,
                batch_rows: 20_000,
                ..Default::default()
            },
            row_limit: None,
            children: vec![],
            now: chrono::Utc::now(),
        })
        .await
        .unwrap();

    let mut rows = 0usize;
    let mut batches = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        assert_eq!(batch.batch.num_columns(), table.columns.len());
        assert_eq!(batch.table, "public.requests");
        rows += batch.batch.num_rows();
        batches += 1;
    }
    assert_eq!(i64::try_from(rows), Ok(expected));
    assert!(
        batches >= rows / 20_000,
        "expected batches of at most 20k rows, got {batches}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cursor_read_returns_only_newer_rows() {
    let Some(source) = source() else { return };
    let catalog = source.discover().await.unwrap();
    let table = catalog.find("public", "requests").unwrap().clone();

    let newest = read_max_created_at(&source, &table).await;
    let since = newest - chrono::Duration::seconds(1000);
    let expected = count("SELECT count(*) FROM requests WHERE created_at > $1", &[&since]).await;
    assert!(
        expected > 0,
        "seed data should have rows in the last 1000 seconds before the newest"
    );

    let mut stream = source
        .read(ReadRequest {
            table: table.clone(),
            mode: ResolvedSyncMode::Cursor {
                column: "created_at".into(),
                kind: CursorKind::Timestamp,
                lookback_seconds: 0,
            },
            state: StreamState {
                cursor: Some(CursorValue::Timestamp(since)),
                ..Default::default()
            },
            options: ReadOptions::default(),
            row_limit: None,
            children: vec![],
            now: chrono::Utc::now(),
        })
        .await
        .unwrap();

    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().batch.num_rows();
    }
    assert_eq!(i64::try_from(rows), Ok(expected));
}

#[tokio::test(flavor = "multi_thread")]
async fn row_limit_caps_the_read() {
    let Some(source) = source() else { return };
    let catalog = source.discover().await.unwrap();
    let table = catalog.find("public", "requests").unwrap().clone();
    let mut stream = source
        .read(ReadRequest {
            table,
            mode: ResolvedSyncMode::FullRefresh,
            state: StreamState::default(),
            options: ReadOptions {
                partitions: 4,
                batch_rows: 1_000,
                ..Default::default()
            },
            row_limit: Some(2_000),
            children: vec![],
            now: chrono::Utc::now(),
        })
        .await
        .unwrap();
    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().batch.num_rows();
    }
    assert!(rows <= 2_000 && rows > 0, "got {rows} rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_the_stream_excludes_is_never_asked_for() {
    let Some(source) = source() else { return };
    let catalog = source.discover().await.unwrap();
    let mut table = catalog.find("public", "requests").unwrap().clone();
    let selection =
        haul_core::selection::ColumnSelection::new(None, vec!["meta".into(), "api_key_clerk_id".into()], vec![])
            .unwrap();
    selection.apply(&mut table, true).unwrap();

    let mut stream = source
        .read(ReadRequest {
            table,
            mode: ResolvedSyncMode::FullRefresh,
            state: StreamState::default(),
            options: ReadOptions {
                partitions: 2,
                batch_rows: 500,
                ..Default::default()
            },
            row_limit: Some(500),
            children: vec![],
            now: chrono::Utc::now(),
        })
        .await
        .unwrap();
    let batch = stream.next().await.expect("a batch").unwrap().batch;
    let schema = batch.schema();
    assert!(batch.num_rows() > 0);
    assert!(schema.field_with_name("endpoint").is_ok());
    assert!(
        schema.field_with_name("meta").is_err() && schema.field_with_name("api_key_clerk_id").is_err(),
        "the SELECT lists only the columns that land"
    );
}

/// The test database read as `haul_column_reader`, which the seed grants four
/// columns of `requests` and nothing else.
fn column_reader() -> Option<PostgresSource> {
    let url = std::env::var("HAUL_TEST_PG_URL").ok()?;
    let separator = if url.contains('?') { '&' } else { '?' };
    Some(PostgresSource::new(&format!("{url}{separator}options=-c%20role%3Dhaul_column_reader")).expect("valid url"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_granted_only_some_columns_reads_a_stream_that_selects_them() {
    let Some(source) = column_reader() else { return };
    let catalog = source
        .discover()
        .await
        .expect("the seed creates haul_column_reader; run scripts/seed-test-db.sql on a database seeded before it did");
    let discovered = catalog.find("public", "requests").unwrap().clone();
    assert!(
        discovered.column("organization_clerk_id").is_some(),
        "the catalog lists every column, readable or not"
    );
    let request = |table| ReadRequest {
        table,
        mode: ResolvedSyncMode::FullRefresh,
        state: StreamState::default(),
        options: ReadOptions {
            partitions: 1,
            batch_rows: 100,
            ..Default::default()
        },
        row_limit: Some(100),
        children: vec![],
        now: chrono::Utc::now(),
    };

    // The whole table is refused by the database, which is the point of the grant.
    let mut whole = source.read(request(discovered.clone())).await.unwrap();
    let refused = whole.next().await.expect("an item").unwrap_err();
    assert!(
        refused
            .message
            .contains("reading public.requests failed: permission denied"),
        "{refused}"
    );
    assert!(
        refused
            .fix
            .as_deref()
            .unwrap_or_default()
            .contains("each column that lands")
    );

    let mut granted = discovered;
    let selection = haul_core::selection::ColumnSelection::new(
        Some(vec![
            "_id".into(),
            "endpoint".into(),
            "status".into(),
            "created_at".into(),
        ]),
        vec![],
        vec![],
    )
    .unwrap();
    selection.apply(&mut granted, true).unwrap();
    let mut stream = source.read(request(granted)).await.unwrap();
    let batch = stream.next().await.expect("a batch").unwrap().batch;
    assert_eq!(batch.num_columns(), 4);
    assert!(batch.num_rows() > 0);
}

/// Raw count through tokio-postgres, so expectations follow the data instead
/// of a fixed seed.
async fn count(sql: &str, params: &[&(dyn tokio_postgres::types::ToSql + Sync)]) -> i64 {
    let url = std::env::var("HAUL_TEST_PG_URL").unwrap();
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client.query_one(sql, params).await.unwrap().get::<_, i64>(0)
}

async fn read_max_created_at(source: &PostgresSource, table: &haul_core::schema::TableSchema) -> chrono::NaiveDateTime {
    let mut stream = source
        .read(ReadRequest {
            table: table.clone(),
            mode: ResolvedSyncMode::FullRefresh,
            state: StreamState::default(),
            options: ReadOptions {
                partitions: 1,
                batch_rows: 50_000,
                ..Default::default()
            },
            row_limit: None,
            children: vec![],
            now: chrono::Utc::now(),
        })
        .await
        .unwrap();
    let mut max: Option<CursorValue> = None;
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        if let Some(v) = haul_core::batch::max_cursor(&batch.batch, "created_at").unwrap() {
            max = Some(match max.take() {
                Some(m) => m.max(v),
                None => v,
            });
        }
    }
    match max {
        Some(CursorValue::Timestamp(t)) => t,
        other => panic!("unexpected max {other:?}"),
    }
}

/// A source whose connections carry `name`, and a client to watch them with.
/// Other tests share the database, so everything here goes by that name.
async fn named(name: &str) -> Option<(PostgresSource, tokio_postgres::Client)> {
    let url = std::env::var("HAUL_TEST_PG_URL").ok()?;
    let joiner = if url.contains('?') { '&' } else { '?' };
    let source = PostgresSource::new(&format!("{url}{joiner}application_name={name}")).expect("valid url");
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(connection);
    Some((source, client))
}

async fn whole_table(source: &PostgresSource, table: &str, options: ReadOptions) -> ReadRequest {
    let catalog = source.discover().await.unwrap();
    ReadRequest {
        table: catalog.find("public", table).unwrap().clone(),
        children: vec![],
        mode: ResolvedSyncMode::FullRefresh,
        state: StreamState::default(),
        options,
        row_limit: None,
        now: chrono::Utc::now(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_the_server_ends_mid_read_is_worth_another_try() {
    let name = format!("haul_ended_{}", std::process::id());
    let Some((source, admin)) = named(&name).await else {
        return;
    };
    let options = ReadOptions {
        partitions: 1,
        batch_rows: 100,
        ..Default::default()
    };
    let request = whole_table(&source, "requests", options).await;
    let mut batches = source.read(request).await.unwrap();
    batches.next().await.unwrap().unwrap();
    let ended = admin
        .query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
            &[&name],
        )
        .await
        .unwrap();
    assert!(!ended.is_empty(), "the read was still open");
    let mut failure = None;
    while let Some(item) = batches.next().await {
        if let Err(error) = item {
            failure = Some(error);
        }
    }
    let failure = failure.expect("a read cut short is an error, not the end of the rows");
    assert!(failure.transient, "{failure:?}");
    assert!(
        failure.message.contains("lost the connection while reading"),
        "{failure:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_side_by_side_share_the_connections() {
    let name = format!("haul_shared_{}", std::process::id());
    let Some((source, admin)) = named(&name).await else {
        return;
    };
    let options = ReadOptions {
        partitions: 2,
        streams: 2,
        batch_rows: 100,
    };
    let request = whole_table(&source, "requests", options).await;
    let mut first = source.read(request.clone()).await.unwrap();
    first.next().await.unwrap().unwrap();
    let mut second = source.read(request).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let open: i64 = admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND state = 'active'",
            &[&name],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(open, 2, "two partitions each, and still two connections");

    let mut rows = [100, 0];
    while let Some(item) = first.next().await {
        rows[0] += item.unwrap().batch.num_rows();
    }
    while let Some(item) = second.next().await {
        rows[1] += item.unwrap().batch.num_rows();
    }
    assert_eq!(rows[0], rows[1], "the second read got its turn and every row");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_split_read_sees_the_table_as_it_was_at_one_moment() {
    let name = format!("haul_moment_{}", std::process::id());
    let Some((source, admin)) = named(&name).await else {
        return;
    };
    // Two ranges of blocks, and rows enough that the first is not read at once.
    let rows = 20_000;
    admin
        .batch_execute(&format!(
            "CREATE TABLE {name} (id int PRIMARY KEY, pad text);
             INSERT INTO {name} SELECT g, repeat('x', 400) FROM generate_series(1, {rows}) g;
             ANALYZE {name};"
        ))
        .await
        .unwrap();
    let options = ReadOptions {
        partitions: 2,
        streams: 2,
        batch_rows: 100,
    };
    // Another stream holds one of the two connections, so the second range
    // waits, as it does in a pipeline of many tables.
    let busy = ReadOptions {
        partitions: 1,
        ..options.clone()
    };
    let mut other = source.read(whole_table(&source, "requests", busy).await).await.unwrap();
    other.next().await.unwrap().unwrap();
    let mut read = source.read(whole_table(&source, &name, options).await).await.unwrap();
    let mut seen = read.next().await.unwrap().unwrap().batch.num_rows();

    // Every row changes and moves, and the last ones go.
    admin
        .batch_execute(&format!(
            "UPDATE {name} SET pad = pad || 'y'; DELETE FROM {name} WHERE id > {rows} / 2;"
        ))
        .await
        .unwrap();
    drop(other);
    while let Some(item) = read.next().await {
        seen += item.unwrap().batch.num_rows();
    }
    admin.batch_execute(&format!("DROP TABLE {name}")).await.unwrap();
    assert_eq!(seen, rows, "each row once, as it was when the read began");
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_and_keys_are_of_one_moment() {
    let name = format!("haul_keys_{}", std::process::id());
    let Some((source, admin)) = named(&name).await else {
        return;
    };
    admin
        .batch_execute(&format!(
            "CREATE TABLE {name} (id int PRIMARY KEY, version int NOT NULL);
             INSERT INTO {name} SELECT g, g FROM generate_series(1, 5000) g;"
        ))
        .await
        .unwrap();
    let options = ReadOptions {
        batch_rows: 100,
        ..Default::default()
    };
    let mut request = whole_table(&source, &name, options).await;
    request.mode = ResolvedSyncMode::Cursor {
        column: "version".into(),
        kind: CursorKind::Integer,
        lookback_seconds: 0,
    };
    request.state.cursor = Some(CursorValue::Integer(1000));
    let (mut rows, mut keys) = source.read_with_keys(request).await.unwrap();
    let mut read = rows.next().await.unwrap().unwrap().batch.num_rows();
    // The rows are still being read, so the list of keys has not begun.
    admin
        .batch_execute(&format!(
            "DELETE FROM {name} WHERE id > 10; INSERT INTO {name} VALUES (9000, 9000);"
        ))
        .await
        .unwrap();
    while let Some(item) = rows.next().await {
        read += item.unwrap().batch.num_rows();
    }
    let mut listed = vec![];
    while let Some(batch) = keys.next().await {
        listed.push(batch.unwrap().num_rows());
    }
    admin.batch_execute(&format!("DROP TABLE {name}")).await.unwrap();
    assert_eq!((read, listed.iter().sum::<usize>()), (4000, 5000));
    assert_eq!(listed.last(), Some(&0), "the end of the list says so");
}

#[tokio::test(flavor = "multi_thread")]
async fn any_primary_key_can_be_listed_and_looked_up() {
    let name = format!("haul_lookup_{}", std::process::id());
    let Some((source, admin)) = named(&name).await else {
        return;
    };
    // One table per type, and one with a key of them all. Values are picked to
    // break a careless round trip through text.
    let types = [
        ("smallint", "(g - 3)::smallint"),
        ("bigint", "9007199254740993 + g"),
        ("numeric(12,4)", "g / 8.0"),
        ("numeric", "10 ^ -g"),
        ("double precision", "0.1::float8 + g"),
        ("real", "0.1::real * g"),
        ("boolean", "g % 2 = 0"),
        (
            "text",
            "case g when 1 then '' when 2 then 'NULL' when 3 then 'it''s {a,\"b\"}' else E'a\\\\b\\n' || g end",
        ),
        ("character(5)", "'a' || g"),
        ("uuid", "md5(g::text)::uuid"),
        ("date", "date '0001-01-01' + g * 400000"),
        ("time", "time '23:59:59.999999' - g * interval '1 microsecond'"),
        (
            "timestamp",
            "timestamp '1969-12-31 23:59:59.999999' - g * interval '1 microsecond'",
        ),
        (
            "timestamptz",
            "timestamptz '2026-03-29 01:59:59.123456+01' + g * interval '1 hour'",
        ),
        ("interval", "g * interval '1 month 1.5 seconds'"),
        ("money", "(g * 1234.56)::numeric::money"),
        ("bytea", "decode(lpad(to_hex(g * 255), 6, '0'), 'hex')"),
        ("jsonb", "jsonb_build_object('b', g, 'a', 'x')"),
        ("integer[]", "array[g, null, 3]"),
        ("inet", "'10.0.0.0'::inet + g"),
        ("int4range", "int4range(g, g + 5)"),
        (r#""Odd ""type""#, r#"(array['it''s', 'B', 'c d']::"Odd ""type"[])[g]"#),
    ];
    admin
        .batch_execute(r#"DROP TYPE IF EXISTS "Odd ""type"; CREATE TYPE "Odd ""type" AS ENUM ('it''s', 'B', 'c d');"#)
        .await
        .unwrap();
    let mut tables: Vec<(String, String)> = types
        .iter()
        .enumerate()
        .map(|(i, (ty, value))| {
            let table = format!("{name}_{i}");
            let rows = if *ty == "boolean" { 2 } else { 3 };
            let sql = format!(
                r#"CREATE TABLE {table} ("the ""key" {ty} PRIMARY KEY, n int);
                   INSERT INTO {table} SELECT {value}, g FROM generate_series(1, {rows}) g;"#
            );
            (table, sql)
        })
        .collect();
    let columns: Vec<String> = types
        .iter()
        .enumerate()
        .map(|(i, (ty, _))| format!("k{i} {ty}"))
        .collect();
    let names: Vec<String> = (0..types.len()).rev().map(|i| format!("k{i}")).collect();
    let values: Vec<&str> = types.iter().map(|(_, value)| *value).collect();
    tables.push((
        format!("{name}_all"),
        format!(
            "CREATE TABLE {name}_all ({}, n int, PRIMARY KEY ({}));
             INSERT INTO {name}_all SELECT {}, g FROM generate_series(1, 3) g;",
            columns.join(", "),
            names.join(", "),
            values.join(", ")
        ),
    ));
    for (_, sql) in &tables {
        admin
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }

    let catalog = source.discover().await.unwrap();
    for (table, _) in &tables {
        let schema = catalog.find("public", table).unwrap().clone();
        let kind = schema.columns[0].source_type.clone();
        let request = ReadRequest {
            table: schema.clone(),
            children: vec![],
            mode: ResolvedSyncMode::FullRefresh,
            state: StreamState::default(),
            options: ReadOptions::default(),
            row_limit: None,
            now: chrono::Utc::now(),
        };
        let (mut rows, mut keys) = source.read_with_keys(request).await.unwrap();
        let all = rows
            .next()
            .await
            .unwrap()
            .unwrap_or_else(|e| panic!("{kind}: {e:?}"))
            .batch;
        let keys = keys.next().await.unwrap().unwrap();
        assert_eq!(keys.num_columns(), schema.primary_key.len(), "{kind}");
        assert_eq!(keys.schema().field(0).name(), &schema.primary_key[0], "{kind}");

        // Every key finds its own row and no other.
        for i in 0..keys.num_rows() {
            let mut found = source
                .read_rows(&schema, keys.slice(i, 1), &ReadOptions::default())
                .await
                .unwrap();
            let row = found
                .next()
                .await
                .unwrap_or_else(|| panic!("{kind}: key {i} was not found"))
                .unwrap_or_else(|e| panic!("{kind}: {e:?}"));
            let mut key_columns = vec![];
            for column in &schema.primary_key {
                key_columns.push(row.batch.schema().index_of(column).unwrap());
            }
            assert_eq!(
                row.batch.project(&key_columns).unwrap().columns(),
                keys.slice(i, 1).columns(),
                "{kind}"
            );
        }
        let mut found = source.read_rows(&schema, keys, &ReadOptions::default()).await.unwrap();
        assert_eq!(
            found.next().await.unwrap().unwrap().batch.num_rows(),
            all.num_rows(),
            "{kind}"
        );
        admin.batch_execute(&format!("DROP TABLE {table}")).await.unwrap();
    }
    admin.batch_execute(r#"DROP TYPE "Odd ""type""#).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn discovery_holds_while_tables_come_and_go() {
    let name = format!("haul_brief_{}", std::process::id());
    let Some((source, admin)) = named(&name).await else {
        return;
    };
    // Dropped and made again all the while, as a tool that rebuilds its tables
    // does. Every one of them has a key and forty columns.
    let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let rebuilding = {
        let name = name.clone();
        tokio::spawn(async move {
            let columns: String = (1..40).map(|i| format!(", c{i} int")).collect();
            let make: String = (0..20)
                .map(|i| format!("CREATE TABLE {name}_{i} (id int PRIMARY KEY{columns});"))
                .collect();
            while std::time::Instant::now() < until {
                admin.batch_execute(&make).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                for i in 0..20 {
                    admin.batch_execute(&format!("DROP TABLE {name}_{i}")).await.unwrap();
                }
            }
        })
    };
    let mut seen = 0;
    while std::time::Instant::now() < until {
        let catalog = source.discover().await.unwrap();
        for table in catalog.tables.iter().filter(|t| t.name.starts_with(&name)) {
            seen += 1;
            assert_eq!(table.primary_key, ["id"], "{}", table.name);
            assert_eq!(table.columns.len(), 40, "{}", table.name);
        }
    }
    rebuilding.await.unwrap();
    assert!(seen > 0, "no table was there at the time");
}
