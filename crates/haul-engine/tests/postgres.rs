//! The promise of an incremental stream, against a real Postgres that is being
//! written to: after a run, the table has the rows the source has. Reads
//! `HAUL_TEST_PG_URL` and skips when it is unset.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::time::{Duration, Instant};

use haul_core::config::PipelineConfig;
use haul_core::naming::NamingStyle;
use haul_core::source::Source;
use haul_core::state::StateStore;
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{RunOptions, StreamResult, plan, run, state_backend};
use haul_source_postgres::PostgresSource;

async fn connect(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

async fn sync(source: &PostgresSource, dest: &DuckDbDestination, config: &PipelineConfig) -> StreamResult {
    let files = StateStore::new("unused");
    let state = state_backend(dest, &files).load("p").unwrap();
    let catalog = source.discover().await.unwrap();
    let mut plan = plan("p", config, &catalog, &state, NamingStyle::Database).unwrap();
    plan.settle(source, dest, config, &state).unwrap();
    let mut report = run(&plan, config, source, dest, &files, &RunOptions::default())
        .await
        .unwrap();
    assert!(report.ok, "{report:?}");
    report.streams.remove(0)
}

/// One transaction of a busy application: it adds rows stamped with the time it
/// began, deletes some, puts some back as they were, takes its time, and now
/// and then changes its mind.
fn transaction(table: &str) -> String {
    format!(
        "DO $$ BEGIN
           INSERT INTO {table} (body) SELECT md5(random()::text) FROM generate_series(1, 20);
           WITH gone AS (DELETE FROM {table} WHERE id IN (SELECT id FROM {table} ORDER BY random() LIMIT 8) RETURNING *)
             INSERT INTO {table}_bin SELECT * FROM gone;
           WITH back AS (DELETE FROM {table}_bin WHERE id IN (SELECT id FROM {table}_bin ORDER BY random() LIMIT 3) RETURNING *)
             INSERT INTO {table} OVERRIDING SYSTEM VALUE SELECT * FROM back;
           PERFORM pg_sleep(random() * 0.05);
           IF random() < 0.1 THEN RAISE EXCEPTION 'changed my mind'; END IF;
         END $$"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_run_the_table_has_the_rows_a_busy_database_has() {
    let Ok(url) = std::env::var("HAUL_TEST_PG_URL") else {
        return;
    };
    let table = format!("haul_busy_{}", std::process::id());
    let admin = connect(&url).await;
    admin
        .batch_execute(&format!(
            "CREATE TABLE {table} (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body text, updated_at timestamptz NOT NULL DEFAULT now());
             CREATE INDEX ON {table} (updated_at);
             CREATE TABLE {table}_bin (LIKE {table});
             INSERT INTO {table} (body) SELECT md5(g::text) FROM generate_series(1, 2000) g;"
        ))
        .await
        .unwrap();
    let until = Instant::now() + Duration::from_secs(3);
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let (url, work) = (url.clone(), transaction(&table));
            tokio::spawn(async move {
                let client = connect(&url).await;
                while Instant::now() < until {
                    // Some change their mind, and some wait for each other.
                    let _ = client.batch_execute(&work).await;
                }
            })
        })
        .collect();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb").display().to_string();
    let config: PipelineConfig = haul_core::yaml::from_str(&format!(
        "source: app\ndestination: local\nstreams: {{ public.{table}: {{ mode: incremental, cursor: updated_at }} }}\n"
    ))
    .unwrap();
    let source = PostgresSource::new(&url).unwrap();
    let dest = DuckDbDestination::open(&path).unwrap();
    let (mut runs, mut gone, mut recovered) = (0, 0, 0);
    while Instant::now() < until {
        let run = sync(&source, &dest, &config).await;
        assert!(run.deletes_checked && run.warnings.is_empty(), "{run:?}");
        runs += 1;
        gone += run.rows_soft_deleted;
        recovered += run.rows_recovered;
    }
    for worker in workers {
        worker.await.unwrap();
    }
    sync(&source, &dest, &config).await;
    drop(dest);

    let there: Vec<(i64, String)> = admin
        .query(&format!("SELECT id, body FROM {table} ORDER BY id"), &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    admin
        .batch_execute(&format!("DROP TABLE {table}, {table}_bin"))
        .await
        .unwrap();
    let conn = duckdb::Connection::open(&path).unwrap();
    let mut landed = conn
        .prepare(&format!(
            "SELECT id, body FROM app_public.{table} WHERE NOT _haul_deleted ORDER BY id"
        ))
        .unwrap();
    let here: Vec<(i64, String)> = landed
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        here.len(),
        there.len(),
        "after {runs} runs, {gone} deleted and {recovered} recovered"
    );
    assert_eq!(here, there);
    assert!(
        runs > 3 && gone > 0 && recovered > 0,
        "{runs} runs, {gone} deleted, {recovered} recovered"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_with_no_cursor_value_land_and_are_marked_when_gone() {
    let Ok(url) = std::env::var("HAUL_TEST_PG_URL") else {
        return;
    };
    let table = format!("haul_unset_{}", std::process::id());
    let admin = connect(&url).await;
    let change = async |sql: &str| admin.batch_execute(&sql.replace("{t}", &table)).await.unwrap();
    change("CREATE TABLE {t} (id int PRIMARY KEY, updated_at timestamptz); INSERT INTO {t} VALUES (1), (2), (3);")
        .await;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb").display().to_string();
    let config: PipelineConfig = haul_core::yaml::from_str(&format!(
        "source: app\ndestination: local\nstreams: {{ public.{table}: {{ mode: incremental, cursor: updated_at }} }}\n"
    ))
    .unwrap();
    let source = PostgresSource::new(&url).unwrap();
    let mut seen = vec![];
    // Nobody has set the column yet; then one row has it, and the ones without
    // are behind every cursor.
    for sql in [
        "",
        "DELETE FROM {t} WHERE id = 2",
        "UPDATE {t} SET updated_at = now() WHERE id = 1",
        "INSERT INTO {t} VALUES (4); DELETE FROM {t} WHERE id = 3",
    ] {
        change(sql).await;
        let dest = DuckDbDestination::open(&path).unwrap();
        sync(&source, &dest, &config).await;
        drop(dest);
        let conn = duckdb::Connection::open(&path).unwrap();
        let live = format!("SELECT string_agg(id, ',' ORDER BY id) FROM app_public.{table} WHERE NOT _haul_deleted");
        seen.push(conn.query_row(&live, [], |r| r.get::<_, String>(0)).unwrap());
    }
    change("DROP TABLE {t}").await;
    assert_eq!(seen, ["1,2,3", "1,3", "1,3", "1,4"]);
}
