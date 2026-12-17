//! Column selection end to end, against a source that sends whole records
//! whatever it is asked for, as an API or a file does: an excluded column
//! never reaches the warehouse and a hashed one lands only as its hash.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::stream;
use haul_core::config::{PipelineConfig, ReadOptions, StreamConfig};
use haul_core::error::Result;
use haul_core::naming::NamingStyle;
use haul_core::schema::{Catalog, Column, TableSchema};
use haul_core::source::{BatchStream, CheckReport, ReadRequest, Source, SourceBatch};
use haul_core::state::StateStore;
use haul_core::system_columns::Preset;
use haul_core::types::{self, CanonicalType};
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{RunOptions, plan, run, state_backend};

/// People with an email and a password hash. Every read sends every field,
/// and a `phone` discovery never saw.
struct People;

#[async_trait]
impl Source for People {
    fn kind(&self) -> &'static str {
        "people"
    }

    async fn check(&self) -> Result<CheckReport> {
        Ok(CheckReport::default())
    }

    async fn discover(&self) -> Result<Catalog> {
        let mut table = TableSchema::new("", "people");
        table.columns = vec![
            Column::inferred("id", CanonicalType::Long, 1),
            Column::inferred("email", CanonicalType::String, 2),
            Column::inferred("password_hash", CanonicalType::String, 3),
        ];
        table.primary_key = vec!["id".into()];
        table.late_columns = true;
        Ok(Catalog {
            description: None,
            tables: vec![table],
            warnings: vec![],
        })
    }

    async fn read(&self, _request: ReadRequest) -> Result<BatchStream> {
        let schema = Arc::new(Schema::new(vec![
            types::field("id", &CanonicalType::Long, false),
            types::field("email", &CanonicalType::String, true),
            types::field("password_hash", &CanonicalType::String, true),
            types::field("phone", &CanonicalType::String, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("ana@example.com"), None])),
                Arc::new(StringArray::from(vec!["$2b$ana", "$2b$ben"])),
                Arc::new(StringArray::from(vec!["+1 555 0100", "+1 555 0101"])),
            ],
        )
        .unwrap();
        let item = SourceBatch {
            table: "people".into(),
            batch,
        };
        Ok(Box::pin(stream::iter(vec![Ok(item)])))
    }
}

fn pipeline(stream: StreamConfig) -> PipelineConfig {
    PipelineConfig {
        source: "app".into(),
        destination: "warehouse".into(),
        naming: None,
        system_columns: Preset::Haul,
        schema_prefix: None,
        schedule: None,
        read: ReadOptions::default(),
        hash_salt: Some("${secret:HAUL_SELECTION_TEST_SALT}".into()),
        pii: Default::default(),
        streams: [("people".to_string(), stream)].into_iter().collect(),
    }
}

async fn sync(config: &PipelineConfig, dest: &DuckDbDestination, files: &StateStore) -> haul_engine::RunReport {
    let catalog = People.discover().await.unwrap();
    let state = state_backend(dest, files).load("people_to_warehouse").unwrap();
    let plan = plan(
        "people_to_warehouse",
        config,
        &catalog,
        &state,
        NamingStyle::Application,
    )
    .unwrap();
    run(&plan, config, &People, dest, files, &RunOptions::default())
        .await
        .unwrap()
}

fn names(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// The table's columns that are not haul's own, in order.
fn landed_columns(conn: &duckdb::Connection) -> Vec<String> {
    let mut statement = conn
        .prepare(
            "select column_name from information_schema.columns \
             where table_schema = 'app' and table_name = 'people' and column_name not like '\\_haul%' escape '\\' \
             order by ordinal_position",
        )
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|name| name.unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_stream_leaves_out_never_lands_and_a_hash_lands_in_place_of_the_value() {
    haul_core::env::install(haul_core::env::parse("HAUL_SELECTION_TEST_SALT=pepper\n").unwrap());
    let dir = std::env::temp_dir().join(format!("haul-engine-selection-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("warehouse.duckdb").display().to_string();
    let files = StateStore::new(dir.join("state"));

    let selective = pipeline(StreamConfig {
        exclude: names(&["password_hash", "phone"]),
        hash: names(&["email"]),
        ..Default::default()
    });
    let dest = DuckDbDestination::open_attached(&path).unwrap();
    let report = sync(&selective, &dest, &files).await;
    assert!(report.ok, "{report:?}");
    assert_eq!(report.streams[0].rows_written, 2);
    drop(dest);

    let conn = duckdb::Connection::open(&path).unwrap();
    assert_eq!(
        landed_columns(&conn),
        vec!["id", "email"],
        "neither the discovered column nor the one revealed mid-run landed"
    );
    let (hash, missing): (String, Option<String>) = conn
        .query_row(
            "select max(email) filter (where id = 1), max(email) filter (where id = 2) from app.people",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(hash.len(), 64, "a SHA-256 in hex: {hash}");
    assert!(hash.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(missing, None, "a null stays null, so it still counts as missing");
    let anywhere: i64 = conn
        .query_row(
            "select count(*) from app.people where email like '%example.com%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(anywhere, 0);
    drop(conn);

    // `select` is the stricter form: a column the source adds later stays out
    // until it is listed.
    let listed = pipeline(StreamConfig {
        select: Some(names(&["id", "email"])),
        hash: names(&["email"]),
        ..Default::default()
    });
    let dest = DuckDbDestination::open_attached(&path).unwrap();
    let again = sync(&listed, &dest, &files).await;
    assert!(again.ok, "{again:?}");
    assert!(again.streams[0].tables[0].columns_added.is_empty());
    drop(dest);
    let conn = duckdb::Connection::open(&path).unwrap();
    assert_eq!(landed_columns(&conn), vec!["id", "email"]);
    let same: String = conn
        .query_row("select email from app.people where id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(same, hash, "the same value and salt hash the same on every run");
    drop(conn);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_excluded_after_it_landed_stops_being_filled() {
    haul_core::env::install(haul_core::env::parse("HAUL_SELECTION_TEST_SALT=pepper\n").unwrap());
    let dir = std::env::temp_dir().join(format!("haul-engine-selection-late-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("warehouse.duckdb").display().to_string();
    let files = StateStore::new(dir.join("state"));

    let dest = DuckDbDestination::open_attached(&path).unwrap();
    assert!(sync(&pipeline(StreamConfig::default()), &dest, &files).await.ok);
    drop(dest);

    let selective = pipeline(StreamConfig {
        exclude: names(&["password_hash", "phone"]),
        hash: names(&["email"]),
        ..Default::default()
    });
    let dest = DuckDbDestination::open_attached(&path).unwrap();
    let report = sync(&selective, &dest, &files).await;
    assert!(report.ok, "{report:?}");
    drop(dest);

    // The warehouse column is haul's to fill, not to drop: it stays, and the
    // rows a run writes no longer carry a value in it.
    let conn = duckdb::Connection::open(&path).unwrap();
    assert_eq!(landed_columns(&conn), vec!["id", "email", "password_hash", "phone"]);
    let (readable, hashed): (i64, i64) = conn
        .query_row(
            "select count(password_hash) + count(phone), count(*) filter (where length(email) = 64) from app.people",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        readable, 0,
        "rows written after the change hold nothing in the excluded columns"
    );
    assert_eq!(hashed, 1, "the email that was readable is now its hash");
    drop(conn);
    let _ = std::fs::remove_dir_all(dir);
}
