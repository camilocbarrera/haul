//! Catalog discovery from `pg_catalog`: columns with their comments and enum
//! values, primary keys, leading index columns, single-column foreign keys and
//! the database's own comment. Nothing about a specific database is assumed;
//! whatever the database documents about itself becomes table and column
//! metadata.

use std::collections::{BTreeMap, HashSet};

use haul_core::error::{HaulError, Result};
use haul_core::metadata::ColumnMeta;
use haul_core::schema::{Catalog, Column, CursorCandidate, TableKind, TableSchema};
use tokio_postgres::Client;

use crate::extract::{ONE_MOMENT, commit};
use crate::types::map_type;

const COLUMNS_SQL: &str = r#"
SELECT n.nspname, c.relname, c.relkind::text, c.reltuples::bigint,
       pg_relation_size(c.oid) AS main_bytes,
       a.attnum, a.attname, format_type(a.atttypid, a.atttypmod) AS type_name, a.attnotnull,
       t.typtype::text, t.typcategory::text, bt.typname AS base_type,
       obj_description(c.oid, 'pg_class') AS table_comment,
       col_description(c.oid, a.attnum) AS column_comment,
       CASE WHEN t.typtype = 'e' THEN
           ARRAY(SELECT e.enumlabel::text FROM pg_enum e WHERE e.enumtypid = t.oid ORDER BY e.enumsortorder)
       END AS enum_values
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
JOIN pg_type t ON t.oid = a.atttypid
LEFT JOIN pg_type bt ON t.typtype = 'd' AND bt.oid = t.typbasetype
WHERE c.relkind IN ('r', 'p', 'v', 'm')
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname NOT LIKE 'pg\_%'
ORDER BY n.nspname, c.relname, a.attnum
"#;

const PRIMARY_KEYS_SQL: &str = r#"
SELECT n.nspname, c.relname, a.attname, k.ord
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) ON true
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
WHERE i.indisprimary
ORDER BY n.nspname, c.relname, k.ord
"#;

const LEADING_INDEX_COLUMNS_SQL: &str = r#"
SELECT DISTINCT n.nspname, c.relname, a.attname
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
WHERE i.indkey[0] > 0
"#;

const FOREIGN_KEYS_SQL: &str = r#"
SELECT n.nspname, c.relname, a.attname, fn.nspname, fc.relname, fa.attname
FROM pg_constraint k
JOIN pg_class c ON c.oid = k.conrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_class fc ON fc.oid = k.confrelid
JOIN pg_namespace fn ON fn.oid = fc.relnamespace
JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = k.conkey[1]
JOIN pg_attribute fa ON fa.attrelid = k.confrelid AND fa.attnum = k.confkey[1]
WHERE k.contype = 'f' AND cardinality(k.conkey) = 1
"#;

const DATABASE_COMMENT_SQL: &str =
    "SELECT shobj_description(d.oid, 'pg_database') FROM pg_database d WHERE d.datname = current_database()";

pub(crate) async fn discover(client: &Client) -> Result<Catalog> {
    // One snapshot for all of it: a table made again between two queries would
    // seem to have no key, and be synced as one that has none.
    client.batch_execute(ONE_MOMENT).await.map_err(discovery_error)?;
    let column_rows = client.query(COLUMNS_SQL, &[]).await.map_err(discovery_error)?;
    let pk_rows = client.query(PRIMARY_KEYS_SQL, &[]).await.map_err(discovery_error)?;
    let index_rows = client
        .query(LEADING_INDEX_COLUMNS_SQL, &[])
        .await
        .map_err(discovery_error)?;
    let fk_rows = client.query(FOREIGN_KEYS_SQL, &[]).await.map_err(discovery_error)?;
    let description: Option<String> = client
        .query_opt(DATABASE_COMMENT_SQL, &[])
        .await
        .map_err(discovery_error)?
        .and_then(|row| row.get(0));
    commit(client).await;

    // `schema.table.column` a column points to, keyed by the column.
    let mut references: BTreeMap<(String, String, String), String> = BTreeMap::new();
    for row in &fk_rows {
        references.insert(
            (row.get(0), row.get(1), row.get(2)),
            format!(
                "{}.{}.{}",
                row.get::<_, String>(3),
                row.get::<_, String>(4),
                row.get::<_, String>(5)
            ),
        );
    }

    let mut primary_keys: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in &pk_rows {
        let key = (row.get::<_, String>(0), row.get::<_, String>(1));
        primary_keys.entry(key).or_default().push(row.get::<_, String>(2));
    }

    let mut indexed: HashSet<(String, String, String)> = HashSet::new();
    for row in &index_rows {
        indexed.insert((row.get(0), row.get(1), row.get(2)));
    }

    let mut tables: BTreeMap<(String, String), TableSchema> = BTreeMap::new();
    let mut dropped: HashSet<(String, String)> = HashSet::new();
    for row in &column_rows {
        let namespace: String = row.get(0);
        let name: String = row.get(1);
        let relkind: String = row.get(2);
        let reltuples: i64 = row.get(3);
        // The snapshot still shows a table dropped since. Its size does not.
        let Some(main_bytes) = row.get::<_, Option<i64>>(4) else {
            dropped.insert((namespace, name));
            continue;
        };
        let position: i16 = row.get(5);
        let column_name: String = row.get(6);
        let type_name: String = row.get(7);
        let not_null: bool = row.get(8);
        let typtype: String = row.get(9);
        let typcategory: String = row.get(10);
        let base_type: Option<String> = row.get(11);
        let table_comment: Option<String> = row.get(12);
        let column_comment: Option<String> = row.get(13);
        let enum_values: Option<Vec<String>> = row.get(14);

        let key = (namespace.clone(), name.clone());
        let table = tables.entry(key.clone()).or_insert_with(|| {
            let mut t = TableSchema::new(&namespace, &name);
            t.kind = match relkind.as_str() {
                "p" => TableKind::Partitioned,
                "v" | "m" => TableKind::View,
                _ => TableKind::Table,
            };
            t.primary_key = primary_keys.get(&key).cloned().unwrap_or_default();
            t.estimated_rows = (reltuples >= 0).then_some(reltuples);
            t.estimated_bytes = Some(main_bytes);
            t.lists_keys = true;
            t.description = table_comment.clone();
            t
        });

        let mapped = map_type(&type_name, &typtype, &typcategory, base_type.as_deref());
        if let Some(kind) = mapped.canonical.cursor_kind() {
            let leads_index = indexed.contains(&(namespace.clone(), name.clone(), column_name.clone()));
            let leads_pk = table.primary_key.first() == Some(&column_name);
            table.cursor_candidates.push(CursorCandidate {
                column: column_name.clone(),
                kind,
                indexed: leads_index || leads_pk,
            });
        }
        let reference = references
            .get(&(namespace.clone(), name.clone(), column_name.clone()))
            .cloned();
        table.columns.push(Column {
            name: column_name,
            source_type: type_name,
            canonical: mapped.canonical,
            nullable: !not_null,
            position: position as i32,
            meta: ColumnMeta {
                references: reference,
                description: column_comment,
                values: enum_values.unwrap_or_default(),
                ..Default::default()
            },
        });
    }

    // It may have been there for its first columns.
    tables.retain(|key, _| !dropped.contains(key));

    Ok(Catalog {
        description,
        tables: tables.into_values().collect(),
        warnings: vec![],
    })
}

fn discovery_error(e: tokio_postgres::Error) -> HaulError {
    HaulError::discovery(format!("catalog query failed: {e}"))
        .with_fix("The role needs SELECT on pg_catalog, which every role has by default. Check the connection is to a Postgres 12 or newer server.")
        .with_source(e)
}
