//! Discovery for REST connectors: read the first page of every enabled stream,
//! infer columns from the records, and describe the tables the manifest
//! produces, root and child alike.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use haul_core::error::{ErrorCode, Result};
use haul_core::schema::{Catalog, ChildOf, Column, CursorCandidate, TableSchema};
use haul_core::sync::WriteMode;
use haul_core::types::{self, CanonicalType, CursorKind};

use crate::extract::{self, ExtractPlan, Runtime};
use crate::manifest::{CompiledStream, FlattenKind};

/// Records sampled per stream.
pub(crate) const SAMPLE_ROWS: usize = 200;

pub(crate) async fn discover(rt: Arc<Runtime>, now: DateTime<Utc>) -> Result<Catalog> {
    let mut catalog = Catalog::default();
    let streams: Vec<CompiledStream> = rt.connector.enabled_streams().cloned().collect();
    for stream in &streams {
        let plan = ExtractPlan {
            stream: stream.name.clone(),
            children: stream.flatten.iter().map(|f| f.table.clone()).collect(),
            cursor: None,
            row_limit: Some(SAMPLE_ROWS),
            max_pages: Some(1),
            parent_limit: Some(1),
            batch_rows: SAMPLE_ROWS,
            now,
            seeds: HashMap::new(),
        };
        let mut sampled: HashMap<String, Vec<Column>> = HashMap::new();
        let mut batches = extract::spawn(rt.clone(), plan);
        while let Some(item) = batches.next().await {
            match item {
                Ok(item) => {
                    let columns = item
                        .batch
                        .schema()
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            Column::inferred(
                                f.name(),
                                types::canonical_of(f),
                                i32::try_from(i + 1).unwrap_or(i32::MAX),
                            )
                        })
                        .collect();
                    sampled.insert(item.table, columns);
                }
                Err(e) if matches!(e.code, ErrorCode::Auth | ErrorCode::Config) => return Err(e),
                Err(e) => {
                    catalog.warnings.push(format!(
                        "stream {} could not be sampled, so its columns will be learned during the first run: {}",
                        stream.name, e.message
                    ));
                    break;
                }
            }
        }
        for mut table in tables_for(stream, &mut sampled) {
            if let Some(docs) = rt.connector.docs.tables.get(&table.name) {
                docs.apply(&mut table);
            }
            catalog.tables.push(table);
        }
    }
    catalog.description = rt.connector.description.clone();
    Ok(catalog)
}

/// Root and child tables of a stream, from sampled columns plus every column
/// the manifest guarantees: keys, derived columns, the cursor.
pub(crate) fn tables_for(stream: &CompiledStream, sampled: &mut HashMap<String, Vec<Column>>) -> Vec<TableSchema> {
    let mut root = TableSchema::new("", &stream.name);
    root.late_columns = true;
    root.description = stream.description.clone();
    root.columns = sampled.remove(&stream.name).unwrap_or_default();
    root.primary_key = stream.primary_key.clone();
    for key in &stream.primary_key {
        ensure(&mut root, key, CanonicalType::String);
    }
    for (column, _) in &stream.derive {
        ensure(&mut root, column, CanonicalType::String);
    }
    if let Some(incremental) = &stream.incremental {
        let cursor = incremental.cursor();
        let assumed = if stream.timestamps.is_timestamp(cursor) {
            CanonicalType::Instant
        } else {
            CanonicalType::Long
        };
        ensure(&mut root, cursor, assumed);
        let kind = root
            .column(cursor)
            .and_then(|c| c.canonical.cursor_kind())
            .unwrap_or(CursorKind::Timestamp);
        root.cursor_candidates.push(CursorCandidate {
            column: cursor.to_string(),
            kind,
            indexed: true,
        });
        root.hints.cursor = Some(cursor.to_string());
    }
    root.hints.write = Some(stream.write.unwrap_or(if stream.incremental.is_some() {
        WriteMode::Merge
    } else {
        WriteMode::Replace
    }));
    root.hints.full_refresh_every_seconds = stream.full_refresh_every.map(|d| d.as_secs());

    // A child's parent-key columns share the parent key's types, so joins
    // between them never compare a number with text.
    let parent_key_types: Vec<CanonicalType> = stream
        .primary_key
        .iter()
        .map(|k| {
            root.column(k)
                .map(|c| c.canonical.clone())
                .unwrap_or(CanonicalType::String)
        })
        .collect();

    let mut tables = vec![root];
    for rule in &stream.flatten {
        let mut child = TableSchema::new("", &rule.table);
        child.late_columns = true;
        child.columns = sampled.remove(&rule.table).unwrap_or_default();
        for (key, canonical) in rule.parent_key.iter().zip(parent_key_types.iter()) {
            match child.columns.iter_mut().find(|c| &c.name == key) {
                Some(column) => column.canonical = column.canonical.widen(canonical),
                None => ensure(&mut child, key, canonical.clone()),
            }
        }
        match rule.kind {
            FlattenKind::Map => ensure(&mut child, &rule.key_column, CanonicalType::String),
            FlattenKind::Array => {
                if let Some(index) = &rule.index_column {
                    ensure(&mut child, index, CanonicalType::Long);
                }
            }
        }
        for key in &rule.primary_key {
            ensure(&mut child, key, CanonicalType::String);
        }
        child.primary_key = rule.primary_key.clone();
        child.child_of = Some(ChildOf {
            table: stream.name.clone(),
            parent_keys: rule.parent_key.clone(),
        });
        tables.push(child);
    }
    tables
}

fn ensure(table: &mut TableSchema, name: &str, canonical: CanonicalType) {
    if table.column(name).is_none() {
        let position = i32::try_from(table.columns.len() + 1).unwrap_or(i32::MAX);
        table.columns.push(Column::inferred(name, canonical, position));
    }
}
