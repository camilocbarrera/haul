//! `haul diff`: what a change does to the data, before it ships.

use std::path::Path;

use haul_core::diff::RowDiff;
use haul_core::error::{ErrorCode, HaulError, Result, exit};
use haul_engine::diff::{self, Compared, DiffOptions, DiffReport, DiffStatus};

use super::context::{load_context, open};
use crate::output::{Output, table};
use crate::{ContextTarget, Selection};

pub(crate) fn diff(
    output: &Output,
    config_path: &Path,
    target: &ContextTarget,
    tables: &[String],
    selection: &Selection,
    options: &DiffOptions,
) -> Result<u8> {
    let opened = open(config_path, target)?;
    let comparer = opened
        .source
        .comparer()
        .ok_or_else(|| HaulError::unsupported("this warehouse cannot compare rows"))?;
    // A warehouse haul never wrote has no catalog, and its tables compare all
    // the same.
    let context = match load_context(&opened) {
        Ok(context) => Some(context),
        Err(error) if error.code == ErrorCode::Discovery => None,
        Err(error) => return Err(error),
    };
    let report = if let [before, after] = tables {
        tokio::task::block_in_place(|| diff::tables(before, after, context.as_ref(), comparer, options))?
    } else {
        let config = opened
            .config
            .as_ref()
            .ok_or_else(|| HaulError::config(format!("no haul.yaml at {}", config_path.display())))?;
        let (set, tests) = super::tests::defined(config)?;
        let set = set.ok_or_else(|| {
            HaulError::config("haul.yaml has no `models:` section, so there are no models to compare")
                .with_fix("Name two tables instead: `haul diff <before> <after>`.")
        })?;
        let chosen = set.select(&selection.select, &selection.exclude)?;
        tokio::task::block_in_place(|| diff::models(&set, &chosen, &tests, context.as_ref(), comparer, options))?
    };
    output.emit(&report, || render(&report));
    Ok(exit::status(report.ok))
}

fn render(report: &DiffReport) -> String {
    if report.diffs.is_empty() {
        return "no models to compare".into();
    }
    let rows: Vec<Vec<String>> = report
        .diffs
        .iter()
        .map(|d| {
            let count = |value: fn(&RowDiff) -> Option<u64>| {
                d.rows
                    .as_ref()
                    .and_then(value)
                    .map_or_else(|| "-".into(), |n| n.to_string())
            };
            vec![
                d.before.clone(),
                d.status.to_string(),
                d.rows.as_ref().map_or_else(|| "-".into(), rows_of),
                count(|r| Some(r.added)),
                count(|r| Some(r.removed)),
                count(|r| r.changed),
            ]
        })
        .collect();
    let mut text = table(&["table", "status", "rows", "added", "removed", "changed"], &rows);
    for compared in &report.diffs {
        text.push_str(&details(compared));
    }
    // One query is an answer; several bury it.
    let queries: Vec<&str> = report
        .diffs
        .iter()
        .filter_map(|d| d.rows.as_ref()?.sql.as_deref())
        .collect();
    match queries.as_slice() {
        [] => {}
        [sql] if report.diffs.len() == 1 => text.push_str(&format!("\n\nto see the rows:\n{sql}")),
        _ => text.push_str("\n\n`haul diff -s <model>` prints the query that returns the rows that differ"),
    }
    text
}

fn rows_of(rows: &RowDiff) -> String {
    if rows.rows_before == rows.rows_after {
        rows.rows_after.to_string()
    } else {
        format!("{} -> {}", rows.rows_before, rows.rows_after)
    }
}

/// What differs in one of them, and how to see the rows.
fn details(compared: &Compared) -> String {
    let mut text = String::new();
    if let Some(error) = &compared.error {
        text.push_str(&format!(
            "\n\n{} could not be compared: {}",
            compared.before, error.message
        ));
        if let Some(fix) = &error.fix {
            text.push_str(&format!("\n  fix: {fix}"));
        }
    }
    let Some(rows) = &compared.rows else { return text };
    if compared.status == DiffStatus::Same && rows.warnings.is_empty() {
        return text;
    }
    let mut lines: Vec<String> = Vec::new();
    if !rows.key.is_empty() {
        lines.push(format!("rows matched by {}", rows.key.join(", ")));
    }
    for column in &rows.columns {
        let changed = match column.rows_changed {
            Some(1) => ", 1 row changed".to_string(),
            Some(n) if n > 0 => format!(", {n} rows changed"),
            _ => String::new(),
        };
        lines.push(match (&column.before, &column.after) {
            (None, Some(ty)) => format!("+ {} {ty}", column.name),
            (Some(ty), None) => format!("- {} {ty}", column.name),
            (Some(before), Some(after)) if before != after => format!("~ {} {before} -> {after}{changed}", column.name),
            _ => format!("~ {}{changed}", column.name),
        });
    }
    for (deleted, side) in [
        (rows.deleted_before, &compared.before),
        (rows.deleted_after, &compared.after),
    ] {
        if deleted > 0 {
            lines.push(format!(
                "{side} also holds rows deleted at the source, left out: {deleted}"
            ));
        }
    }
    lines.extend(rows.warnings.iter().map(|w| format!("note: {w}")));
    if !lines.is_empty() {
        text.push_str(&format!(
            "\n\n{} and {}\n  {}",
            compared.before,
            compared.after,
            lines.join("\n  ")
        ));
    }
    text
}
