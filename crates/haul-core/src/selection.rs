//! Which columns of a table land, and which land hashed. A stream says it in
//! haul.yaml with `select`, `exclude` and `hash`, so leaving a column at the
//! source or hiding its values needs no view written at the source.
//!
//! The selection is applied twice, the same way for every source. At plan
//! time it takes the columns out of the table a source is asked to read, so a
//! database never sends them. At run time it is applied to every batch, which
//! covers sources that read whole records (an API, a file) and columns a
//! source reveals mid-run.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringBuilder};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{HaulError, Result};
use crate::schema::TableSchema;
use crate::suggest;
use crate::types::{self, CanonicalType};

/// The columns of a table that land, and those whose values land as a hash.
/// Empty lands every column as the source holds it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSelection {
    /// The only columns that land, by source name. `None` lands every column
    /// `exclude` does not name, including ones the source adds later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    select: Option<Vec<String>>,
    /// Columns that never land, by source name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    exclude: Vec<String>,
    /// Columns that land as a salted SHA-256 of their value, by source name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    hash: Vec<String>,
}

impl ColumnSelection {
    /// A selection from a stream's `select`, `exclude` and `hash`. Fails when
    /// they contradict each other, before any source is asked for its columns.
    pub fn new(select: Option<Vec<String>>, exclude: Vec<String>, hash: Vec<String>) -> Result<Self> {
        if let Some(select) = &select {
            if !exclude.is_empty() {
                return Err(HaulError::config("`select` and `exclude` are both set").with_fix(
                    "Use one: `select` lists the only columns that land, `exclude` lists the ones that do not.",
                ));
            }
            if select.is_empty() {
                return Err(HaulError::config("`select` is empty, so no column would land")
                    .with_fix("List the columns to land, or set `enabled: false` to skip the table."));
            }
            if let Some(column) = hash.iter().find(|h| !select.contains(h)) {
                return Err(
                    HaulError::config(format!("`hash` names {column:?}, which `select` leaves out"))
                        .with_fix(format!("Add {column:?} to `select`, or drop it from `hash`.")),
                );
            }
        }
        if let Some(column) = hash.iter().find(|h| exclude.contains(h)) {
            return Err(HaulError::config(format!("{column:?} is in both `hash` and `exclude`"))
                .with_fix("Keep it in one: `hash` lands a hash of the value, `exclude` lands nothing."));
        }
        Ok(Self { select, exclude, hash })
    }

    /// Whether every column lands as the source holds it.
    pub fn is_empty(&self) -> bool {
        self.select.is_none() && self.exclude.is_empty() && self.hash.is_empty()
    }

    /// Whether any column lands hashed, which needs the pipeline's salt.
    pub fn hashes_any(&self) -> bool {
        !self.hash.is_empty()
    }

    /// Whether a source column lands.
    pub fn keeps(&self, column: &str) -> bool {
        match &self.select {
            Some(select) => select.iter().any(|c| c == column),
            None => !self.exclude.iter().any(|c| c == column),
        }
    }

    /// Whether a source column lands as a hash of its value.
    pub fn hashes(&self, column: &str) -> bool {
        self.hash.iter().any(|c| c == column)
    }

    /// Takes the columns that do not land out of a discovered table, with
    /// everything that depends on them: a dropped or hashed column can no
    /// longer drive an incremental read. Hashed columns keep their source
    /// type here, because the source still reads the value; the destination
    /// table is where they become text.
    ///
    /// `exact` says the stream entry names this one table. A name the table
    /// lacks is then a typo, and a typo in `exclude` would land the column, so
    /// it fails. Two cases may name a column the table does not list: an
    /// entry that matches several tables by a glob, where only some have it,
    /// and a table whose reads can carry columns discovery did not see.
    /// `select` needs its columns wherever the column list is complete.
    pub fn apply(&self, table: &mut TableSchema, exact: bool) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let complete = !table.late_columns;
        let required: Vec<(&str, &String)> = self
            .select
            .iter()
            .flatten()
            .map(|c| ("select", c))
            .chain(
                self.exclude
                    .iter()
                    .map(|c| ("exclude", c))
                    .chain(self.hash.iter().map(|c| ("hash", c)))
                    .filter(|_| exact),
            )
            .filter(|_| complete)
            .collect();
        for (setting, column) in required {
            if table.column(column).is_none() {
                let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
                // Names are matched as the source spells them, so the same
                // name in another case is the likeliest mistake.
                let near = names
                    .iter()
                    .copied()
                    .find(|name| name.eq_ignore_ascii_case(column))
                    .or_else(|| suggest::closest(column, names.iter().copied()));
                let mut fix = match near {
                    Some(near) => format!("Did you mean `{near}`? Columns: {}.", names.join(", ")),
                    None => format!("Columns: {}.", names.join(", ")),
                };
                if !exact {
                    fix.push_str(&format!(
                        " The entry matches several tables and `select` needs its columns in each: give {} an entry of its own above it, or use `exclude`.",
                        table.qualified_name()
                    ));
                }
                return Err(HaulError::validation(format!(
                    "`{setting}` names column {column:?}, which {} does not have",
                    table.qualified_name()
                ))
                .with_fix(fix));
            }
        }

        let parent_keys = table.child_of.as_ref().map(|c| c.parent_keys.as_slice()).unwrap_or(&[]);
        if let Some(key) = table.primary_key.iter().chain(parent_keys).find(|key| !self.keeps(key)) {
            return Err(HaulError::validation(format!(
                "key column {key:?} of {} would not land, so its rows could not be told apart",
                table.qualified_name()
            ))
            .with_fix(format!(
                "Keep {key:?}, or list it under `hash` to land a hash of it instead."
            )));
        }

        table.columns.retain(|c| self.keeps(&c.name));
        table.late_column_docs.retain(|name, _| self.keeps(name));
        table
            .cursor_candidates
            .retain(|c| self.keeps(&c.column) && !self.hashes(&c.column));
        if table
            .hints
            .cursor
            .as_deref()
            .is_some_and(|c| !self.keeps(c) || self.hashes(c))
        {
            table.hints.cursor = None;
        }
        Ok(())
    }

    /// A batch with only the columns that land, hashed columns replaced by
    /// their hash, in the batch's own order. Source names throughout: this
    /// runs before columns are renamed for the destination.
    pub fn project(&self, batch: &RecordBatch, salt: &[u8]) -> Result<RecordBatch> {
        if self.is_empty() {
            return Ok(batch.clone());
        }
        let schema = batch.schema();
        let mut fields: Vec<Field> = Vec::with_capacity(schema.fields().len());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            if !self.keeps(field.name()) {
                continue;
            }
            if self.hashes(field.name()) {
                fields.push(types::field(field.name(), &CanonicalType::String, field.is_nullable()));
                columns.push(hash_values(column, salt)?);
            } else {
                fields.push(field.as_ref().clone());
                columns.push(column.clone());
            }
        }
        // A batch that keeps no column still has its rows.
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &options,
        )?)
    }
}

/// The SHA-256 of the salt and each value's text, as hex; null stays null.
/// The text is the one the surrogate row id reads, so a value hashes the same
/// from any source that types it the same way.
fn hash_values(column: &ArrayRef, salt: &[u8]) -> Result<ArrayRef> {
    let options = FormatOptions::default();
    let formatter = ArrayFormatter::try_new(column.as_ref(), &options)?;
    let mut hashed = StringBuilder::with_capacity(column.len(), column.len() * 64);
    for row in 0..column.len() {
        if column.is_null(row) {
            hashed.append_null();
            continue;
        }
        let mut hasher = Sha256::new();
        hasher.update(salt);
        hasher.update([0x1f]);
        hasher.update(formatter.value(row).to_string().as_bytes());
        hashed.append_value(hex::encode(hasher.finalize()));
    }
    Ok(Arc::new(hashed.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ChildOf, Column, CursorCandidate};
    use crate::types::CursorKind;
    use arrow::array::{AsArray, Int64Array, StringArray};
    use arrow::datatypes::DataType;

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    fn users() -> TableSchema {
        let mut table = TableSchema::new("public", "users");
        table.columns = vec![
            Column::inferred("id", CanonicalType::Long, 1),
            Column::inferred("email", CanonicalType::String, 2),
            Column::inferred("password_hash", CanonicalType::String, 3),
            Column::inferred("updated_at", CanonicalType::LocalDateTime, 4),
        ];
        table.primary_key = names(&["id"]);
        table.cursor_candidates = vec![
            CursorCandidate {
                column: "updated_at".into(),
                kind: CursorKind::Timestamp,
                indexed: true,
            },
            CursorCandidate {
                column: "id".into(),
                kind: CursorKind::Integer,
                indexed: true,
            },
        ];
        table
    }

    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "email",
                Arc::new(StringArray::from(vec![Some("a@example.com"), None])) as ArrayRef,
            ),
            ("password_hash", Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef),
        ])
        .unwrap()
    }

    fn columns(table: &TableSchema) -> Vec<&str> {
        table.columns.iter().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn settings_that_contradict_each_other_are_refused() {
        let both = ColumnSelection::new(Some(names(&["id"])), names(&["email"]), vec![]).unwrap_err();
        assert!(both.message.contains("both set"));
        assert!(ColumnSelection::new(Some(vec![]), vec![], vec![]).is_err());
        let hashed_and_gone = ColumnSelection::new(None, names(&["email"]), names(&["email"])).unwrap_err();
        assert!(hashed_and_gone.message.contains("both `hash` and `exclude`"));
        let hashed_not_selected = ColumnSelection::new(Some(names(&["id"])), vec![], names(&["email"])).unwrap_err();
        assert!(hashed_not_selected.message.contains("leaves out"));
        assert!(ColumnSelection::default().is_empty());
    }

    #[test]
    fn exclude_takes_columns_out_and_keeps_later_ones() {
        let selection = ColumnSelection::new(None, names(&["password_hash"]), vec![]).unwrap();
        let mut table = users();
        selection.apply(&mut table, true).unwrap();
        assert_eq!(columns(&table), vec!["id", "email", "updated_at"]);
        assert!(selection.keeps("added_next_month"));
    }

    #[test]
    fn select_lands_only_what_it_lists() {
        let selection = ColumnSelection::new(Some(names(&["id", "updated_at"])), vec![], vec![]).unwrap();
        let mut table = users();
        table
            .late_column_docs
            .insert("phone".into(), crate::metadata::ColumnMeta::default());
        selection.apply(&mut table, true).unwrap();
        assert_eq!(columns(&table), vec!["id", "updated_at"]);
        assert!(table.late_column_docs.is_empty());
        assert!(!selection.keeps("added_next_month"));
    }

    #[test]
    fn a_name_the_table_lacks_fails_unless_a_glob_matched_the_table() {
        let selection = ColumnSelection::new(None, names(&["pasword_hash"]), vec![]).unwrap();
        let error = selection.apply(&mut users(), true).unwrap_err();
        assert_eq!(error.code, crate::ErrorCode::Validation);
        assert!(error.fix.unwrap().contains("Did you mean `password_hash`?"));
        let wrong_case = ColumnSelection::new(None, names(&["Email"]), vec![]).unwrap();
        let error = wrong_case.apply(&mut users(), true).unwrap_err();
        assert!(
            error.fix.unwrap().contains("Did you mean `email`?"),
            "names match as the source spells them"
        );

        let mut table = users();
        selection.apply(&mut table, false).unwrap();
        assert_eq!(
            table.columns.len(),
            4,
            "a glob entry may name a column only some tables have"
        );

        let select = ColumnSelection::new(Some(names(&["id", "nope"])), vec![], vec![]).unwrap();
        let under_glob = select.apply(&mut users(), false).unwrap_err();
        assert!(
            under_glob
                .fix
                .unwrap()
                .contains("give public.users an entry of its own"),
            "select needs its columns in every table a glob matches"
        );

        // An API can send a field no sampled record had, so naming one it has
        // not shown yet is how it is kept out when it arrives.
        let mut api = users();
        api.late_columns = true;
        selection.apply(&mut api, true).unwrap();
        select.apply(&mut api, true).unwrap();
        assert_eq!(columns(&api), vec!["id"]);
    }

    #[test]
    fn a_key_cannot_be_left_out_but_can_be_hashed() {
        let without_key = ColumnSelection::new(None, names(&["id"]), vec![]).unwrap();
        let error = without_key.apply(&mut users(), true).unwrap_err();
        assert!(error.message.contains("key column \"id\""));

        let hashed_key = ColumnSelection::new(None, vec![], names(&["id"])).unwrap();
        let mut table = users();
        hashed_key.apply(&mut table, true).unwrap();
        assert_eq!(table.column("id").unwrap().canonical, CanonicalType::Long);

        let mut child = TableSchema::new("", "user_emails");
        child.columns = vec![
            Column::inferred("id", CanonicalType::String, 1),
            Column::inferred("user_id", CanonicalType::String, 2),
        ];
        child.child_of = Some(ChildOf {
            table: "users".into(),
            parent_keys: names(&["user_id"]),
        });
        let without_parent = ColumnSelection::new(None, names(&["user_id"]), vec![]).unwrap();
        assert!(without_parent.apply(&mut child, true).is_err());
    }

    #[test]
    fn a_dropped_or_hashed_column_no_longer_drives_incremental_reads() {
        let selection = ColumnSelection::new(None, names(&["updated_at"]), names(&["id"])).unwrap();
        let mut table = users();
        table.hints.cursor = Some("updated_at".into());
        selection.apply(&mut table, true).unwrap();
        assert!(table.cursor_candidates.is_empty());
        assert_eq!(table.hints.cursor, None);
    }

    #[test]
    fn project_drops_and_hashes_values_in_every_batch() {
        let selection = ColumnSelection::new(None, names(&["password_hash"]), names(&["email"])).unwrap();
        let projected = selection.project(&batch(), b"salt").unwrap();
        let schema = projected.schema();
        let fields: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(fields, vec!["id", "email"]);
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        let email = projected.column(1).as_string::<i32>();
        assert_eq!(email.value(0).len(), 64);
        assert_ne!(email.value(0), "a@example.com");
        assert!(email.is_null(1), "null stays null");

        let again = selection.project(&batch(), b"salt").unwrap();
        assert_eq!(again.column(1).as_string::<i32>().value(0), email.value(0));
        let other_salt = selection.project(&batch(), b"pepper").unwrap();
        assert_ne!(other_salt.column(1).as_string::<i32>().value(0), email.value(0));
    }

    #[test]
    fn project_keeps_the_rows_of_a_batch_that_keeps_no_column() {
        let selection = ColumnSelection::new(Some(names(&["updated_at"])), vec![], vec![]).unwrap();
        let projected = selection.project(&batch(), b"").unwrap();
        assert_eq!(projected.num_columns(), 0);
        assert_eq!(projected.num_rows(), 2);
    }
}
