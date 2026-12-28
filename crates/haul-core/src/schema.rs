//! What discovery returns: tables, columns, keys and cursor candidates, in
//! source terms. Naming and system columns are applied later, at plan time.

use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use globset::Glob;
use serde::{Deserialize, Serialize};

use crate::error::{HaulError, Result};
use crate::metadata::ColumnMeta;
use crate::sync::WriteMode;
use crate::types::{self, CanonicalType, CursorKind};
use indexmap::IndexMap;

/// One source column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Column {
    /// Name as the source spells it.
    pub name: String,
    /// The type as the source names it, for humans and for the extractor.
    pub source_type: String,
    /// The type the column travels and lands as.
    pub canonical: CanonicalType,
    /// Whether the source allows nulls. Inferred columns always do.
    pub nullable: bool,
    /// 1-based ordinal in the source table.
    pub position: i32,
    /// What the column means, from the source's docs or haul.yaml.
    #[serde(default, skip_serializing_if = "ColumnMeta::is_empty")]
    pub meta: ColumnMeta,
}

impl Column {
    /// A nullable column whose source type is its canonical name. The usual
    /// shape for columns inferred from API responses.
    pub fn inferred(name: &str, canonical: CanonicalType, position: i32) -> Self {
        Self {
            name: name.to_string(),
            source_type: canonical.name().to_string(),
            canonical,
            nullable: true,
            position,
            meta: ColumnMeta::default(),
        }
    }
}

/// A column that could drive an incremental sync.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CursorCandidate {
    /// Source column name.
    pub column: String,
    /// What kind of values the cursor compares.
    pub kind: CursorKind,
    /// True when the column leads an index, so cursor scans are cheap.
    pub indexed: bool,
}

/// How the source stores a table, which decides how it can be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    /// A plain table. Full reads can be split into block ranges.
    #[default]
    Table,
    /// A partitioned parent. Reads go through the parent; block-range
    /// partitioning is not available.
    Partitioned,
    /// A view or materialized view, read with a single scan and no primary key.
    View,
}

/// What a source knows about how a table should sync. Config always wins over
/// hints; hints win over the generic auto rules.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SyncHints {
    /// Cursor column the source was designed around, for example the field a
    /// REST connector filters or orders by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Write mode the source recommends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<WriteMode>,
    /// Re-read the whole table this often, to catch deletes a cursor misses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_refresh_every_seconds: Option<u64>,
}

impl SyncHints {
    /// Whether the source gave no hints, so output can leave them out.
    pub fn is_empty(&self) -> bool {
        self == &SyncHints::default()
    }
}

/// Marks a table that is filled from the same read as another table, for
/// example an array flattened out of each API record. Child tables are never
/// read on their own; they follow their root table's sync and write mode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChildOf {
    /// Qualified source name of the root table.
    pub table: String,
    /// Child columns that hold the root's primary key, in key order.
    pub parent_keys: Vec<String>,
}

/// One discovered table, in source naming.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableSchema {
    /// Source namespace, for example the Postgres schema. Empty for sources
    /// without namespaces, such as REST connectors.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    /// Table name as the source spells it.
    pub name: String,
    /// What the table holds, from the source's docs or haul.yaml.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Table, partitioned parent or view.
    #[serde(default)]
    pub kind: TableKind,
    /// Columns in source order.
    pub columns: Vec<Column>,
    /// Ordered primary key columns. Empty when the table has none.
    #[serde(default)]
    pub primary_key: Vec<String>,
    /// Approximate row count from source statistics, when the source keeps any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<i64>,
    /// Whether the source can list the key of every row the table has, as of
    /// the moment it reads new ones (`Source::read_with_keys`).
    #[serde(skip)]
    pub lists_keys: bool,
    /// Bytes of the main data fork, used to size partitions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_bytes: Option<i64>,
    /// Columns that could drive an incremental sync; auto mode chooses among them.
    #[serde(default)]
    pub cursor_candidates: Vec<CursorCandidate>,
    /// What the source suggests about cursor, write mode and refresh cadence.
    #[serde(default, skip_serializing_if = "SyncHints::is_empty")]
    pub hints: SyncHints,
    /// Set when the table is filled from another table's read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_of: Option<ChildOf>,
    /// Docs for columns discovery has not seen yet, such as API fields that
    /// were empty in every sampled record. They apply when the column lands.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub late_column_docs: IndexMap<String, ColumnMeta>,
    /// Whether a read can carry columns discovery did not list, as an API
    /// does when a field was empty in every sampled record. A database's
    /// catalog is complete, so there a column a stream names and the table
    /// lacks is a mistake.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub late_columns: bool,
}

impl TableSchema {
    /// An empty table to fill in. Most sources build tables this way.
    pub fn new(namespace: &str, name: &str) -> Self {
        Self {
            namespace: namespace.to_string(),
            name: name.to_string(),
            description: None,
            kind: TableKind::Table,
            columns: Vec::new(),
            primary_key: Vec::new(),
            estimated_rows: None,
            lists_keys: false,
            estimated_bytes: None,
            cursor_candidates: Vec::new(),
            hints: SyncHints::default(),
            child_of: None,
            late_column_docs: IndexMap::new(),
            late_columns: false,
        }
    }

    /// `namespace.name`, or `name` when the source has no namespaces. This is
    /// the key used in config patterns and state.
    pub fn qualified_name(&self) -> String {
        if self.namespace.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.namespace, self.name)
        }
    }

    /// A column by source name.
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Whether rows have a key of their own. Without one the surrogate id is the key.
    pub fn has_primary_key(&self) -> bool {
        !self.primary_key.is_empty()
    }

    /// Whether the table is filled from another table's read rather than read on its own.
    pub fn is_child(&self) -> bool {
        self.child_of.is_some()
    }

    /// The cursor candidate for a column, when the column is one.
    pub fn cursor_candidate(&self, column: &str) -> Option<&CursorCandidate> {
        self.cursor_candidates.iter().find(|c| c.column == column)
    }

    /// Arrow schema of the source columns only, in source names, with
    /// canonical types in field metadata.
    pub fn arrow_schema(&self) -> SchemaRef {
        let fields: Vec<_> = self
            .columns
            .iter()
            .map(|c| types::field(&c.name, &c.canonical, c.nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }
}

/// Everything discovery found in one source.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Catalog {
    /// What the source is, when it says: a database comment, a connector's
    /// description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Root and child tables, in discovery order.
    pub tables: Vec<TableSchema>,
    /// Problems that did not stop discovery, such as a stream that could not be
    /// sampled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

impl Catalog {
    /// A table by source namespace and name.
    pub fn find(&self, namespace: &str, name: &str) -> Option<&TableSchema> {
        self.tables.iter().find(|t| t.namespace == namespace && t.name == name)
    }

    /// A table by qualified name, the form config patterns and state use.
    pub fn find_qualified(&self, qualified: &str) -> Option<&TableSchema> {
        self.tables.iter().find(|t| t.qualified_name() == qualified)
    }

    /// Tables that are read on their own, as opposed to child tables.
    pub fn roots(&self) -> impl Iterator<Item = &TableSchema> {
        self.tables.iter().filter(|t| !t.is_child())
    }

    /// Child tables filled from the same read as `root`, in catalog order.
    pub fn children_of(&self, root: &str) -> Vec<&TableSchema> {
        self.tables
            .iter()
            .filter(|t| t.child_of.as_ref().is_some_and(|c| c.table == root))
            .collect()
    }

    /// Root tables whose qualified name matches an exact name or a glob such
    /// as `public.*`, `*.events_*` or `users`.
    pub fn matching(&self, pattern: &str) -> Result<Vec<&TableSchema>> {
        let matcher = compile(pattern)?;
        Ok(self.roots().filter(|t| matcher.is_match(t.qualified_name())).collect())
    }

    /// Whether any table, root or child, matches the pattern.
    pub fn pattern_matches(pattern: &str, qualified: &str) -> Result<bool> {
        Ok(compile(pattern)?.is_match(qualified))
    }
}

fn compile(pattern: &str) -> Result<globset::GlobMatcher> {
    Glob::new(pattern).map(|g| g.compile_matcher()).map_err(|e| {
        HaulError::validation(format!("invalid stream pattern {pattern:?}: {e}"))
            .with_fix("Use `schema.table`, `table`, or a glob like `public.*`.")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs_match_qualified_root_names() {
        let mut child = TableSchema::new("public", "requests_tags");
        child.child_of = Some(ChildOf {
            table: "public.requests".into(),
            parent_keys: vec!["request_id".into()],
        });
        let catalog = Catalog {
            description: None,
            tables: vec![
                TableSchema::new("public", "requests"),
                TableSchema::new("public", "users"),
                TableSchema::new("audit", "requests"),
                child,
            ],
            warnings: vec![],
        };
        assert_eq!(catalog.matching("public.*").unwrap().len(), 2, "children are not roots");
        assert_eq!(catalog.matching("*.requests").unwrap().len(), 2);
        assert_eq!(catalog.matching("public.users").unwrap().len(), 1);
        assert_eq!(catalog.children_of("public.requests").len(), 1);
        assert!(catalog.matching("[").is_err());
    }

    #[test]
    fn tables_without_namespace_use_the_bare_name() {
        assert_eq!(TableSchema::new("", "users").qualified_name(), "users");
        assert_eq!(TableSchema::new("public", "users").qualified_name(), "public.users");
    }

    #[test]
    fn arrow_schema_keeps_canonical_metadata() {
        let mut t = TableSchema::new("", "events");
        t.columns.push(Column::inferred("payload", CanonicalType::Json, 1));
        let schema = t.arrow_schema();
        assert_eq!(types::canonical_of(schema.field(0)), CanonicalType::Json);
    }
}
