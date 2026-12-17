//! What tables and columns mean. Descriptions come from the source's own
//! documentation (Postgres comments, connector docs imported from OpenAPI
//! specs) or from haul.yaml. Semantics are a small, closed set that tools and
//! agents can act on, such as masking personal data in previews or joining on
//! a column's reference.

use std::path::Path;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::error::{HaulError, Result};
use crate::schema::{Catalog, TableSchema};
use crate::suggest;

/// Personal data a column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pii {
    /// An email address.
    Email,
    /// A phone number.
    Phone,
    /// A person's name.
    Name,
    /// A postal address.
    Address,
    /// An IP address.
    IpAddress,
    /// Personal data of another kind.
    Other,
}

/// What a number counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    /// Money, in hundredths of the currency unit.
    Cents,
    /// Time, in milliseconds.
    Milliseconds,
    /// Time, in seconds.
    Seconds,
    /// Size, in bytes.
    Bytes,
    /// A percentage.
    Percent,
}

/// The shape of a text value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// An email address. Implies `pii: email`.
    Email,
    /// A URI or URL.
    Uri,
    /// A UUID.
    Uuid,
    /// A date and time, OpenAPI's `date-time`.
    DateTime,
    /// A calendar date, OpenAPI's `date`.
    Date,
    /// An IPv4 address. Implies `pii: ip_address`.
    Ipv4,
    /// An IPv6 address. Implies `pii: ip_address`.
    Ipv6,
    /// A phone number. Implies `pii: phone`.
    Phone,
}

impl Format {
    /// The format an OpenAPI or JSON Schema `format` names, when haul knows it.
    pub fn from_openapi(format: &str) -> Option<Format> {
        Some(match format {
            "email" | "idn-email" => Format::Email,
            "uri" | "url" | "iri" => Format::Uri,
            "uuid" => Format::Uuid,
            "date-time" => Format::DateTime,
            "date" => Format::Date,
            "ipv4" => Format::Ipv4,
            "ipv6" => Format::Ipv6,
            "phone" => Format::Phone,
            _ => return None,
        })
    }
}

/// What one column means.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnMeta {
    /// What the column holds, in prose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Personal data, when set explicitly. [`ColumnMeta::effective_pii`] also reads `format`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pii: Option<Pii>,
    /// What a number in the column counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<Unit>,
    /// The shape of a text value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<Format>,
    /// Every value the column can take, when the source declares them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    /// The column this one points to: `schema.table.column` in source names
    /// for databases, `table.column` for APIs. Destination names once planned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<String>,
}

/// Enum values longer than this stay out of warehouse comments.
const MAX_VALUES_IN_COMMENT: usize = 8;

impl ColumnMeta {
    /// Whether nothing is known about the column, so output can leave it out.
    pub fn is_empty(&self) -> bool {
        self == &ColumnMeta::default()
    }

    /// `self` with every field `over` sets taking its place.
    pub fn overlay(mut self, over: &ColumnMeta) -> ColumnMeta {
        if over.description.is_some() {
            self.description = over.description.clone();
        }
        if over.pii.is_some() {
            self.pii = over.pii;
        }
        if over.unit.is_some() {
            self.unit = over.unit;
        }
        if over.format.is_some() {
            self.format = over.format;
        }
        if !over.values.is_empty() {
            self.values = over.values.clone();
        }
        if over.references.is_some() {
            self.references = over.references.clone();
        }
        self
    }

    /// Personal data the column holds: set explicitly, or implied by an email,
    /// phone or IP address format.
    pub fn effective_pii(&self) -> Option<Pii> {
        self.pii.or(match self.format {
            Some(Format::Email) => Some(Pii::Email),
            Some(Format::Phone) => Some(Pii::Phone),
            Some(Format::Ipv4 | Format::Ipv6) => Some(Pii::IpAddress),
            _ => None,
        })
    }

    /// Text for a warehouse comment: the description, then the semantics a
    /// person reading the column in a SQL tool should not miss.
    pub fn comment(&self) -> Option<String> {
        let mut notes = Vec::new();
        if let Some(pii) = self.effective_pii() {
            notes.push(format!("pii: {}", label(pii)));
        }
        if let Some(unit) = self.unit {
            notes.push(format!("unit: {}", label(unit)));
        }
        if let Some(references) = &self.references {
            notes.push(format!("references {references}"));
        }
        if !self.values.is_empty() && self.values.len() <= MAX_VALUES_IN_COMMENT {
            notes.push(format!("one of {}", self.values.join(", ")));
        }
        let description = self.description.as_deref().map(str::trim).filter(|d| !d.is_empty());
        match (description, notes.is_empty()) {
            (None, true) => None,
            (Some(d), true) => Some(d.to_string()),
            (None, false) => Some(format!("[{}]", notes.join("; "))),
            (Some(d), false) => Some(format!("{d} [{}]", notes.join("; "))),
        }
    }
}

/// The snake_case name serde gives a unit-only enum variant.
fn label<T: Serialize>(value: T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

/// Documentation for one table: what it holds and what its columns mean.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableDocs {
    /// What the table holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// What columns mean, by source column name.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub columns: IndexMap<String, ColumnMeta>,
}

impl TableDocs {
    /// Whether there is nothing to lay over a table.
    pub fn is_empty(&self) -> bool {
        self.description.is_none() && self.columns.is_empty()
    }

    /// Lays these docs over a discovered table: a description replaces the
    /// table's, column docs overlay the columns they name. Docs for columns
    /// the table does not have yet are kept for when they land.
    pub fn apply(&self, table: &mut TableSchema) {
        if self.description.is_some() {
            table.description = self.description.clone();
        }
        for (name, meta) in &self.columns {
            match table.columns.iter_mut().find(|c| &c.name == name) {
                Some(column) => column.meta = std::mem::take(&mut column.meta).overlay(meta),
                None => {
                    let late = table.late_column_docs.shift_remove(name).unwrap_or_default();
                    table.late_column_docs.insert(name.clone(), late.overlay(meta));
                }
            }
        }
    }

    /// `self` with `over` laid on top, field by field.
    pub fn overlay(mut self, over: &TableDocs) -> TableDocs {
        if over.description.is_some() {
            self.description = over.description.clone();
        }
        for (name, meta) in &over.columns {
            let merged = self.columns.shift_remove(name).unwrap_or_default().overlay(meta);
            self.columns.insert(name.clone(), merged);
        }
        self
    }
}

/// What a source's tables and columns mean, kept in a file of its own so
/// haul.yaml holds what a pipeline does and not pages of descriptions. A
/// database or CSV source names the file with `docs:`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDocs {
    /// Where the docs came from, for people reading the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_from: Option<String>,
    /// Docs by table, under the name stream patterns use: `schema.table` for
    /// a database, the bare name otherwise.
    #[serde(default)]
    pub tables: IndexMap<String, TableDocs>,
}

impl SourceDocs {
    /// Reads a docs file. A missing or malformed file is an error: the
    /// source names it, so it is meant to be there.
    pub fn load(path: &Path) -> Result<SourceDocs> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            HaulError::config(format!("cannot read the docs file {}: {e}", path.display()))
                .with_fix("Create it, or remove `docs:` from the source. The path is relative to haul.yaml.")
        })?;
        crate::yaml::from_str(&text).map_err(|e| {
            HaulError::validation(format!("{} is not a valid docs file: {}", path.display(), crate::yaml::describe(&e))).with_fix(
                "It holds `tables:`, keyed by table name; each table takes `description` and `columns`, and each column description, pii, unit, format, values and references.",
            )
        })
    }

    /// Lays the docs over a discovered catalog, on top of what the source
    /// says about itself and below haul.yaml. A table the docs name that the
    /// source does not have becomes a catalog warning, since docs outlive
    /// renames.
    pub fn apply(&self, catalog: &mut Catalog) {
        for (name, docs) in &self.tables {
            match catalog.tables.iter_mut().find(|t| &t.qualified_name() == name) {
                Some(table) => docs.apply(table),
                None => {
                    let known: Vec<String> = catalog.tables.iter().map(TableSchema::qualified_name).collect();
                    let hint = match suggest::closest(name, known.iter().map(String::as_str)) {
                        Some(near) => format!(" Did you mean `{near}`?"),
                        None => String::new(),
                    };
                    catalog.warnings.push(format!(
                        "the docs file describes {name}, which the source does not have.{hint}"
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Column;
    use crate::types::CanonicalType;

    #[test]
    fn overlay_keeps_what_the_top_layer_leaves_unset() {
        let discovered = ColumnMeta {
            description: Some("From the API docs.".into()),
            format: Some(Format::Email),
            ..Default::default()
        };
        let config = ColumnMeta {
            unit: Some(Unit::Cents),
            ..Default::default()
        };
        let merged = discovered.overlay(&config);
        assert_eq!(merged.description.as_deref(), Some("From the API docs."));
        assert_eq!(merged.unit, Some(Unit::Cents));
        assert_eq!(merged.effective_pii(), Some(Pii::Email));
    }

    #[test]
    fn comments_carry_semantics_people_should_not_miss() {
        let meta = ColumnMeta {
            description: Some("Primary email address.".into()),
            format: Some(Format::Email),
            ..Default::default()
        };
        assert_eq!(meta.comment().unwrap(), "Primary email address. [pii: email]");
        let status = ColumnMeta {
            values: vec!["active".into(), "past_due".into()],
            references: Some("clerk.organizations.id".into()),
            ..Default::default()
        };
        assert_eq!(
            status.comment().unwrap(),
            "[references clerk.organizations.id; one of active, past_due]"
        );
        assert_eq!(ColumnMeta::default().comment(), None);
    }

    #[test]
    fn table_docs_apply_to_matching_columns_and_parse_from_yaml() {
        let docs: TableDocs = crate::yaml::from_str(
            "description: One row per user.\ncolumns:\n  email: { description: Primary email, format: email }\n  missing: { pii: name }\n",
        )
        .unwrap();
        let mut table = TableSchema::new("", "users");
        table.columns = vec![
            Column::inferred("id", CanonicalType::String, 1),
            Column::inferred("email", CanonicalType::String, 2),
        ];
        docs.apply(&mut table);
        assert_eq!(table.description.as_deref(), Some("One row per user."));
        assert!(table.columns[0].meta.is_empty());
        assert_eq!(table.columns[1].meta.format, Some(Format::Email));
        assert_eq!(table.late_column_docs["missing"].pii, Some(Pii::Name));
        assert!(crate::yaml::from_str::<TableDocs>("columns: { a: { colour: red } }").is_err());
    }

    #[test]
    fn source_docs_sit_above_the_source_and_warn_about_tables_it_lacks() {
        let docs: SourceDocs = crate::yaml::from_str(
            "tables:\n  public.users:\n    description: One row per user.\n    columns:\n      email: { pii: email }\n  public.usres:\n    description: A typo.\n",
        )
        .unwrap();
        let mut users = TableSchema::new("public", "users");
        users.description = Some("From the database comment.".into());
        users.columns = vec![Column::inferred("email", CanonicalType::String, 1)];
        users.columns[0].meta.description = Some("From the column comment.".into());
        let mut catalog = Catalog {
            description: None,
            tables: vec![users],
            warnings: vec![],
        };
        docs.apply(&mut catalog);
        let users = &catalog.tables[0];
        assert_eq!(users.description.as_deref(), Some("One row per user."));
        let email = &users.columns[0].meta;
        assert_eq!(email.pii, Some(Pii::Email));
        assert_eq!(email.description.as_deref(), Some("From the column comment."));
        assert_eq!(catalog.warnings.len(), 1);
        assert!(catalog.warnings[0].contains("public.usres"));
        assert!(catalog.warnings[0].contains("Did you mean `public.users`?"));
    }

    #[test]
    fn a_docs_file_that_is_missing_or_malformed_says_which_file() {
        let dir = std::env::temp_dir().join(format!("haul-docs-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let missing = SourceDocs::load(&dir.join("nope.docs.yaml")).unwrap_err();
        assert!(missing.message.contains("nope.docs.yaml"));
        let path = dir.join("bad.docs.yaml");
        std::fs::write(&path, "tables:\n  users: { colour: red }\n").unwrap();
        let malformed = SourceDocs::load(&path).unwrap_err();
        assert_eq!(malformed.code, crate::ErrorCode::Validation);
        assert!(malformed.message.contains("bad.docs.yaml"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
