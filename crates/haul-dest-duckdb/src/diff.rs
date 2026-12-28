//! The SQL that compares two sets of rows, for `haul diff`: pure functions
//! from two column lists to queries, so what is compared can be read and
//! tested without a warehouse. Values are compared as values, not as text:
//! `1` in an INTEGER and `1.00` in a DECIMAL are the same, and so are two sums
//! of a DOUBLE that differ in their last digits.

use haul_core::diff::{ColumnDiff, Comparison};
use haul_core::error::{HaulError, Result};
use haul_core::system_columns::{Preset, SystemColumns};

use crate::quote;

/// How many rows the query a person runs returns.
const SHOWN: u32 = 100;
/// Marks the side a row came from; a key may be null, so it cannot.
const PRESENT: &str = "_haul_present";

/// A column as DESCRIBE gives it: its name and its type.
pub(crate) type Column = (String, String);

/// A column both sides have, and the expressions that compare it.
struct Pair {
    name: String,
    before_type: String,
    after_type: String,
    before: String,
    after: String,
    /// True when the values differ.
    differs: String,
    approximate: bool,
}

/// The queries that compare two sets of rows.
pub(crate) struct Queries {
    before: String,
    after: String,
    pairs: Vec<Pair>,
    key: Vec<Pair>,
    /// Columns only one side has.
    one_sided: Vec<ColumnDiff>,
    /// Counts the rows deleted at the source, for a side that marks them.
    pub(crate) deleted_before: Option<String>,
    pub(crate) deleted_after: Option<String>,
}

/// Lines two sets of rows up, column by column.
pub(crate) fn queries(comparison: &Comparison<'_>, before: &[Column], after: &[Column]) -> Result<Queries> {
    let systems = [Preset::Haul, Preset::Fivetran].map(|p| SystemColumns::preset(&p));
    let ignored = |name: &str| {
        comparison.ignore.iter().any(|i| i.eq_ignore_ascii_case(name))
            || (comparison.landed && systems.iter().any(|s| s.synced == name))
    };
    for name in comparison.ignore {
        if find(before, name).is_none() && find(after, name).is_none() {
            return Err(unknown_column(name, before, after));
        }
    }
    let marks_deleted = |columns: &[Column]| {
        systems
            .iter()
            .find(|s| comparison.landed && find(columns, &s.deleted).is_some())
            .map(|s| quote(&s.deleted))
    };
    let live = |relation: &str, deleted: &Option<String>| match deleted {
        Some(column) => format!("(SELECT * FROM {relation} WHERE {column} IS NOT TRUE)"),
        None => relation.to_string(),
    };
    let count_deleted = |relation: &str, deleted: &Option<String>| {
        deleted
            .as_ref()
            .map(|c| format!("SELECT count(*) FROM {relation} WHERE {c}"))
    };
    // The mark is what leaves a deleted row out, so it has nothing left to say.
    let is_mark = |name: &str| comparison.landed && systems.iter().any(|s| s.deleted == name);

    let mut pairs = Vec::new();
    let mut key = Vec::new();
    let mut one_sided = Vec::new();
    for (name, before_type) in before.iter().filter(|(n, _)| !ignored(n) && !is_mark(n)) {
        match find(after, name) {
            Some((after_name, after_type)) => {
                let pair = pair(name, before_type, after_name, after_type);
                if comparison.key.iter().any(|k| k.eq_ignore_ascii_case(name)) {
                    key.push(pair);
                } else {
                    pairs.push(pair);
                }
            }
            None => one_sided.push(ColumnDiff {
                name: name.clone(),
                before: Some(before_type.clone()),
                after: None,
                rows_changed: None,
            }),
        }
    }
    for (name, after_type) in after.iter().filter(|(n, _)| !ignored(n) && !is_mark(n)) {
        if find(before, name).is_none() {
            one_sided.push(ColumnDiff {
                name: name.clone(),
                before: None,
                after: Some(after_type.clone()),
                rows_changed: None,
            });
        }
    }
    if let Some(missing) = comparison
        .key
        .iter()
        .find(|k| !key.iter().any(|p| p.name.eq_ignore_ascii_case(k)))
    {
        return Err(unknown_column(missing, before, after));
    }
    let (deleted_before, deleted_after) = (marks_deleted(before), marks_deleted(after));
    Ok(Queries {
        before: live(comparison.before, &deleted_before),
        after: live(comparison.after, &deleted_after),
        pairs,
        key,
        one_sided,
        deleted_before: count_deleted(comparison.before, &deleted_before),
        deleted_after: count_deleted(comparison.after, &deleted_after),
    })
}

fn find<'a>(columns: &'a [Column], name: &str) -> Option<&'a Column> {
    columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(name))
}

fn unknown_column(name: &str, before: &[Column], after: &[Column]) -> HaulError {
    let shared: Vec<&str> = before
        .iter()
        .filter(|(n, _)| find(after, n).is_some())
        .map(|(n, _)| n.as_str())
        .collect();
    let fix = match haul_core::suggest::closest(name, shared.iter().copied()) {
        Some(close) => format!("Did you mean `{close}`?"),
        None => format!("Columns both sides have: {}.", shared.join(", ")),
    };
    HaulError::validation(format!("no column `{name}` to compare by")).with_fix(fix)
}

/// Kinds of type whose values compare with each other as they are.
#[derive(PartialEq, Eq, Clone, Copy)]
enum Family {
    Number,
    Time,
    ZonedTime,
    Text,
    Other,
}

fn family(ty: &str) -> Family {
    let base = ty.split('(').next().unwrap_or(ty);
    match base {
        _ if ty.ends_with(']') => Family::Other,
        "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "HUGEINT" | "UTINYINT" | "USMALLINT" | "UINTEGER"
        | "UBIGINT" | "UHUGEINT" | "DECIMAL" | "FLOAT" | "DOUBLE" => Family::Number,
        "DATE" | "TIMESTAMP" | "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" => Family::Time,
        "TIMESTAMP WITH TIME ZONE" => Family::ZonedTime,
        "VARCHAR" | "JSON" => Family::Text,
        _ => Family::Other,
    }
}

fn pair(name: &str, before_type: &str, after_name: &str, after_type: &str) -> Pair {
    let (b, a) = (format!("b.{}", quote(name)), format!("a.{}", quote(after_name)));
    let same_type = before_type == after_type;
    let mut approximate = false;
    let (before, after) = match (family(before_type), family(after_type)) {
        (Family::Number, Family::Number)
            if [before_type, after_type]
                .iter()
                .any(|t| matches!(*t, "FLOAT" | "DOUBLE")) =>
        {
            approximate = true;
            (format!("CAST({b} AS DOUBLE)"), format!("CAST({a} AS DOUBLE)"))
        }
        _ if same_type => (b.clone(), a.clone()),
        // A time without a zone is read as UTC, which is how haul lands one.
        (Family::Time, Family::ZonedTime) => (format!("timezone('UTC', CAST({b} AS TIMESTAMP))"), a.clone()),
        (Family::ZonedTime, Family::Time) => (b.clone(), format!("timezone('UTC', CAST({a} AS TIMESTAMP))")),
        (x, y) if x == y && x != Family::Other => (b.clone(), a.clone()),
        (Family::Text, _) => (format!("TRY_CAST({b} AS {after_type})"), a.clone()),
        (_, Family::Text) => (b.clone(), format!("TRY_CAST({a} AS {before_type})")),
        _ => (format!("CAST({b} AS VARCHAR)"), format!("CAST({a} AS VARCHAR)")),
    };
    let mut differs = format!("{before} IS DISTINCT FROM {after}");
    if approximate {
        // A FLOAT carries about seven digits and a DOUBLE fifteen.
        let digits = if [before_type, after_type].contains(&"FLOAT") {
            "1e-6"
        } else {
            "1e-9"
        };
        differs = format!(
            "({differs} AND NOT coalesce(abs({before} - {after}) <= {digits} * greatest(abs({before}), abs({after})), false))"
        );
    }
    // Text that is no value of the other type would read as null, and match one.
    for (raw, compared) in [(&b, &before), (&a, &after)] {
        if compared.starts_with("TRY_CAST") {
            differs = format!("({differs} OR ({raw} IS NOT NULL AND {compared} IS NULL))");
        }
    }
    Pair {
        name: name.to_string(),
        before_type: before_type.to_string(),
        after_type: after_type.to_string(),
        before,
        after,
        differs,
        approximate,
    }
}

impl Queries {
    /// Whether rows can be told apart by a key.
    pub(crate) fn has_key(&self) -> bool {
        !self.key.is_empty()
    }

    /// The key's columns.
    pub(crate) fn key(&self) -> Vec<String> {
        self.key.iter().map(|p| p.name.clone()).collect()
    }

    /// Compares whole rows from here on, the key's columns among the others.
    pub(crate) fn forget_key(&mut self) {
        let mut pairs = std::mem::take(&mut self.key);
        pairs.append(&mut self.pairs);
        self.pairs = pairs;
    }

    /// Counts the rows of each side.
    pub(crate) fn rows(&self) -> [String; 2] {
        [&self.before, &self.after].map(|side| format!("SELECT count(*) FROM {side}"))
    }

    /// Counts, for each side, the keys more than one row has.
    pub(crate) fn repeated_keys(&self) -> [String; 2] {
        let count = |side: &str, alias: &str, keys: Vec<&str>| {
            let keys = keys.join(", ");
            format!("SELECT count(*) FROM (SELECT {keys} FROM {side} AS {alias} GROUP BY {keys} HAVING count(*) > 1)")
        };
        [
            count(&self.before, "b", self.key.iter().map(|p| p.before.as_str()).collect()),
            count(&self.after, "a", self.key.iter().map(|p| p.after.as_str()).collect()),
        ]
    }

    fn matched(&self) -> String {
        let on: Vec<String> = self
            .key
            .iter()
            .map(|p| format!("{} IS NOT DISTINCT FROM {}", p.before, p.after))
            .collect();
        format!(
            "(SELECT *, true AS {PRESENT} FROM {}) AS b FULL JOIN (SELECT *, true AS {PRESENT} FROM {}) AS a ON {}",
            self.before,
            self.after,
            on.join(" AND ")
        )
    }

    fn any_differs(&self) -> String {
        let any: Vec<&str> = self.pairs.iter().map(|p| p.differs.as_str()).collect();
        if any.is_empty() {
            "false".into()
        } else {
            format!("({})", any.join(" OR "))
        }
    }

    /// One row of counts: added, removed, changed, then the rows each compared
    /// column changed in, in the order of `columns`.
    pub(crate) fn by_key(&self) -> String {
        let both = format!("b.{PRESENT} AND a.{PRESENT}");
        let mut counts = vec![
            format!("count(*) FILTER (WHERE b.{PRESENT} IS NULL)"),
            format!("count(*) FILTER (WHERE a.{PRESENT} IS NULL)"),
            format!("count(*) FILTER (WHERE {both} AND {})", self.any_differs()),
        ];
        counts.extend(
            self.pairs
                .iter()
                .map(|p| format!("count(*) FILTER (WHERE {both} AND {})", p.differs)),
        );
        format!("SELECT {} FROM {}", counts.join(", "), self.matched())
    }

    fn whole_rows(&self) -> Option<[String; 2]> {
        if self.pairs.is_empty() {
            return None;
        }
        let project = |side: &str, alias: &str, value: fn(&Pair) -> &str| {
            let columns: Vec<String> = self
                .pairs
                .iter()
                .map(|p| match p.approximate {
                    // Rows are matched whole here, so a sum's last digits are
                    // rounded away instead of being allowed for.
                    true => format!("CAST(format('{{:.8e}}', {}) AS DOUBLE) AS {}", value(p), quote(&p.name)),
                    false => format!("{} AS {}", value(p), quote(&p.name)),
                })
                .collect();
            format!("SELECT {} FROM {side} AS {alias}", columns.join(", "))
        };
        Some([
            project(&self.before, "b", |p| &p.before),
            project(&self.after, "a", |p| &p.after),
        ])
    }

    /// Counts the rows only `after` has and the rows only `before` has, or
    /// None when the two share no column.
    pub(crate) fn by_row(&self) -> Option<[String; 2]> {
        let [before, after] = self.whole_rows()?;
        Some([
            format!("SELECT count(*) FROM ({after} EXCEPT ALL {before})"),
            format!("SELECT count(*) FROM ({before} EXCEPT ALL {after})"),
        ])
    }

    /// The query that returns the rows that differ, for a person to run.
    pub(crate) fn show(&self) -> Option<String> {
        if self.has_key() {
            let mut columns = vec![format!(
                "CASE WHEN b.{PRESENT} IS NULL THEN 'added' WHEN a.{PRESENT} IS NULL THEN 'removed' ELSE 'changed' END AS difference"
            )];
            columns.extend(
                self.key
                    .iter()
                    .map(|p| format!("coalesce({}, {}) AS {}", p.after, p.before, quote(&p.name))),
            );
            for p in &self.pairs {
                let (before, after) = (
                    quote(&format!("{}_before", p.name)),
                    quote(&format!("{}_after", p.name)),
                );
                columns.push(format!("{} AS {before}, {} AS {after}", p.before, p.after));
            }
            return Some(format!(
                "SELECT {}\nFROM {}\nWHERE b.{PRESENT} IS NULL OR a.{PRESENT} IS NULL OR {}\nLIMIT {SHOWN}",
                columns.join(", "),
                self.matched(),
                self.any_differs()
            ));
        }
        let [before, after] = self.whole_rows()?;
        Some(format!(
            "(SELECT 'removed' AS difference, * FROM ({before} EXCEPT ALL {after}))\nUNION ALL\n(SELECT 'added' AS difference, * FROM ({after} EXCEPT ALL {before}))\nLIMIT {SHOWN}"
        ))
    }

    /// The columns that differ, given the rows each compared one changed in
    /// (none when whole rows were compared).
    pub(crate) fn columns(&self, changed: &[u64]) -> Vec<ColumnDiff> {
        let compared = self.pairs.iter().enumerate().map(|(i, p)| (p, changed.get(i).copied()));
        let keys = self.key.iter().map(|p| (p, None));
        keys.chain(compared)
            .filter(|(p, rows)| p.before_type != p.after_type || rows.is_some_and(|n| n > 0))
            .map(|(p, rows)| ColumnDiff {
                name: p.name.clone(),
                before: Some(p.before_type.clone()),
                after: Some(p.after_type.clone()),
                rows_changed: rows,
            })
            .chain(self.one_sided.iter().cloned())
            .collect()
    }
}
