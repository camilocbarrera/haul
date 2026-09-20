//! System columns as a preset. `_haul_*` by default, `_fivetran_*` so models
//! written against a Fivetran warehouse keep working, or any custom prefix.

use std::fmt;
use std::str::FromStr;

use arrow::datatypes::Field;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::HaulError;
use crate::types::{self, CanonicalType};

/// Which prefix the system columns use.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Preset {
    /// `_haul_*`, the default.
    #[default]
    Haul,
    /// `_fivetran_*`, so models from a Fivetran migration run unchanged.
    Fivetran,
    /// Any prefix, written `custom:<prefix>` in haul.yaml.
    Custom {
        /// Starts with one underscore and ends without one when parsed.
        prefix: String,
    },
}

impl Preset {
    /// What every system column name starts with, such as `_haul`.
    pub fn prefix(&self) -> &str {
        match self {
            Preset::Haul => "_haul",
            Preset::Fivetran => "_fivetran",
            Preset::Custom { prefix } => prefix,
        }
    }
}

impl fmt::Display for Preset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Preset::Haul => write!(f, "haul"),
            Preset::Fivetran => write!(f, "fivetran"),
            Preset::Custom { prefix } => write!(f, "custom:{prefix}"),
        }
    }
}

impl FromStr for Preset {
    type Err = HaulError;

    /// Accepts `haul`, `fivetran`, or `custom:<prefix>`. A custom prefix is
    /// normalized to start with one underscore and end without one.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "haul" => Ok(Preset::Haul),
            "fivetran" => Ok(Preset::Fivetran),
            other => match other.strip_prefix("custom:") {
                Some(raw) => {
                    let trimmed = raw.trim().trim_matches('_');
                    if trimmed.is_empty() || !trimmed.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                        return Err(
                            HaulError::config(format!("invalid custom system column prefix {raw:?}"))
                                .with_fix("Use letters, digits and underscores, for example `custom:_acme`."),
                        );
                    }
                    Ok(Preset::Custom {
                        prefix: format!("_{trimmed}"),
                    })
                }
                None => Err(HaulError::config(format!("unknown system_columns preset {s:?}"))
                    .with_fix("Use `haul`, `fivetran`, or `custom:<prefix>`.")),
            },
        }
    }
}

impl Serialize for Preset {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Preset {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// The resolved column names for one pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemColumns {
    /// UTC timestamp of the run that last wrote the row.
    pub synced: String,
    /// True once the row disappeared from the source.
    pub deleted: String,
    /// Surrogate key, a hash of the row, only for tables without a primary key.
    pub surrogate_id: String,
    /// Ordering of updates for tables without a primary key.
    pub index: String,
}

impl SystemColumns {
    /// The names a pipeline's `system_columns` preset gives.
    pub fn preset(preset: &Preset) -> Self {
        Self::from_prefix(preset.prefix())
    }

    /// The names for a prefix taken as is, with no normalization.
    pub fn from_prefix(prefix: &str) -> Self {
        Self {
            synced: format!("{prefix}_synced"),
            deleted: format!("{prefix}_deleted"),
            surrogate_id: format!("{prefix}_id"),
            index: format!("{prefix}_index"),
        }
    }

    /// All four names, whether or not a given table carries the column.
    pub fn names(&self) -> [&str; 4] {
        [&self.synced, &self.deleted, &self.surrogate_id, &self.index]
    }

    /// Whether a column name belongs to haul rather than the source.
    pub fn is_system(&self, name: &str) -> bool {
        self.names().contains(&name)
    }

    /// What a system column means, for warehouse comments and catalogs.
    pub fn description(&self, name: &str) -> Option<&'static str> {
        if name == self.synced {
            Some("When haul last wrote this row (UTC). Every row of one run shares it.")
        } else if name == self.deleted {
            Some("True once the row no longer exists at the source.")
        } else if name == self.surrogate_id {
            Some("Hash of the row's values; the key for tables without a primary key.")
        } else if name == self.index {
            Some("Order of updates for tables without a primary key.")
        } else {
            None
        }
    }

    /// Arrow fields appended to every batch. The surrogate id is only present
    /// for tables without a primary key.
    pub fn arrow_fields(&self, with_surrogate: bool) -> Vec<Field> {
        let mut fields = vec![
            types::field(&self.synced, &CanonicalType::Instant, false),
            types::field(&self.deleted, &CanonicalType::Boolean, false),
        ];
        if with_surrogate {
            fields.push(types::field(&self.surrogate_id, &CanonicalType::String, false));
        }
        fields
    }

    /// A source column that collides with a system column is renamed with a
    /// `#` prefix, the usual rule for `xmin`, `ctid` and friends.
    pub fn resolve_collision(&self, name: &str) -> String {
        if self.is_system(name) {
            format!("#{name}")
        } else {
            name.to_string()
        }
    }
}

impl Default for SystemColumns {
    fn default() -> Self {
        Self::preset(&Preset::Haul)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presets_produce_the_documented_names() {
        let haul = SystemColumns::preset(&Preset::Haul);
        assert_eq!(haul.synced, "_haul_synced");
        assert_eq!(haul.deleted, "_haul_deleted");
        assert_eq!(haul.surrogate_id, "_haul_id");
        assert_eq!(haul.index, "_haul_index");

        let fivetran = SystemColumns::preset(&Preset::Fivetran);
        assert_eq!(fivetran.synced, "_fivetran_synced");
        assert_eq!(fivetran.deleted, "_fivetran_deleted");
    }

    #[test]
    fn custom_prefix_is_normalized() {
        let p: Preset = "custom:acme__".parse().unwrap();
        assert_eq!(p.prefix(), "_acme");
        assert_eq!(SystemColumns::preset(&p).synced, "_acme_synced");
        assert!("custom:".parse::<Preset>().is_err());
        assert!("nope".parse::<Preset>().is_err());
    }

    #[test]
    fn preset_round_trips_through_serde() {
        let yaml = "fivetran";
        let p: Preset = crate::yaml::from_str(yaml).unwrap();
        assert_eq!(p, Preset::Fivetran);
        assert_eq!(crate::yaml::to_string(&p).unwrap().trim(), "fivetran");
    }

    #[test]
    fn collisions_get_a_hash_prefix() {
        let sys = SystemColumns::default();
        assert_eq!(sys.resolve_collision("_haul_synced"), "#_haul_synced");
        assert_eq!(sys.resolve_collision("_id"), "_id");
    }
}
