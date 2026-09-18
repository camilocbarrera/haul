//! Variables for `${env:NAME}` and `${secret:NAME}`: the process environment
//! first, then a `.env` file. Values are held in memory, never written back to
//! the process environment, and never printed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use crate::error::{HaulError, Result};

static DOTENV: OnceLock<DotEnv> = OnceLock::new();

/// A parsed `.env` file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DotEnv {
    /// The file it was read from; `None` when parsed from text.
    pub path: Option<PathBuf>,
    values: BTreeMap<String, String>,
}

impl DotEnv {
    /// Names defined in the file, for reports. Values stay private.
    pub fn names(&self) -> Vec<&str> {
        self.values.keys().map(String::as_str).collect()
    }

    /// The file's value for one variable, before the process environment is considered.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    /// Reads and parses a `.env` file, keeping its path for reports and fix hints.
    pub fn load(path: &Path) -> Result<DotEnv> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            HaulError::config(format!("cannot read {}: {e}", path.display()))
                .with_fix("Check the path passed to --env-file.")
        })?;
        let mut env = parse(&text).map_err(|e| {
            HaulError::config(format!("{}: {}", path.display(), e.message)).with_fix(e.fix.unwrap_or_default())
        })?;
        env.path = Some(path.to_path_buf());
        Ok(env)
    }
}

/// Parses `.env` syntax: `NAME=value`, optional `export `, `#` comments,
/// single quotes taken literally, double quotes with `\n`, `\"` and `\\`
/// escapes, and ` #` starting a comment after an unquoted value.
pub fn parse(text: &str) -> Result<DotEnv> {
    let mut values = BTreeMap::new();
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let (name, value) = line.split_once('=').ok_or_else(|| {
            HaulError::config(format!("line {} is not NAME=value", index + 1))
                .with_fix("Write each variable as NAME=value, one per line.")
        })?;
        let name = name.trim();
        let valid = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid {
            return Err(
                HaulError::config(format!("line {}: {name:?} is not a valid variable name", index + 1))
                    .with_fix("Use letters, digits and underscores, starting with a letter."),
            );
        }
        values.insert(name.to_string(), unquote(value.trim()));
    }
    Ok(DotEnv { path: None, values })
}

fn unquote(value: &str) -> String {
    if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        return value[1..value.len() - 1].to_string();
    }
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        let inner = &value[1..value.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('n') => out.push('\n'),
                    Some(other) => out.push(other),
                    None => out.push('\\'),
                }
            } else {
                out.push(c);
            }
        }
        return out;
    }
    match value.find(" #") {
        Some(i) => value[..i].trim_end().to_string(),
        None => value.to_string(),
    }
}

/// Makes a loaded file visible to every lookup in this process. Only the first
/// call takes effect.
pub fn install(env: DotEnv) {
    let _ = DOTENV.set(env);
}

/// The installed `.env`, if one was loaded.
pub fn installed() -> Option<&'static DotEnv> {
    DOTENV.get()
}

/// Where a variable's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// The process environment.
    Environment,
    /// The installed `.env` file.
    DotEnv,
}

/// A variable's value and origin. The process environment wins over `.env`,
/// so CI and one-off overrides need no file edits. Empty values count as
/// unset: an empty secret is never a valid secret.
pub fn lookup(name: &str) -> Option<(String, Origin)> {
    lookup_in(name, installed())
}

/// [`lookup`] against a given `.env` instead of the installed one.
pub fn lookup_in(name: &str, dotenv: Option<&DotEnv>) -> Option<(String, Origin)> {
    choose(std::env::var(name).ok(), dotenv.and_then(|d| d.get(name)))
}

/// The precedence rule on its own: the environment's value, then the file's,
/// and an empty value is no value.
fn choose(environment: Option<String>, file: Option<&str>) -> Option<(String, Origin)> {
    if let Some(value) = environment.filter(|v| !v.is_empty()) {
        return Some((value, Origin::Environment));
    }
    file.filter(|v| !v.is_empty()).map(|v| (v.to_string(), Origin::DotEnv))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_usual_dotenv_syntax() {
        let env = parse(
            "# comment\n\nexport A=1\nB = two words # trailing\nC='lit # eral'\nD=\"line\\nbreak \\\"q\\\"\"\nEMPTY=\n",
        )
        .unwrap();
        assert_eq!(env.get("A"), Some("1"));
        assert_eq!(env.get("B"), Some("two words"));
        assert_eq!(env.get("C"), Some("lit # eral"));
        assert_eq!(env.get("D"), Some("line\nbreak \"q\""));
        assert_eq!(env.names(), vec!["A", "B", "C", "D", "EMPTY"]);
    }

    #[test]
    fn rejects_malformed_lines_with_the_line_number() {
        let err = parse("GOOD=1\nnot a pair\n").unwrap_err();
        assert!(err.message.contains("line 2"), "{}", err.message);
        assert!(parse("1BAD=x").is_err());
    }

    #[test]
    fn the_environment_wins_and_empty_values_are_unset() {
        let env = |v: &str| Some(v.to_string());
        assert_eq!(
            choose(None, Some("from-file")),
            Some(("from-file".into(), Origin::DotEnv))
        );
        assert_eq!(
            choose(env("from-env"), Some("from-file")),
            Some(("from-env".into(), Origin::Environment))
        );
        assert_eq!(
            choose(env(""), Some("from-file")),
            Some(("from-file".into(), Origin::DotEnv))
        );
        assert_eq!(choose(None, Some("")), None);
        assert_eq!(choose(None, None), None);
    }

    #[test]
    fn lookup_reads_the_process_environment_then_the_file() {
        // Cargo sets CARGO_PKG_NAME for every test process; nothing here
        // writes to the environment.
        let file = parse("CARGO_PKG_NAME=from-file\nHAUL_ENV_TEST_FILE_ONLY=from-file\n").unwrap();
        assert_eq!(
            lookup_in("CARGO_PKG_NAME", Some(&file)),
            Some((env!("CARGO_PKG_NAME").into(), Origin::Environment))
        );
        assert_eq!(
            lookup_in("HAUL_ENV_TEST_FILE_ONLY", Some(&file)),
            Some(("from-file".into(), Origin::DotEnv))
        );
        assert_eq!(lookup_in("HAUL_ENV_TEST_MISSING", None), None);
    }
}
