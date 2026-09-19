//! Output that is JSON for machines and readable for people, decided once.
//!
//! Writes ignore failures on purpose: when the reader has gone away (a closed
//! pipe, `haul ... | head`), there is no one left to tell, and a panic from
//! `println!` would turn a finished command into a crash.

use std::io::{IsTerminal, Write};

use haul_core::error::HaulError;
use serde::Serialize;

/// Where a command's result and errors go.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Output {
    json: bool,
}

impl Output {
    /// JSON on stdout when asked for or when stdout is not a terminal;
    /// otherwise words for a person.
    pub(crate) fn new(force_json: bool) -> Self {
        Self {
            json: force_json || !std::io::stdout().is_terminal(),
        }
    }

    /// For a command that owns stdout (`haul mcp` speaks its protocol there):
    /// errors go to stderr in words, and nothing else is printed.
    pub(crate) fn stderr_only() -> Self {
        Self { json: false }
    }

    /// Prints a JSON document, or the human rendering produced by `human`.
    pub(crate) fn emit<T: Serialize>(&self, value: &T, human: impl FnOnce() -> String) {
        let mut out = std::io::stdout().lock();
        if self.json {
            let _ = serde_json::to_writer_pretty(&mut out, value);
            let _ = out.write_all(b"\n");
        } else {
            let _ = writeln!(out, "{}", human());
        }
    }

    /// Prints an error: the JSON envelope on stdout, or words on stderr.
    pub(crate) fn error(&self, error: &HaulError) {
        if self.json {
            let doc = serde_json::json!({ "ok": false, "error": error });
            let mut out = std::io::stdout().lock();
            let _ = serde_json::to_writer_pretty(&mut out, &doc);
            let _ = out.write_all(b"\n");
        } else {
            let mut err = std::io::stderr().lock();
            let _ = writeln!(err, "error [{}]: {}", code_name(error), error.message);
            if let Some(fix) = &error.fix {
                let _ = writeln!(err, "  fix: {fix}");
            }
            for action in &error.next_actions {
                let _ = writeln!(err, "  next: {action}");
            }
        }
    }
}

fn code_name(error: &HaulError) -> String {
    serde_json::to_value(error.code)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| "error".into())
}

/// Left-aligned columns for human tables.
pub(crate) fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.chars().count());
            }
        }
    }
    let render = |cells: &[String]| -> String {
        cells
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{:width$}", c, width = widths.get(i).copied().unwrap_or(0)))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_string()
    };
    let mut lines = vec![render(&headers.iter().map(|h| h.to_string()).collect::<Vec<_>>())];
    for row in rows {
        lines.push(render(row));
    }
    lines.join("\n")
}
