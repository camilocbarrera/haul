//! `haul mcp`: the context commands as an MCP server over stdio, so an agent
//! working in another repo reaches them as tools instead of shelling out.
//!
//! The warehouse opens once and stays open; the catalog is re-read when it is
//! older than a minute. stdout carries protocol messages and nothing else, so
//! logs and errors go to stderr as they do everywhere else.

use std::io::{BufRead, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use haul_core::context::{self, WarehouseContext};
use haul_core::error::{HaulError, Result, exit};
use serde_json::{Value, json};

use crate::ContextTarget;
use crate::commands::context::{Opened, compile, open};

/// Protocol versions this server speaks, newest first.
const PROTOCOL_VERSIONS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];

/// How long a loaded catalog is reused before it is read again.
const CATALOG_TTL: Duration = Duration::from_secs(60);

/// What the client tells its model about this server.
const INSTRUCTIONS: &str = "\
haul documents the warehouse it fills: what every table and column means, which \
source it came from, how fresh it is, and what is built from it.

Before writing SQL against this warehouse:
1. search with the question in plain words.
2. describe on the table you picked, to learn what its columns mean.
3. check on the query you wrote, and fix every error and warning.

Read models before the synced tables they are built from: a model already \
applies the definitions the team agreed on. When no model fits the question, \
say so. The fix may be a new model in the haul project rather than more SQL here.";

/// Serves MCP on stdin and stdout until the client closes the connection.
pub(crate) fn serve(config_path: &Path, target: &ContextTarget) -> Result<u8> {
    let mut server = Server::new(open(config_path, target)?);
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let Some(response) = server.respond(&line) else {
            continue;
        };
        stdout.write_all(response.to_string().as_bytes())?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(exit::OK)
}

pub(crate) struct Server {
    opened: Opened,
    catalog: Option<(Instant, WarehouseContext)>,
}

impl Server {
    pub(crate) fn new(opened: Opened) -> Self {
        Self { opened, catalog: None }
    }

    /// Answers one message. `None` for a notification, which gets no reply.
    pub(crate) fn respond(&mut self, line: &str) -> Option<Value> {
        let message: Value = match serde_json::from_str(line) {
            Ok(message) => message,
            Err(error) => return Some(failure(Value::Null, -32700, &format!("invalid JSON: {error}"))),
        };
        let id = message.get("id").cloned();
        let method = message.get("method").and_then(Value::as_str).unwrap_or_default();
        let params = message.get("params");
        // A notification has no id, so it is answered with silence.
        let id = id?;
        Some(match method {
            "initialize" => reply(id, initialize(params)),
            "ping" => reply(id, json!({})),
            "tools/list" => reply(id, json!({ "tools": tools() })),
            "tools/call" => reply(id, self.call(params)),
            "" => failure(id, -32600, "a request needs a method"),
            other => failure(id, -32601, &format!("this server has no method {other}")),
        })
    }

    /// Runs one tool. Failures come back as tool results, not protocol errors,
    /// so the model reads the message and the fix.
    fn call(&mut self, params: Option<&Value>) -> Value {
        let name = params
            .and_then(|p| p.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let arguments = params.and_then(|p| p.get("arguments"));
        let argument = |key: &str| arguments.and_then(|a| a.get(key)).and_then(Value::as_str);
        let result = match name {
            "search" => match argument("query") {
                Some(query) => {
                    let limit = arguments
                        .and_then(|a| a.get("limit"))
                        .and_then(Value::as_u64)
                        .unwrap_or(8)
                        .clamp(1, 50) as usize;
                    self.search(query, limit)
                }
                None => Err(missing("query", "search takes the question as plain words.")),
            },
            "describe" => match argument("table") {
                Some(table) => self.describe(table),
                None => Err(missing("table", "describe takes one schema.table name.")),
            },
            "check" => match argument("sql") {
                Some(sql) => self.check(sql),
                None => Err(missing("sql", "check takes one SELECT statement.")),
            },
            "" => Err(missing("name", "tools/call takes the name of a tool.")),
            other => Err(HaulError::config(format!("this server has no tool {other}"))
                .with_fix("Call tools/list for what it does have.")),
        };
        match result {
            Ok(document) => content(&document, false),
            Err(error) => content(&json!({ "ok": false, "error": error }), true),
        }
    }

    fn search(&mut self, query: &str, limit: usize) -> Result<Value> {
        let catalog = self.catalog()?;
        let results = context::search(catalog, query, limit);
        Ok(json!({
            "ok": true,
            "location": catalog.location,
            "query": query,
            "results": results,
        }))
    }

    fn describe(&mut self, table: &str) -> Result<Value> {
        let catalog = self.catalog()?;
        let found = catalog.find(table)?;
        Ok(json!({ "ok": true, "location": catalog.location, "table": found }))
    }

    fn check(&mut self, sql: &str) -> Result<Value> {
        let sql = if sql.contains("{{") {
            compile(&self.opened, "query.sql", sql)?
        } else {
            sql.to_string()
        };
        let inspection = tokio::task::block_in_place(|| self.opened.source.inspect(&sql))?;
        let catalog = self.catalog()?;
        let review = context::review(catalog, &inspection, None);
        Ok(json!({
            "ok": review.ok,
            "location": catalog.location,
            "reads": review.reads,
            "output_columns": review.output_columns,
            "findings": review.findings,
        }))
    }

    /// The catalog, read again once it is older than `CATALOG_TTL` so a sync
    /// during a long session shows up.
    fn catalog(&mut self) -> Result<&WarehouseContext> {
        let loaded = match self.catalog.take() {
            Some((read_at, catalog)) if read_at.elapsed() <= CATALOG_TTL => (read_at, catalog),
            _ => {
                let catalog = tokio::task::block_in_place(|| self.opened.source.context())?;
                (Instant::now(), catalog)
            }
        };
        Ok(&self.catalog.insert(loaded).1)
    }
}

fn initialize(params: Option<&Value>) -> Value {
    let asked = params.and_then(|p| p.get("protocolVersion")).and_then(Value::as_str);
    let version = match asked {
        Some(asked) if PROTOCOL_VERSIONS.contains(&asked) => asked,
        _ => PROTOCOL_VERSIONS[0],
    };
    json!({
        "protocolVersion": version,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "haul", "title": "haul warehouse context", "version": env!("CARGO_PKG_VERSION") },
        "instructions": INSTRUCTIONS,
    })
}

fn tools() -> Value {
    json!([
        {
            "name": "search",
            "title": "Search the warehouse",
            "description": "Find which tables and models answer a question, ranked, with the columns that matched. \
    Models rank above the synced tables they are built from. Start here before writing SQL.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "The question in plain words, for example \"mcp calls per organization\".",
                    },
                    "limit": { "type": "integer", "description": "How many tables to return. Default 8." },
                },
                "required": ["query"],
            },
            "annotations": { "readOnlyHint": true, "openWorldHint": false },
        },
        {
            "name": "describe",
            "title": "Describe a table",
            "description": "Everything haul knows about one table or model: what it is, what every column means \
    and whether it holds personal data, which source and pipeline it comes from, when it last synced, what it reads \
    and what reads it.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "table": {
                        "type": "string",
                        "description": "schema.table, or a bare name only one table has. A typo gets a suggestion.",
                    },
                },
                "required": ["table"],
            },
            "annotations": { "readOnlyHint": true, "openWorldHint": false },
        },
        {
            "name": "check",
            "title": "Check a query",
            "description": "Review one SELECT before it ships: whether the warehouse can plan it, whether it reads \
    a raw table a model is already built from, whether it leaves in rows deleted at the source, and whether it touches \
    personal data. Nothing runs, and nothing is written.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "One SELECT statement. {{ ref() }} and {{ source() }} resolve when the \
    server runs in a haul project.",
                    },
                },
                "required": ["sql"],
            },
            "annotations": { "readOnlyHint": true, "openWorldHint": false },
        },
    ])
}

fn missing(argument: &str, fix: &str) -> HaulError {
    HaulError::config(format!("this call has no {argument} argument")).with_fix(fix)
}

fn content(document: &Value, is_error: bool) -> Value {
    let text = serde_json::to_string_pretty(document).unwrap_or_else(|_| document.to_string());
    json!({ "content": [{ "type": "text", "text": text }], "isError": is_error })
}

fn reply(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn failure(id: Value, code: i32, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

#[cfg(test)]
mod tests {
    use haul_core::context::{
        Binding, ColumnContext, SqlInspection, SqlShape, TableContext, TableKind, TableRef, WarehouseContext,
    };
    use haul_core::destination::ContextSource;

    use super::*;

    struct Fake;

    impl ContextSource for Fake {
        fn runs(&self, _: &haul_core::history::RunFilter) -> Result<Vec<haul_core::history::RunRecord>> {
            Ok(vec![])
        }

        fn context(&self) -> Result<WarehouseContext> {
            let column = |name: &str, description: &str| ColumnContext {
                name: name.into(),
                data_type: "VARCHAR".into(),
                description: Some(description.into()),
                ..Default::default()
            };
            let table = |schema: &str, name: &str, kind, columns| TableContext {
                schema: schema.into(),
                name: name.into(),
                kind,
                view: false,
                description: Some("One row per API call.".into()),
                pipeline: None,
                source: None,
                source_description: None,
                source_table: None,
                primary_key: vec![],
                append_only: false,
                last_synced_at: Some("2026-09-17T19:00:00Z".into()),
                built_at: None,
                stale: None,
                data_as_of: None,
                reads: vec![],
                read_by: vec![],
                columns,
            };
            let requests = table(
                "platform_public",
                "requests",
                TableKind::Synced,
                vec![
                    column("endpoint", "API endpoint called."),
                    ColumnContext {
                        name: "_haul_deleted".into(),
                        system: true,
                        ..Default::default()
                    },
                ],
            );
            let mut calls = table(
                "analytics",
                "api_calls",
                TableKind::Model,
                vec![column("channel", "mcp for calls through the MCP server.")],
            );
            calls.reads = vec!["platform_public.requests".into()];
            Ok(WarehouseContext::new(
                "test warehouse".into(),
                vec![requests, calls],
                vec!["platform_public.requests".into(), "analytics.api_calls".into()],
            ))
        }

        fn inspect(&self, _sql: &str) -> Result<SqlInspection> {
            Ok(SqlInspection {
                shape: Ok(SqlShape {
                    statements: 1,
                    tables: vec![TableRef {
                        schema: Some("platform_public".into()),
                        name: "requests".into(),
                        ..Default::default()
                    }],
                    stars: vec![None],
                    ..Default::default()
                }),
                binding: Binding::Columns(vec![("endpoint".into(), "VARCHAR".into())]),
            })
        }
    }

    fn server() -> Server {
        Server::new(Opened {
            source: Box::new(Fake),
            config: None,
            destination: None,
        })
    }

    /// Reads the one text block a tool result carries.
    fn text(result: &Value) -> Value {
        let text = result["result"]["content"][0]["text"].as_str().expect("text content");
        serde_json::from_str(text).expect("the text block is JSON")
    }

    #[test]
    fn initialize_answers_with_the_version_the_client_asked_for() {
        let response = server()
            .respond(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}"#)
            .expect("a request is answered");
        assert_eq!(response["result"]["protocolVersion"], "2024-11-05");
        assert_eq!(response["result"]["serverInfo"]["name"], "haul");
        assert!(response["result"]["capabilities"]["tools"].is_object());
        assert!(
            response["result"]["instructions"]
                .as_str()
                .expect("instructions")
                .contains("search")
        );
    }

    #[test]
    fn an_unknown_protocol_version_falls_back_to_the_newest() {
        let response = server()
            .respond(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}"#)
            .expect("a request is answered");
        assert_eq!(response["result"]["protocolVersion"], PROTOCOL_VERSIONS[0]);
    }

    #[test]
    fn a_notification_is_answered_with_silence() {
        assert!(
            server()
                .respond(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
                .is_none()
        );
    }

    #[test]
    fn tools_are_listed_with_schemas() {
        let response = server()
            .respond(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#)
            .expect("a request is answered");
        let tools = response["result"]["tools"].as_array().expect("tools");
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap_or_default()).collect();
        assert_eq!(names, ["search", "describe", "check"]);
        for tool in tools {
            assert_eq!(tool["inputSchema"]["type"], "object");
            assert!(tool["annotations"]["readOnlyHint"].as_bool().unwrap_or(false));
        }
    }

    #[test]
    fn search_ranks_the_model_first() {
        let response = server()
            .respond(
                r#"{"jsonrpc":"2.0","id":3,"method":"tools/call",
                    "params":{"name":"search","arguments":{"query":"mcp calls"}}}"#,
            )
            .expect("a request is answered");
        assert_eq!(response["result"]["isError"], false);
        let document = text(&response);
        assert_eq!(document["results"][0]["table"], "analytics.api_calls");
    }

    #[test]
    fn describing_a_table_that_is_not_there_suggests_one() {
        let response = server()
            .respond(
                r#"{"jsonrpc":"2.0","id":4,"method":"tools/call",
                    "params":{"name":"describe","arguments":{"table":"api_call"}}}"#,
            )
            .expect("a request is answered");
        assert_eq!(response["result"]["isError"], true);
        let document = text(&response);
        assert_eq!(document["ok"], false);
        let fix = document["error"]["fix"].as_str().unwrap_or_default();
        assert!(fix.contains("api_calls"), "expected a suggestion, got {fix}");
    }

    #[test]
    fn checking_a_query_reports_the_model_that_already_exists() {
        let response = server()
            .respond(
                r#"{"jsonrpc":"2.0","id":5,"method":"tools/call",
                    "params":{"name":"check","arguments":{"sql":"select * from platform_public.requests"}}}"#,
            )
            .expect("a request is answered");
        let document = text(&response);
        let rules: Vec<&str> = document["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .map(|f| f["rule"].as_str().unwrap_or_default())
            .collect();
        assert!(rules.contains(&"model_exists"), "got {rules:?}");
        assert!(rules.contains(&"deleted_rows_included"), "got {rules:?}");
    }

    #[test]
    fn a_missing_argument_comes_back_as_a_tool_error() {
        let response = server()
            .respond(r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"search"}}"#)
            .expect("a request is answered");
        assert_eq!(response["result"]["isError"], true);
        assert_eq!(text(&response)["error"]["message"], "this call has no query argument");
    }

    #[test]
    fn an_unknown_method_is_a_protocol_error() {
        let response = server()
            .respond(r#"{"jsonrpc":"2.0","id":7,"method":"resources/list"}"#)
            .expect("a request is answered");
        assert_eq!(response["error"]["code"], -32601);
    }

    #[test]
    fn a_broken_line_does_not_stop_the_server() {
        let mut server = server();
        let response = server.respond("{not json").expect("an answer");
        assert_eq!(response["error"]["code"], -32700);
        assert!(server.respond(r#"{"jsonrpc":"2.0","id":8,"method":"ping"}"#).is_some());
    }
}
