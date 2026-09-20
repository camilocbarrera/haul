//! Connector docs from an OpenAPI 3 spec. For each stream: find its operation
//! by method and path, walk the success response down to the records, and
//! describe the columns haul lands, flattened child tables and derived columns
//! included. The result is a starting point people edit, not a contract.

use haul_core::error::{HaulError, Result};
use haul_core::metadata::{ColumnMeta, Format, TableDocs};
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::Value;

use crate::http::live::LiveTransport;
use crate::manifest::docs::ConnectorDocs;
use crate::manifest::{CompiledStream, Connector, FlattenKind};

/// What an import found.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ImportReport {
    /// Tables that got any documentation.
    pub tables: usize,
    /// Columns that got a description, format or allowed values.
    pub columns: usize,
    /// Streams the spec does not describe, with the reason.
    pub unmatched: Vec<String>,
}

/// Reads a spec from a file path or an http(s) URL, as JSON or YAML.
pub async fn load(location: &str) -> Result<Value> {
    let text = if location.starts_with("https://") || location.starts_with("http://") {
        LiveTransport::new()?.fetch_text(location).await?
    } else {
        std::fs::read_to_string(location).map_err(|e| {
            HaulError::config(format!("cannot read OpenAPI spec {location}: {e}"))
                .with_fix("Pass a file path or an https URL to the API's OpenAPI 3 spec.")
        })?
    };
    haul_core::yaml::from_str_sized(&text, haul_core::yaml::Size::Spec).map_err(|e| {
        HaulError::validation(format!(
            "{location} is not JSON or YAML: {}",
            haul_core::yaml::describe(&e)
        ))
        .with_fix("Point --openapi at the raw spec file, not its documentation page.")
    })
}

/// Docs for every stream the spec describes.
pub fn import(spec: &Value, connector: &Connector) -> (ConnectorDocs, ImportReport) {
    let spec = Spec { root: spec };
    let base = url_path(&connector.base_url);
    let mut docs = ConnectorDocs {
        generated_from: spec.title(),
        tables: IndexMap::new(),
    };
    let mut report = ImportReport::default();
    for stream in connector.streams.values() {
        match spec.records(&base, stream) {
            Err(reason) => report.unmatched.push(format!("{}: {reason}", stream.name)),
            Ok(record) => {
                for (table, table_docs) in spec.stream_docs(stream, record) {
                    if table_docs.is_empty() {
                        continue;
                    }
                    report.tables += 1;
                    report.columns += table_docs.columns.len();
                    docs.tables.insert(table, table_docs);
                }
            }
        }
    }
    (docs, report)
}

struct Spec<'a> {
    root: &'a Value,
}

impl<'a> Spec<'a> {
    fn title(&self) -> Option<String> {
        let info = self.root.get("info")?;
        let title = info.get("title").and_then(Value::as_str)?;
        Some(match info.get("version").and_then(Value::as_str) {
            Some(version) => format!("{title} {version} (OpenAPI)"),
            None => format!("{title} (OpenAPI)"),
        })
    }

    /// Follows `$ref` chains to what they name.
    fn resolve(&self, mut value: &'a Value) -> &'a Value {
        for _ in 0..32 {
            let Some(pointer) = value
                .get("$ref")
                .and_then(Value::as_str)
                .and_then(|r| r.strip_prefix('#'))
            else {
                return value;
            };
            match self.root.pointer(pointer) {
                Some(target) => value = target,
                None => return value,
            }
        }
        value
    }

    /// URL path prefixes the spec's servers add in front of its paths.
    fn server_prefixes(&self) -> Vec<String> {
        let mut prefixes: Vec<String> = self
            .root
            .get("servers")
            .and_then(Value::as_array)
            .map(|servers| {
                servers
                    .iter()
                    .filter_map(|s| s.get("url").and_then(Value::as_str))
                    .map(url_path)
                    .collect()
            })
            .unwrap_or_default();
        if !prefixes.contains(&String::new()) {
            prefixes.push(String::new());
        }
        prefixes
    }

    fn operation(&self, base: &str, stream: &CompiledStream) -> std::result::Result<&'a Value, String> {
        let full = format!("{base}{}", stream.path);
        let wanted = segments(&full);
        let method = stream.method.as_str().to_ascii_lowercase();
        let paths = self
            .root
            .get("paths")
            .and_then(Value::as_object)
            .ok_or("the spec has no paths")?;
        for prefix in self.server_prefixes() {
            for (path, item) in paths {
                let candidate = format!("{prefix}{path}");
                if same_route(&segments(&candidate), &wanted)
                    && let Some(operation) = self.resolve(item).get(&method)
                {
                    return Ok(operation);
                }
            }
        }
        Err(format!("no {} {} in the spec", method.to_uppercase(), stream.path))
    }

    /// The schema of one record the stream reads.
    fn records(&self, base: &str, stream: &CompiledStream) -> std::result::Result<&'a Value, String> {
        let operation = self.operation(base, stream)?;
        let response = operation
            .get("responses")
            .and_then(Value::as_object)
            .and_then(|r| r.iter().find(|(code, _)| code.starts_with('2')))
            .map(|(_, response)| self.resolve(response))
            .ok_or("the operation has no success response")?;
        let content = response
            .get("content")
            .and_then(Value::as_object)
            .ok_or("the success response has no content")?;
        let media = content
            .get("application/json")
            .or_else(|| content.values().next())
            .ok_or("the success response has no media type")?;
        let mut schema = self.resolve(media.get("schema").ok_or("the success response has no schema")?);
        for segment in stream
            .records
            .trim_start_matches('$')
            .split('.')
            .filter(|s| !s.is_empty())
        {
            let properties = self.properties(schema);
            let field = properties
                .get(segment)
                .ok_or_else(|| format!("the response has no {segment} field"))?;
            schema = self.items(field);
        }
        Ok(self.items(schema))
    }

    /// Non-null alternatives of a schema: its anyOf and oneOf members.
    fn variants(&self, schema: &'a Value) -> Vec<&'a Value> {
        let schema = self.resolve(schema);
        ["anyOf", "oneOf"]
            .iter()
            .filter_map(|key| schema.get(*key).and_then(Value::as_array))
            .flatten()
            .map(|v| self.resolve(v))
            .filter(|v| v.get("type").and_then(Value::as_str) != Some("null"))
            .collect()
    }

    /// The element schema of an array, or the schema itself.
    fn items(&self, schema: &'a Value) -> &'a Value {
        let schema = self.resolve(schema);
        if let Some(items) = schema.get("items") {
            return self.resolve(items);
        }
        self.variants(schema)
            .into_iter()
            .find_map(|v| v.get("items"))
            .map(|items| self.resolve(items))
            .unwrap_or(schema)
    }

    /// The value schema of a map (`additionalProperties`).
    fn map_values(&self, schema: &'a Value) -> &'a Value {
        let schema = self.resolve(schema);
        std::iter::once(schema)
            .chain(self.variants(schema))
            .find_map(|s| s.get("additionalProperties").filter(|v| v.is_object()))
            .map(|v| self.resolve(v))
            .unwrap_or(schema)
    }

    /// Properties of an object schema, through allOf, anyOf and oneOf. The
    /// first definition of a name wins.
    fn properties(&self, schema: &'a Value) -> IndexMap<String, &'a Value> {
        let schema = self.resolve(schema);
        let mut out: IndexMap<String, &'a Value> = IndexMap::new();
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            for (name, property) in properties {
                out.entry(name.clone()).or_insert(property);
            }
        }
        for key in ["allOf", "anyOf", "oneOf"] {
            for member in schema.get(key).and_then(Value::as_array).into_iter().flatten() {
                for (name, property) in self.properties(member) {
                    out.entry(name).or_insert(property);
                }
            }
        }
        out
    }

    fn at_path(&self, schema: &'a Value, path: &str) -> Option<&'a Value> {
        path.split('.').try_fold(schema, |current, segment| {
            self.properties(current).get(segment).copied()
        })
    }

    /// What a property says about itself: description, format, allowed values.
    fn column(&self, property: &'a Value) -> ColumnMeta {
        let mut meta = ColumnMeta::default();
        let layers = [property, self.resolve(property)]
            .into_iter()
            .chain(self.variants(property));
        for schema in layers {
            if meta.description.is_none() {
                meta.description = schema.get("description").and_then(Value::as_str).and_then(clean);
            }
            if meta.format.is_none() {
                meta.format = schema
                    .get("format")
                    .and_then(Value::as_str)
                    .and_then(Format::from_openapi);
            }
            if meta.values.is_empty() {
                meta.values = schema
                    .get("enum")
                    .and_then(Value::as_array)
                    .map(|values| values.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
                    .unwrap_or_default();
            }
        }
        meta
    }

    /// Docs for a stream's root table and each child table it flattens.
    fn stream_docs(&self, stream: &CompiledStream, record: &'a Value) -> Vec<(String, TableDocs)> {
        let properties = self.properties(record);
        let moved: Vec<&str> = stream
            .flatten
            .iter()
            .filter(|f| !f.keep_in_parent)
            .map(|f| f.field.as_str())
            .collect();
        let mut root = TableDocs {
            description: stream.description.clone().or_else(|| {
                self.resolve(record)
                    .get("description")
                    .and_then(Value::as_str)
                    .and_then(clean)
            }),
            columns: IndexMap::new(),
        };
        for (name, property) in &properties {
            if stream.block.contains(name) || moved.contains(&name.as_str()) {
                continue;
            }
            insert(&mut root.columns, name, self.column(property));
        }
        for (column, path) in &stream.derive {
            if let Some(property) = self.at_path(record, path) {
                insert(&mut root.columns, column, self.column(property));
            }
        }

        let mut tables = vec![(stream.name.clone(), root)];
        for rule in &stream.flatten {
            let Some(field) = properties.get(&rule.field) else {
                continue;
            };
            let element = match rule.kind {
                FlattenKind::Array => self.items(field),
                FlattenKind::Map => self.map_values(field),
            };
            let mut child = TableDocs {
                description: self.column(field).description,
                columns: IndexMap::new(),
            };
            for (name, property) in self.properties(element) {
                insert(&mut child.columns, &name, self.column(property));
            }
            for (key, parent_key) in rule.parent_key.iter().zip(&stream.primary_key) {
                child.columns.entry(key.clone()).or_insert_with(|| ColumnMeta {
                    description: Some(format!("The {} row this row belongs to.", stream.name)),
                    references: Some(format!("{}.{parent_key}", stream.name)),
                    ..Default::default()
                });
            }
            let generated = match rule.kind {
                FlattenKind::Map => Some((rule.key_column.clone(), format!("Key of the {} map.", rule.field))),
                FlattenKind::Array => rule
                    .index_column
                    .clone()
                    .map(|index| (index, format!("Position in the {} list, from 0.", rule.field))),
            };
            if let Some((column, description)) = generated {
                child.columns.entry(column).or_insert_with(|| ColumnMeta {
                    description: Some(description),
                    ..Default::default()
                });
            }
            tables.push((rule.table.clone(), child));
        }
        tables
    }
}

fn insert(columns: &mut IndexMap<String, ColumnMeta>, name: &str, meta: ColumnMeta) {
    if !meta.is_empty() {
        columns.insert(name.to_string(), meta);
    }
}

/// One line, no runs of whitespace; `None` when nothing is left.
fn clean(text: &str) -> Option<String> {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!text.is_empty()).then_some(text)
}

/// The path part of a URL, without a trailing slash: `https://api.x.com/v1/` is `/v1`.
fn url_path(url: &str) -> String {
    let after_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let path = if url.contains("://") {
        after_scheme.find('/').map(|i| &after_scheme[i..]).unwrap_or("")
    } else {
        after_scheme
    };
    path.split(['?', '#'])
        .next()
        .unwrap_or("")
        .trim_end_matches('/')
        .to_string()
}

fn segments(path: &str) -> Vec<&str> {
    path.split('/').filter(|s| !s.is_empty()).collect()
}

/// Same number of segments, each equal or both a `{parameter}`.
fn same_route(spec: &[&str], manifest: &[&str]) -> bool {
    let param = |s: &str| s.starts_with('{') && s.ends_with('}');
    spec.len() == manifest.len() && spec.iter().zip(manifest).all(|(a, b)| a == b || (param(a) && param(b)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{Manifest, compile};

    const MANIFEST: &str = r#"
version: 1
name: shop
base_url: https://api.shop.test/v1
defaults: { records: data }
streams:
  users:
    path: /users
    primary_key: id
    block: [password_hash]
    derive: { team_id: team.id }
    flatten:
      emails: { table: user_emails, primary_key: id, parent_key: user_id }
      limits: { table: user_limits, kind: map, key_column: feature, primary_key: [user_id, feature], parent_key: user_id }
  missing:
    path: /nowhere
    primary_key: id
"#;

    const SPEC: &str = r##"
openapi: 3.1.0
info: { title: Shop API, version: "2.0" }
servers: [{ url: https://api.shop.test/v1 }]
paths:
  /users:
    get:
      responses:
        "200": { $ref: "#/components/responses/UserList" }
components:
  responses:
    UserList:
      description: OK
      content:
        application/json:
          schema:
            type: object
            properties:
              data: { type: array, items: { $ref: "#/components/schemas/User" } }
  schemas:
    User:
      description: A person with an account.
      allOf:
        - type: object
          properties:
            id: { type: string, description: "Unique   id\n of the user." }
            password_hash: { type: string, description: Never leaves the API. }
        - type: object
          properties:
            status: { anyOf: [{ type: string, enum: [active, banned] }, { type: "null" }], description: Account state. }
            team: { type: object, properties: { id: { type: string, description: The team id. } } }
            emails:
              type: array
              description: Every address on file.
              items: { type: object, properties: { address: { type: string, format: email } } }
            limits:
              type: object
              additionalProperties: { type: object, properties: { remaining: { type: number, description: Units left. } } }
"##;

    #[test]
    fn documents_roots_children_and_derived_columns() {
        let manifest = Manifest::parse(MANIFEST).unwrap();
        let (connector, _) = compile(&manifest);
        let spec: Value = haul_core::yaml::from_str(SPEC).unwrap();
        let (docs, report) = import(&spec, &connector.unwrap());

        assert_eq!(docs.generated_from.as_deref(), Some("Shop API 2.0 (OpenAPI)"));
        assert_eq!(report.unmatched, vec!["missing: no GET /nowhere in the spec"]);

        let users = &docs.tables["users"];
        assert_eq!(users.description.as_deref(), Some("A person with an account."));
        assert_eq!(
            users.columns["id"].description.as_deref(),
            Some("Unique id of the user.")
        );
        assert_eq!(users.columns["status"].values, vec!["active", "banned"]);
        assert_eq!(users.columns["team_id"].description.as_deref(), Some("The team id."));
        assert!(!users.columns.contains_key("password_hash"), "blocked fields stay out");
        assert!(
            !users.columns.contains_key("emails"),
            "flattened fields move to their table"
        );

        let emails = &docs.tables["user_emails"];
        assert_eq!(emails.description.as_deref(), Some("Every address on file."));
        assert_eq!(emails.columns["address"].format, Some(Format::Email));
        assert_eq!(emails.columns["user_id"].references.as_deref(), Some("users.id"));

        let limits = &docs.tables["user_limits"];
        assert_eq!(limits.columns["remaining"].description.as_deref(), Some("Units left."));
        assert_eq!(
            limits.columns["feature"].description.as_deref(),
            Some("Key of the limits map.")
        );
    }

    #[test]
    fn url_paths_and_routes() {
        assert_eq!(url_path("https://api.x.com/v1/"), "/v1");
        assert_eq!(url_path("https://api.x.com"), "");
        assert_eq!(url_path("/v2"), "/v2");
        assert!(same_route(
            &segments("/users/{user_id}"),
            &segments("/users/{parent.id}")
        ));
        assert!(!same_route(&segments("/users/{id}/keys"), &segments("/users/{id}")));
    }
}
