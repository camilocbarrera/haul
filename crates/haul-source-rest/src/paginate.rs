//! Pagination: merging stream settings over defaults, resolving them into one
//! concrete strategy, and stepping through pages at run time.

use serde::Serialize;
use serde_json::Value;

use crate::manifest::{PaginatorField, PaginatorKeyword, PaginatorKind, PaginatorSpec, ParamLocation};
use crate::path;

/// Hard stop for endpoints that never say they are done.
pub const MAX_PAGES_SAFETY: u64 = 1_000_000;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Paginator {
    None,
    Offset {
        location: ParamLocation,
        limit_param: String,
        offset_param: String,
        page_size: u64,
        total_path: Option<String>,
    },
    Page {
        location: ParamLocation,
        page_param: String,
        start_page: u64,
        limit_param: Option<String>,
        page_size: Option<u64>,
        total_path: Option<String>,
    },
    Cursor {
        location: ParamLocation,
        cursor_param: String,
        source: CursorSource,
        limit_param: Option<String>,
        page_size: Option<u64>,
        has_more_path: Option<String>,
    },
    LinkHeader {
        limit_param: Option<String>,
        page_size: Option<u64>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorSource {
    /// Response path of the next cursor.
    Path(String),
    /// Field of the last record on the page.
    LastRecord(String),
}

/// A resolution problem: the paginator field at fault, and what to do.
#[derive(Debug, Clone, PartialEq)]
pub struct PaginatorProblem {
    pub field: &'static str,
    pub message: String,
    pub fix: String,
}

/// Stream paginator over the default one. A stream `none` wins outright; a
/// stream spec with a different `type` replaces the default; otherwise fields
/// merge one by one.
pub fn merge(default: Option<&PaginatorField>, stream: Option<&PaginatorField>) -> Option<PaginatorField> {
    match (default, stream) {
        (_, Some(PaginatorField::Keyword(k))) => Some(PaginatorField::Keyword(*k)),
        (Some(PaginatorField::Spec(base)), Some(PaginatorField::Spec(over))) => {
            if over.kind.is_some() && over.kind != base.kind {
                return Some(PaginatorField::Spec(over.clone()));
            }
            Some(PaginatorField::Spec(Box::new(PaginatorSpec {
                kind: over.kind.or(base.kind),
                location: over.location.or(base.location),
                page_size: over.page_size.or(base.page_size),
                limit_param: over.limit_param.clone().or_else(|| base.limit_param.clone()),
                offset_param: over.offset_param.clone().or_else(|| base.offset_param.clone()),
                page_param: over.page_param.clone().or_else(|| base.page_param.clone()),
                start_page: over.start_page.or(base.start_page),
                cursor_param: over.cursor_param.clone().or_else(|| base.cursor_param.clone()),
                cursor_path: over.cursor_path.clone().or_else(|| base.cursor_path.clone()),
                cursor_from_last: over.cursor_from_last.clone().or_else(|| base.cursor_from_last.clone()),
                has_more_path: over.has_more_path.clone().or_else(|| base.has_more_path.clone()),
                total_path: over.total_path.clone().or_else(|| base.total_path.clone()),
            })))
        }
        (_, Some(stream)) => Some(stream.clone()),
        (default, None) => default.cloned(),
    }
}

pub fn resolve(field: Option<&PaginatorField>) -> Result<Paginator, PaginatorProblem> {
    let spec = match field {
        None | Some(PaginatorField::Keyword(PaginatorKeyword::None)) => return Ok(Paginator::None),
        Some(PaginatorField::Spec(spec)) => spec,
    };
    let kind = spec.kind.ok_or_else(|| PaginatorProblem {
        field: "type",
        message: "paginator has no type".into(),
        fix: "Set `type: offset`, `page`, `cursor` or `link_header` here or in `defaults.paginator`, or use `paginator: none`.".into(),
    })?;
    let location = spec.location.unwrap_or_default();
    let required = |value: &Option<String>, field: &'static str, example: &str| {
        value.clone().ok_or_else(|| PaginatorProblem {
            field,
            message: format!("{kind:?} paginator needs `{field}`").to_lowercase(),
            fix: format!("Set `{field}`, for example `{field}: {example}`."),
        })
    };
    if let Some(0) = spec.page_size {
        return Err(PaginatorProblem {
            field: "page_size",
            message: "page_size must be at least 1".into(),
            fix: "Use the API's maximum page size.".into(),
        });
    }
    for (value, field) in [
        (&spec.cursor_path, "cursor_path"),
        (&spec.has_more_path, "has_more_path"),
        (&spec.total_path, "total_path"),
    ] {
        if let Some(p) = value {
            if !path::is_valid(p) {
                return Err(PaginatorProblem {
                    field,
                    message: format!("invalid path {p:?}"),
                    fix: "Use a dotted path such as `meta.next_cursor`, or `$` for the whole body.".into(),
                });
            }
        }
    }

    match kind {
        PaginatorKind::Offset => Ok(Paginator::Offset {
            location,
            limit_param: required(&spec.limit_param, "limit_param", "limit")?,
            offset_param: required(&spec.offset_param, "offset_param", "offset")?,
            page_size: spec.page_size.ok_or_else(|| PaginatorProblem {
                field: "page_size",
                message: "offset paginator needs `page_size`".into(),
                fix: "Set `page_size` to the API's maximum, for example `page_size: 100`.".into(),
            })?,
            total_path: spec.total_path.clone(),
        }),
        PaginatorKind::Page => Ok(Paginator::Page {
            location,
            page_param: required(&spec.page_param, "page_param", "page")?,
            start_page: spec.start_page.unwrap_or(1),
            limit_param: spec.limit_param.clone(),
            page_size: spec.page_size,
            total_path: spec.total_path.clone(),
        }),
        PaginatorKind::Cursor => {
            let source = match (&spec.cursor_path, &spec.cursor_from_last) {
                (Some(p), None) => CursorSource::Path(p.clone()),
                (None, Some(f)) => CursorSource::LastRecord(f.clone()),
                (Some(_), Some(_)) => {
                    return Err(PaginatorProblem {
                        field: "cursor_path",
                        message: "cursor paginator has both `cursor_path` and `cursor_from_last`".into(),
                        fix: "Keep one: `cursor_path` when the response carries the next cursor, `cursor_from_last` when the last record's id is the cursor.".into(),
                    })
                }
                (None, None) => {
                    return Err(PaginatorProblem {
                        field: "cursor_path",
                        message: "cursor paginator needs `cursor_path` or `cursor_from_last`".into(),
                        fix: "Set `cursor_path: next_cursor` (response field) or `cursor_from_last: id` (last record field).".into(),
                    })
                }
            };
            Ok(Paginator::Cursor {
                location,
                cursor_param: required(&spec.cursor_param, "cursor_param", "cursor")?,
                source,
                limit_param: spec.limit_param.clone(),
                page_size: spec.page_size,
                has_more_path: spec.has_more_path.clone(),
            })
        }
        PaginatorKind::LinkHeader => Ok(Paginator::LinkHeader {
            limit_param: spec.limit_param.clone(),
            page_size: spec.page_size,
        }),
    }
}

/// Where a stream is in its pages.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PageState {
    /// Pages fetched so far.
    pub fetched: u64,
    pub offset: u64,
    pub cursor: Option<Value>,
    /// Absolute URL of the next page, for link-header pagination.
    pub next_url: Option<String>,
}

/// What a page adds to its request.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PageParams {
    pub query: Vec<(String, String)>,
    pub body: Vec<(String, Value)>,
    /// Replaces the whole request URL, query included.
    pub url: Option<String>,
}

impl PageParams {
    fn add(&mut self, location: ParamLocation, name: &str, value: Value) {
        match location {
            ParamLocation::Query => self.query.push((name.to_string(), query_text(&value))),
            ParamLocation::Body => self.body.push((name.to_string(), value)),
        }
    }
}

pub fn query_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

impl Paginator {
    pub fn is_none(&self) -> bool {
        matches!(self, Paginator::None)
    }

    /// The largest page this paginator asks for, when it asks for one.
    pub fn page_size(&self) -> Option<u64> {
        match self {
            Paginator::None => None,
            Paginator::Offset { page_size, .. } => Some(*page_size),
            Paginator::Page { page_size, .. }
            | Paginator::Cursor { page_size, .. }
            | Paginator::LinkHeader { page_size, .. } => *page_size,
        }
    }

    /// Parameters for the page `state` points at. `size_override` lowers the
    /// page size, for sampling.
    pub fn params(&self, state: &PageState, size_override: Option<u64>) -> PageParams {
        let mut params = PageParams::default();
        let size = |configured: Option<u64>| match (configured, size_override) {
            (Some(c), Some(o)) => Some(c.min(o)),
            (None, Some(o)) => Some(o),
            (c, None) => c,
        };
        match self {
            Paginator::None => {}
            Paginator::Offset {
                location,
                limit_param,
                offset_param,
                page_size,
                ..
            } => {
                params.add(
                    *location,
                    limit_param,
                    Value::from(size(Some(*page_size)).unwrap_or(*page_size)),
                );
                params.add(*location, offset_param, Value::from(state.offset));
            }
            Paginator::Page {
                location,
                page_param,
                start_page,
                limit_param,
                page_size,
                ..
            } => {
                params.add(*location, page_param, Value::from(start_page + state.fetched));
                if let (Some(limit), Some(n)) = (limit_param, size(*page_size)) {
                    params.add(*location, limit, Value::from(n));
                }
            }
            Paginator::Cursor {
                location,
                cursor_param,
                limit_param,
                page_size,
                ..
            } => {
                if let Some(cursor) = &state.cursor {
                    params.add(*location, cursor_param, cursor.clone());
                }
                if let (Some(limit), Some(n)) = (limit_param, size(*page_size)) {
                    params.add(*location, limit, Value::from(n));
                }
            }
            Paginator::LinkHeader { limit_param, page_size } => {
                if let Some(url) = &state.next_url {
                    params.url = Some(url.clone());
                } else if let (Some(limit), Some(n)) = (limit_param, size(*page_size)) {
                    params.query.push((limit.clone(), n.to_string()));
                }
            }
        }
        params
    }

    /// The next page, or `None` when the response says there is no more.
    pub fn next(
        &self,
        state: &PageState,
        response: &Value,
        headers: &[(String, String)],
        records: &[Value],
        requested_size: Option<u64>,
    ) -> Option<PageState> {
        if state.fetched + 1 >= MAX_PAGES_SAFETY {
            return None;
        }
        let mut next = PageState {
            fetched: state.fetched + 1,
            ..state.clone()
        };
        match self {
            Paginator::None => None,
            Paginator::Offset { total_path, .. } => {
                let got = records.len() as u64;
                if got == 0 || requested_size.is_some_and(|size| got < size) {
                    return None;
                }
                next.offset = state.offset + got;
                if let Some(total) = total_path
                    .as_deref()
                    .and_then(|p| path::select(response, p))
                    .and_then(Value::as_u64)
                {
                    if next.offset >= total {
                        return None;
                    }
                }
                Some(next)
            }
            Paginator::Page {
                total_path, start_page, ..
            } => {
                let got = records.len() as u64;
                if got == 0 || requested_size.is_some_and(|size| got < size) {
                    return None;
                }
                if let Some(total) = total_path
                    .as_deref()
                    .and_then(|p| path::select(response, p))
                    .and_then(Value::as_u64)
                {
                    let seen = (state.fetched + 1) * requested_size.unwrap_or(got).max(1);
                    if seen >= total {
                        return None;
                    }
                }
                let _ = start_page;
                Some(next)
            }
            Paginator::Cursor {
                source, has_more_path, ..
            } => {
                if let Some(more) = has_more_path.as_deref().and_then(|p| path::select(response, p)) {
                    if more == &Value::Bool(false) {
                        return None;
                    }
                }
                let cursor = match source {
                    CursorSource::Path(p) => path::select(response, p).cloned(),
                    CursorSource::LastRecord(field) => records.last().and_then(|r| path::select(r, field)).cloned(),
                };
                let cursor = cursor.filter(|c| !c.is_null() && c != &Value::String(String::new()))?;
                if records.is_empty() || state.cursor.as_ref() == Some(&cursor) {
                    return None;
                }
                next.cursor = Some(cursor);
                Some(next)
            }
            Paginator::LinkHeader { .. } => {
                let link = headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("link"))
                    .map(|(_, v)| v.as_str())?;
                next.next_url = Some(next_link(link)?);
                Some(next)
            }
        }
    }
}

/// The `rel="next"` URL of an RFC 8288 Link header.
fn next_link(header: &str) -> Option<String> {
    header.split(',').find_map(|part| {
        let mut pieces = part.split(';');
        let url = pieces.next()?.trim().strip_prefix('<')?.strip_suffix('>')?;
        pieces
            .any(|p| {
                let p = p.trim().replace(' ', "");
                p == "rel=\"next\"" || p == "rel=next"
            })
            .then(|| url.to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(yaml: &str) -> PaginatorField {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn stream_fields_merge_over_defaults() {
        let default = spec("{ type: offset, limit_param: limit, offset_param: offset, page_size: 500 }");
        let merged = merge(Some(&default), Some(&spec("{ page_size: 100 }"))).unwrap();
        let p = resolve(Some(&merged)).unwrap();
        assert_eq!(p.page_size(), Some(100));
        let none = merge(Some(&default), Some(&spec("none"))).unwrap();
        assert!(resolve(Some(&none)).unwrap().is_none());
        let replaced = merge(
            Some(&default),
            Some(&spec("{ type: cursor, cursor_param: after, cursor_path: next }")),
        )
        .unwrap();
        assert!(matches!(resolve(Some(&replaced)).unwrap(), Paginator::Cursor { .. }));
    }

    #[test]
    fn missing_fields_are_named() {
        let err = resolve(Some(&spec("{ type: offset, limit_param: limit }"))).unwrap_err();
        assert_eq!(err.field, "offset_param");
        let err = resolve(Some(&spec("{ type: cursor, cursor_param: c }"))).unwrap_err();
        assert_eq!(err.field, "cursor_path");
        assert_eq!(resolve(Some(&spec("{ page_size: 5 }"))).unwrap_err().field, "type");
    }

    #[test]
    fn offset_stops_on_a_short_page() {
        let p = resolve(Some(&spec(
            "{ type: offset, limit_param: limit, offset_param: offset, page_size: 2 }",
        )))
        .unwrap();
        let first = PageState::default();
        assert_eq!(
            p.params(&first, None).query,
            vec![("limit".into(), "2".into()), ("offset".into(), "0".into())]
        );
        let two = [json!({}), json!({})];
        let second = p.next(&first, &json!([]), &[], &two, Some(2)).unwrap();
        assert_eq!(second.offset, 2);
        assert!(p.next(&second, &json!([]), &[], &two[..1], Some(2)).is_none());
    }

    #[test]
    fn body_cursor_follows_the_response_until_null() {
        let p = resolve(Some(&spec("{ type: cursor, in: body, cursor_param: start_cursor, cursor_path: next_cursor, limit_param: limit, page_size: 5000 }"))).unwrap();
        let first = PageState::default();
        let params = p.params(&first, None);
        assert_eq!(params.body, vec![("limit".into(), json!(5000))]);
        let records = [json!({"id": 1})];
        let second = p
            .next(&first, &json!({"next_cursor": "abc"}), &[], &records, Some(5000))
            .unwrap();
        assert_eq!(p.params(&second, None).body[0], ("start_cursor".into(), json!("abc")));
        assert!(p
            .next(&second, &json!({"next_cursor": null}), &[], &records, Some(5000))
            .is_none());
    }

    #[test]
    fn cursor_from_last_record_and_has_more() {
        let p = resolve(Some(&spec(
            "{ type: cursor, cursor_param: starting_after, cursor_from_last: id, has_more_path: has_more }",
        )))
        .unwrap();
        let records = [json!({"id": "a"}), json!({"id": "b"})];
        let next = p
            .next(&PageState::default(), &json!({"has_more": true}), &[], &records, None)
            .unwrap();
        assert_eq!(next.cursor, Some(json!("b")));
        assert!(p
            .next(&next, &json!({"has_more": false}), &[], &records, None)
            .is_none());
    }

    #[test]
    fn link_header_follows_rel_next() {
        let p = resolve(Some(&spec(
            "{ type: link_header, limit_param: per_page, page_size: 100 }",
        )))
        .unwrap();
        let headers = vec![(
            "link".to_string(),
            r#"<https://api.github.com/x?page=2>; rel="next", <https://api.github.com/x?page=9>; rel="last""#
                .to_string(),
        )];
        let next = p
            .next(&PageState::default(), &json!([]), &headers, &[json!({})], Some(100))
            .unwrap();
        assert_eq!(
            p.params(&next, None).url.as_deref(),
            Some("https://api.github.com/x?page=2")
        );
        assert!(p.next(&next, &json!([]), &[], &[json!({})], Some(100)).is_none());
    }
}
