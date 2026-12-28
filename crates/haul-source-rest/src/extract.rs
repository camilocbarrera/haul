//! Reading a stream: fan out over parent records, split filter ranges into
//! windows, walk pages, stop ordered walks at the saved cursor, shape records
//! into rows, and emit Arrow batches per table.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use haul_core::config::resolve_placeholders;
use haul_core::error::{HaulError, Result};
use haul_core::json::JsonTableBuilder;
use haul_core::schema::Column;
use haul_core::source::{BatchStream, SourceBatch, guarded};
use haul_core::state::CursorValue;
use serde_json::{Map, Value};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::http::client::{Call, Client, RateLimiter, Reply};
use crate::manifest::{CompiledStream, Connector, HttpMethod, Incremental};
use crate::metrics::Metrics;
use crate::paginate::{PageState, query_text};
use crate::path;
use crate::records::{self, cursor_of, render_cursor};
use crate::template::{self, Vars};

/// Everything shared by the reads of one source.
pub(crate) struct Runtime {
    pub connector: Connector,
    pub client: Client,
    pub metrics: Arc<Metrics>,
    /// Limiters of the streams that set their own `rate_limit`.
    pub limiters: HashMap<String, RateLimiter>,
    /// The connector's limiter, shared by every other stream.
    pub shared_limiter: RateLimiter,
    /// False when replaying: secrets in stream headers may be unresolvable.
    pub live: bool,
}

impl Runtime {
    pub(crate) fn stream(&self, name: &str) -> Result<&CompiledStream> {
        self.connector.stream(name).ok_or_else(|| {
            let known: Vec<&str> = self.connector.streams.keys().map(String::as_str).collect();
            HaulError::validation(format!("connector {} has no stream {name:?}", self.connector.name))
                .with_fix(format!("Streams: {}.", known.join(", ")))
        })
    }

    fn limiter(&self, stream: &str) -> &RateLimiter {
        self.limiters.get(stream).unwrap_or(&self.shared_limiter)
    }
}

/// One read of one stream.
#[derive(Debug, Clone)]
pub(crate) struct ExtractPlan {
    pub stream: String,
    /// Child tables to emit; others are dropped.
    pub children: Vec<String>,
    /// Saved cursor. `None` reads everything.
    pub cursor: Option<CursorValue>,
    pub row_limit: Option<usize>,
    /// Pages per parent and window, for sampling.
    pub max_pages: Option<u64>,
    /// Parent records to fan out over, for sampling.
    pub parent_limit: Option<usize>,
    pub batch_rows: usize,
    pub now: DateTime<Utc>,
    /// Known columns per table, so batches keep a stable shape.
    pub seeds: HashMap<String, Vec<Column>>,
}

pub(crate) fn spawn(runtime: Arc<Runtime>, plan: ExtractPlan) -> BatchStream {
    let (tx, rx) = mpsc::channel::<Result<SourceBatch>>(4);
    tokio::spawn(async move {
        if let Err(e) = guarded(run(&runtime, &plan, &tx)).await
            && !is_closed(&e)
        {
            let _ = tx.send(Err(e)).await;
        }
    });
    Box::pin(ReceiverStream::new(rx))
}

const CLOSED: &str = "reader closed";

fn is_closed(e: &HaulError) -> bool {
    e.message == CLOSED
}

async fn run(rt: &Runtime, plan: &ExtractPlan, tx: &mpsc::Sender<Result<SourceBatch>>) -> Result<()> {
    let stream = rt.stream(&plan.stream)?;
    let mut sink = Sink::new(stream, plan, tx.clone());

    let parents: Option<Vec<Value>> = match &stream.parent {
        Some(parent) => Some(parent_records(rt, parent, &stream.name, plan.parent_limit, plan.now).await?),
        None => None,
    };
    let windows = windows(stream, plan.cursor.as_ref(), plan.now);
    let stop_at = match (&stream.incremental, &plan.cursor) {
        (Some(Incremental::OrderedWalk { lookback, .. }), Some(saved)) => Some(subtract(saved, *lookback)),
        _ => None,
    };

    let mut root_rows = 0usize;
    let reached_limit = |rows: usize| plan.row_limit.is_some_and(|limit| rows >= limit);

    match parents {
        // One page at a time, straight into the sink: memory stays flat no
        // matter how large the stream is.
        None => {
            'windows: for window in &windows {
                let mut walker = PageWalker::new(rt, stream, None, window, plan.max_pages, &stream.name, plan.now);
                while let Some(page) = walker.next_page().await? {
                    let (rows, reached_saved_cursor) = keep_newer(stream, stop_at.as_ref(), page);
                    for shaped in rows {
                        sink.push(shaped);
                        root_rows += 1;
                        sink.flush_full().await?;
                        if reached_limit(root_rows) {
                            break 'windows;
                        }
                    }
                    if reached_saved_cursor {
                        walker.stop();
                    }
                }
            }
        }
        // One request series per parent record, `concurrency` at a time. The
        // rate limiter still spaces every request, so parallelism only removes
        // waiting on latency, never exceeds the API's budget.
        Some(parents) => {
            // Each future owns its parent record; borrowing it from the list
            // trips a higher-ranked lifetime limit inside the spawned task.
            let windows = &windows;
            let stop_at = stop_at.as_ref();
            let mut per_parent = futures::stream::iter(parents)
                .map(|parent| async move { read_parent(rt, stream, &parent, windows, plan, stop_at).await })
                .buffer_unordered(stream.concurrency.max(1));
            'parents: while let Some(rows) = per_parent.next().await {
                for shaped in rows? {
                    sink.push(shaped);
                    root_rows += 1;
                    sink.flush_full().await?;
                    if reached_limit(root_rows) {
                        break 'parents;
                    }
                }
            }
        }
    }
    sink.flush_all().await
}

/// Every row one parent record produces, across windows and pages.
async fn read_parent(
    rt: &Runtime,
    stream: &CompiledStream,
    parent: &Value,
    windows: &[Window],
    plan: &ExtractPlan,
    stop_at: Option<&CursorValue>,
) -> Result<Vec<records::Shaped>> {
    rt.metrics.parent_call(&stream.name);
    let mut out = Vec::new();
    for window in windows {
        let mut walker = PageWalker::new(rt, stream, Some(parent), window, plan.max_pages, &stream.name, plan.now);
        while let Some(page) = walker.next_page().await? {
            let (rows, reached_saved_cursor) = keep_newer(stream, stop_at, page);
            out.extend(rows);
            if reached_saved_cursor {
                walker.stop();
            }
            if plan.row_limit.is_some_and(|limit| out.len() >= limit) {
                return Ok(out);
            }
        }
    }
    Ok(out)
}

/// Shapes a page and, for ordered walks, drops records older than the saved
/// cursor. The flag says the walk has reached data it already has.
fn keep_newer(
    stream: &CompiledStream,
    stop_at: Option<&CursorValue>,
    page: Vec<Value>,
) -> (Vec<records::Shaped>, bool) {
    let mut reached_saved_cursor = false;
    let rows = page
        .into_iter()
        .map(|record| records::shape(stream, record))
        .filter(|shaped| {
            let (Some(Incremental::OrderedWalk { cursor, .. }), Some(stop)) = (&stream.incremental, stop_at) else {
                return true;
            };
            let older = cursor_of(&shaped.root, cursor, &stream.timestamps)
                .and_then(|value| value.compare(stop))
                .is_some_and(|o| o == std::cmp::Ordering::Less);
            reached_saved_cursor |= older;
            !older
        })
        .collect();
    (rows, reached_saved_cursor)
}

fn subtract(value: &CursorValue, by: std::time::Duration) -> CursorValue {
    let by = chrono::Duration::from_std(by).unwrap_or_default();
    match value {
        CursorValue::Instant(t) => CursorValue::Instant(*t - by),
        CursorValue::Timestamp(t) => CursorValue::Timestamp(*t - by),
        other => other.clone(),
    }
}

/// A range of the filter cursor for one pass over the pages.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Window {
    pub start: Option<Value>,
    pub end: Option<Value>,
}

/// More windows than this collapse into one, so a tiny window on a long
/// history cannot turn into millions of requests.
const MAX_WINDOWS: usize = 10_000;

pub(crate) fn windows(stream: &CompiledStream, cursor: Option<&CursorValue>, now: DateTime<Utc>) -> Vec<Window> {
    let Some(Incremental::Filter {
        format,
        start,
        window,
        lookback,
        ..
    }) = &stream.incremental
    else {
        return vec![Window::default()];
    };
    let from = cursor
        .map(|c| subtract(c, *lookback))
        .or_else(|| start.map(CursorValue::Instant));
    let end = render_cursor(&CursorValue::Instant(now), *format);

    if let (Some(CursorValue::Instant(from_t)), Some(size)) = (&from, window) {
        let step = chrono::Duration::from_std(*size).unwrap_or_default();
        if step > chrono::Duration::zero() {
            let spans = (now - *from_t).num_milliseconds().max(0) / step.num_milliseconds().max(1);
            let count = usize::try_from(spans).unwrap_or(usize::MAX).saturating_add(1);
            if count <= MAX_WINDOWS {
                let mut out = Vec::with_capacity(count);
                let mut lo = *from_t;
                while lo < now {
                    let hi = (lo + step).min(now);
                    out.push(Window {
                        start: Some(render_cursor(&CursorValue::Instant(lo), *format)),
                        end: Some(render_cursor(&CursorValue::Instant(hi), *format)),
                    });
                    lo = hi;
                }
                if !out.is_empty() {
                    return out;
                }
            }
        }
    }
    vec![Window {
        start: from.map(|c| render_cursor(&c, *format)),
        end: Some(end),
    }]
}

/// Fetches every record of a parent stream, for fan-out. Records get the
/// parent's `derive` columns so children can template them.
async fn parent_records(
    rt: &Runtime,
    parent: &str,
    on_behalf_of: &str,
    limit: Option<usize>,
    now: DateTime<Utc>,
) -> Result<Vec<Value>> {
    let parent_stream = rt.stream(parent)?;
    if let Some(grandparent) = parent_stream.parent.as_deref() {
        return Box::pin(nested_parent_records(
            rt,
            parent_stream,
            grandparent,
            on_behalf_of,
            limit,
            now,
        ))
        .await;
    }
    let window = Window::default();
    let mut walker = PageWalker::new(rt, parent_stream, None, &window, None, on_behalf_of, now);
    let mut out = Vec::new();
    while let Some(page) = walker.next_page().await? {
        for record in page {
            let row = records::shape(parent_stream, record).root;
            out.push(Value::Object(row));
            if limit.is_some_and(|l| out.len() >= l) {
                return Ok(out);
            }
        }
    }
    Ok(out)
}

async fn nested_parent_records(
    rt: &Runtime,
    stream: &CompiledStream,
    grandparent: &str,
    on_behalf_of: &str,
    limit: Option<usize>,
    now: DateTime<Utc>,
) -> Result<Vec<Value>> {
    let grandparents = Box::pin(parent_records(rt, grandparent, on_behalf_of, None, now)).await?;
    let window = Window::default();
    let mut out = Vec::new();
    for gp in &grandparents {
        let mut walker = PageWalker::new(rt, stream, Some(gp), &window, None, on_behalf_of, now);
        while let Some(page) = walker.next_page().await? {
            for record in page {
                out.push(Value::Object(records::shape(stream, record).root));
                if limit.is_some_and(|l| out.len() >= l) {
                    return Ok(out);
                }
            }
        }
    }
    Ok(out)
}

/// Steps through the pages of one stream for one parent and one window.
struct PageWalker<'a> {
    rt: &'a Runtime,
    stream: &'a CompiledStream,
    parent: Option<&'a Value>,
    window: &'a Window,
    state: Option<PageState>,
    max_pages: Option<u64>,
    metrics_name: &'a str,
    now: DateTime<Utc>,
}

impl<'a> PageWalker<'a> {
    fn new(
        rt: &'a Runtime,
        stream: &'a CompiledStream,
        parent: Option<&'a Value>,
        window: &'a Window,
        max_pages: Option<u64>,
        metrics_name: &'a str,
        now: DateTime<Utc>,
    ) -> Self {
        let max_pages = match (max_pages, stream.max_pages) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        Self {
            rt,
            stream,
            parent,
            window,
            state: Some(PageState::default()),
            max_pages,
            metrics_name,
            now,
        }
    }

    fn stop(&mut self) {
        self.state = None;
    }

    async fn next_page(&mut self) -> Result<Option<Vec<Value>>> {
        let Some(state) = self.state.take() else {
            return Ok(None);
        };
        let stream = self.stream;
        let vars = Vars {
            parent: self.parent,
            incremental_start: self.window.start.clone(),
            incremental_end: self.window.end.clone(),
            now: Some(Value::String(
                self.now.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            )),
        };
        let page_params = stream.paginator.params(&state, None);

        let mut query = Vec::new();
        for (name, value) in &stream.params {
            if let Some(rendered) = template::render_value(value, &vars)? {
                query.push((name.clone(), query_text(&rendered)));
            }
        }
        query.extend(page_params.query);

        let body = if stream.method == HttpMethod::Post || stream.body.is_some() || !page_params.body.is_empty() {
            let mut object = match stream.body.as_ref() {
                Some(b) => match template::render_value(b, &vars)? {
                    Some(Value::Object(map)) => map,
                    Some(_) => {
                        return Err(
                            HaulError::validation(format!("stream {} body must be an object", stream.name))
                                .with_fix("Write `body` as a YAML mapping."),
                        );
                    }
                    None => Map::new(),
                },
                None => Map::new(),
            };
            for (name, value) in page_params.body {
                path::set(&mut object, &name, value);
            }
            Some(Value::Object(object))
        } else {
            None
        };

        let mut headers = Vec::new();
        for (name, value) in &stream.headers {
            let rendered = template::render_str(value, &vars)?;
            match resolve_placeholders(&rendered) {
                Ok(resolved) => headers.push((name.clone(), resolved)),
                Err(e) if self.rt.live => return Err(e),
                Err(_) => {}
            }
        }

        let reply = self
            .rt
            .client
            .call(Call {
                stream: self.metrics_name,
                method: stream.method.as_str(),
                path: template::render_str(&stream.path, &vars)?,
                query,
                body,
                headers,
                url: page_params.url,
                on_status: &stream.on_status,
                limiter: self.rt.limiter(&stream.name),
            })
            .await?;

        let (value, response_headers) = match reply {
            Reply::Skipped => return Ok(Some(Vec::new())),
            Reply::Json { value, headers } => (value, headers),
        };
        let records: Vec<Value> = match path::select(&value, &stream.records) {
            Some(Value::Array(items)) => items.clone(),
            Some(Value::Null) | None => Vec::new(),
            Some(other) => vec![other.clone()],
        };
        self.rt.metrics.page(self.metrics_name, records.len());

        let fetched = state.fetched + 1;
        let under_cap = self.max_pages.is_none_or(|max| fetched < max);
        if under_cap {
            self.state = stream.paginator.next(
                &state,
                &value,
                &response_headers,
                &records,
                stream.paginator.page_size(),
            );
        }
        Ok(Some(records))
    }
}

/// Buffers rows per table and sends batches.
struct Sink {
    tx: mpsc::Sender<Result<SourceBatch>>,
    batch_rows: usize,
    root: (String, JsonTableBuilder),
    /// Aligned with the stream's flatten rules; `None` for children not
    /// requested.
    children: Vec<Option<(String, JsonTableBuilder)>>,
}

impl Sink {
    fn new(stream: &CompiledStream, plan: &ExtractPlan, tx: mpsc::Sender<Result<SourceBatch>>) -> Self {
        let builder = |table: &str| {
            let seeds = plan.seeds.get(table).cloned().unwrap_or_default();
            JsonTableBuilder::with_columns(stream.timestamps.clone(), &seeds)
        };
        // Seeds from discovery fix column order and types; values observed
        // during the read widen them. Nothing is declared here, so a key's
        // type comes from its values, never from a guess.
        let root = builder(&stream.name);
        let children = stream
            .flatten
            .iter()
            .map(|rule| {
                plan.children
                    .contains(&rule.table)
                    .then(|| (rule.table.clone(), builder(&rule.table)))
            })
            .collect();
        Self {
            tx,
            batch_rows: plan.batch_rows.max(1),
            root: (stream.name.clone(), root),
            children,
        }
    }

    fn push(&mut self, shaped: records::Shaped) {
        self.root.1.push(shaped.root);
        for (index, row) in shaped.children {
            if let Some(Some((_, builder))) = self.children.get_mut(index) {
                builder.push(row);
            }
        }
    }

    async fn flush_full(&mut self) -> Result<()> {
        if self.root.1.len() >= self.batch_rows {
            send(&self.tx, &self.root.0, &mut self.root.1).await?;
        }
        for (table, builder) in self.children.iter_mut().flatten() {
            if builder.len() >= self.batch_rows {
                send(&self.tx, table, builder).await?;
            }
        }
        Ok(())
    }

    async fn flush_all(&mut self) -> Result<()> {
        send(&self.tx, &self.root.0, &mut self.root.1).await?;
        for (table, builder) in self.children.iter_mut().flatten() {
            send(&self.tx, table, builder).await?;
        }
        Ok(())
    }
}

async fn send(tx: &mpsc::Sender<Result<SourceBatch>>, table: &str, builder: &mut JsonTableBuilder) -> Result<()> {
    if let Some(batch) = builder.finish()? {
        tx.send(Ok(SourceBatch {
            table: table.to_string(),
            batch,
        }))
        .await
        .map_err(|_| HaulError::internal(CLOSED))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{Manifest, compile};

    fn stream(incremental: &str) -> CompiledStream {
        let yaml = format!(
            "version: 1\nname: t\nbase_url: https://x.test\nstreams:\n  events:\n    path: /events\n    primary_key: id\n    method: POST\n    body: {{ range: {{ start: \"{{incremental.start}}\", end: \"{{incremental.end}}\" }} }}\n    incremental: {incremental}\n"
        );
        let (c, v) = compile(&Manifest::parse(&yaml).unwrap());
        assert!(v.is_ok(), "{v:?}");
        c.unwrap().streams.shift_remove("events").unwrap()
    }

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn filter_windows_split_from_cursor_to_now() {
        let s = stream("{ mode: filter, cursor: timestamp, format: epoch_ms, window: 12h }");
        let now = at("2024-01-02T00:00:00Z");
        let w = windows(&s, Some(&CursorValue::Instant(at("2024-01-01T00:00:00Z"))), now);
        assert_eq!(w.len(), 2);
        assert_eq!(w[0].start, Some(Value::from(1_704_067_200_000i64)));
        assert_eq!(w[1].end, Some(Value::from(1_704_153_600_000i64)));
    }

    #[test]
    fn first_filter_run_without_start_has_no_lower_bound() {
        let s = stream("{ mode: filter, cursor: timestamp, format: iso8601 }");
        let w = windows(&s, None, at("2024-01-02T00:00:00Z"));
        assert_eq!(
            w,
            vec![Window {
                start: None,
                end: Some(Value::from("2024-01-02T00:00:00Z"))
            }]
        );
    }
}
