import {
  Background, BackgroundVariant, BaseEdge, Controls, Handle, MiniMap, Position, ReactFlow, useNodesState, useReactFlow,
  type Edge, type EdgeProps, type Node, type NodeProps,
} from "@xyflow/react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { NodeIcon, SourceMark, sourceTitle } from "./icons";
import { NODE_HEIGHT, NODE_WIDTH, edgeId, layout, reach } from "./layout";
import type { Graph, GraphNode, State } from "./types";

type Card = Node<{ node: GraphNode; asOf: number | undefined }, "card">;

const STATE_WORD: Record<State, string> = { ok: "ok", stale: "stale", failing: "failing", unknown: "no record" };
const KIND_WORD = { source: "source", table: "table", model: "model", external: "not described" } as const;

/** `3h ago`, measured from when the page was written, so a saved page never drifts. */
function ago(at: string | undefined, asOf: number | undefined): string | undefined {
  if (!at) return undefined;
  const then = Date.parse(at);
  if (Number.isNaN(then) || asOf === undefined) return at.replace("T", " ").replace("Z", " UTC");
  const minutes = Math.max(0, Math.round((asOf - then) / 60_000));
  if (minutes < 1) return "just now";
  if (minutes < 60) return `${minutes}m ago`;
  if (minutes < 60 * 48) return `${Math.round(minutes / 60)}h ago`;
  return `${Math.round(minutes / 1440)}d ago`;
}

function utc(at: string | undefined): string | undefined {
  return at?.replace("T", " ").replace("Z", " UTC");
}

function CardNode({ data }: NodeProps<Card>) {
  const { node, asOf } = data;
  const fresh = ago(node.freshness, asOf);
  const under =
    node.kind === "source"
      ? (sourceTitle(node.source_kind) ?? "source")
      : node.kind === "model"
        ? `${node.schema ?? ""}${node.materialized === "view" ? " · view" : ""}`
        : (node.schema ?? KIND_WORD[node.kind]);
  return (
    <div className={`card kind-${node.kind} state-${node.state}`} title={node.error ?? node.description}>
      {node.kind !== "source" && <Handle type="target" position={Position.Left} />}
      <div className="tile">
        <NodeIcon node={node} />
      </div>
      <div className="text">
        <div className="name">{node.label}</div>
        <div className="under">
          {node.kind === "table" && <SourceMark kind={node.source_kind} />}
          <span>{under}</span>
        </div>
      </div>
      <div className="status">
        <span className="dot" aria-label={STATE_WORD[node.state]} />
        {node.state === "failing" || node.state === "stale" ? (
          <span className="word">{STATE_WORD[node.state]}</span>
        ) : (
          fresh && <span className="when">{fresh}</span>
        )}
      </div>
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

type Route = Edge<{ lanes: { x: number; y: number }[] }, "route">;

/** A curve between two points that leaves and arrives level. */
function curve(x0: number, y0: number, x1: number, y1: number): string {
  const reachX = Math.max(24, (x1 - x0) / 2);
  return `C ${x0 + reachX} ${y0} ${x1 - reachX} ${y1} ${x1} ${y1}`;
}

/** An arrow that runs along its lane through every column it skips, between the nodes there. */
function RouteEdge({ sourceX, sourceY, targetX, targetY, data, markerEnd, style }: EdgeProps<Route>) {
  let path = `M ${sourceX} ${sourceY}`;
  let [x, y] = [sourceX, sourceY];
  for (const lane of data?.lanes ?? []) {
    path += ` ${curve(x, y, lane.x, lane.y)} L ${lane.x + NODE_WIDTH} ${lane.y}`;
    [x, y] = [lane.x + NODE_WIDTH, lane.y];
  }
  path += ` ${curve(x, y, targetX, targetY)}`;
  return <BaseEdge path={path} markerEnd={markerEnd} style={style} />;
}

const nodeTypes = { card: CardNode };
const edgeTypes = { route: RouteEdge };

function matches(node: GraphNode, query: string): boolean {
  const q = query.trim().toLowerCase();
  if (!q) return true;
  const text = [node.id, node.label, node.schema, node.description, node.source, node.pipeline, node.source_kind]
    .concat(node.columns?.map((c) => c.name) ?? [])
    .filter(Boolean)
    .join(" ")
    .toLowerCase();
  return q.split(/\s+/).every((word) => text.includes(word));
}

export function App({ graph }: { graph: Graph }) {
  const asOf = graph.generated_at ? Date.parse(graph.generated_at) : undefined;
  const byId = useMemo(() => new Map(graph.nodes.map((n) => [n.id, n])), [graph]);
  const placement = useMemo(() => layout(graph), [graph]);
  const initial = useMemo<Card[]>(() => {
    return graph.nodes.map((node) => ({
      id: node.id,
      type: "card",
      position: placement.nodes.get(node.id) ?? { x: 0, y: 0 },
      data: { node, asOf },
      width: NODE_WIDTH,
      height: NODE_HEIGHT,
    }));
  }, [graph, placement, asOf]);
  const [placed, , onNodesChange] = useNodesState<Card>(initial);
  const [selected, setSelected] = useState<string | undefined>(graph.focus);
  const [query, setQuery] = useState("");
  const [only, setOnly] = useState<State | undefined>();
  const flow = useReactFlow();
  const search = useRef<HTMLInputElement>(null);

  // What stays lit: the selected node's whole path, or what a failing or stale
  // node reaches downstream, narrowed by the search.
  const lit = useMemo(() => {
    let set: Set<string> | undefined;
    if (selected && byId.has(selected)) {
      set = new Set([...reach(graph, [selected], "up"), ...reach(graph, [selected], "down")]);
    } else if (only) {
      set = reach(graph, graph.nodes.filter((n) => n.state === only).map((n) => n.id), "down");
    }
    if (query.trim()) {
      const found = new Set(graph.nodes.filter((n) => matches(n, query)).map((n) => n.id));
      set = set ? new Set([...set].filter((id) => found.has(id))) : found;
    }
    return set;
  }, [graph, byId, selected, only, query]);

  const nodes = useMemo(
    () =>
      placed.map((n) => ({
        ...n,
        className: [lit && !lit.has(n.id) ? "dim" : "", n.id === selected ? "chosen" : ""].join(" ").trim(),
      })),
    [placed, lit, selected],
  );
  const edges = useMemo<Route[]>(
    () =>
      graph.edges.map((e) => {
        const on = lit ? lit.has(e.from) && lit.has(e.to) : false;
        const broken = byId.get(e.from)?.state === "failing";
        return {
          id: edgeId(e.from, e.to),
          type: "route" as const,
          data: { lanes: placement.lanes.get(edgeId(e.from, e.to)) ?? [] },
          source: e.from,
          target: e.to,
          className: [lit ? (on ? "on" : "off") : "", broken ? "broken" : ""].join(" ").trim(),
          animated: on && Boolean(selected),
        };
      }),
    [graph, placement, lit, byId, selected],
  );

  // `beside` leaves room for the panel, so nothing lit ends up under it.
  const show = useCallback(
    (ids: string[], beside: boolean) => {
      if (ids.length === 0) return;
      const wide = window.innerWidth > 860;
      flow.fitView({
        nodes: ids.map((id) => ({ id })),
        duration: 450,
        maxZoom: 1.15,
        padding: { top: "96px", bottom: "56px", left: "56px", right: beside && wide ? "404px" : "56px" },
      });
    },
    [flow],
  );
  const choose = useCallback(
    (id: string | undefined) => {
      setSelected(id);
      if (id) show([...reach(graph, [id], "up"), ...reach(graph, [id], "down")], true);
    },
    [graph, show],
  );

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "/" && document.activeElement !== search.current) {
        event.preventDefault();
        search.current?.focus();
      }
      if (event.key === "Escape") {
        setSelected(undefined);
        setQuery("");
        setOnly(undefined);
        search.current?.blur();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const node = selected ? byId.get(selected) : undefined;
  const upstream = node ? graph.edges.filter((e) => e.to === node.id).map((e) => e.from) : [];
  const downstream = node ? graph.edges.filter((e) => e.from === node.id).map((e) => e.to) : [];
  const { counts } = graph;

  const toggle = (state: State) => {
    setSelected(undefined);
    const next = only === state ? undefined : state;
    setOnly(next);
    if (next) show([...reach(graph, graph.nodes.filter((n) => n.state === next).map((n) => n.id), "down")], false);
  };

  return (
    <div className="page">
      <div className="beam" aria-hidden="true" />
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        onNodesChange={onNodesChange}
        onNodeClick={(_, n) => choose(n.id)}
        onPaneClick={() => setSelected(undefined)}
        nodesConnectable={false}
        colorMode="dark"
        fitView
        fitViewOptions={{ padding: { top: "96px", bottom: "56px", left: "56px", right: graph.focus ? "404px" : "56px" }, maxZoom: 1.1 }}
        minZoom={0.08}
        maxZoom={2}
        onlyRenderVisibleElements={graph.nodes.length > 300}
      >
        <Background variant={BackgroundVariant.Dots} gap={22} size={1} color="rgba(244,240,232,0.07)" />
        <Controls showInteractive={false} position="bottom-left" />
        <MiniMap
          pannable
          zoomable
          position="bottom-right"
          bgColor="#0a0a09"
          maskColor="rgba(5,5,5,0.72)"
          nodeBorderRadius={3}
          nodeColor={(n) => {
            const state = byId.get(n.id)?.state;
            return state === "failing" ? "#ef5a4c" : state === "stale" ? "#e0a43a" : "#5c5952";
          }}
        />
      </ReactFlow>
      <div className="grain" aria-hidden="true" />

      <header className="bar">
        <div className="brand">
          <span className="wordmark">haul</span>
          <span className="what">lineage</span>
          <span className="where" title={graph.location}>
            {graph.location}
          </span>
        </div>
        <div className="tools">
          <span className="count">
            <b>{counts.sources}</b> sources
          </span>
          <span className="count">
            <b>{counts.tables}</b> tables
          </span>
          <span className="count">
            <b>{counts.models}</b> models
          </span>
          {counts.failing > 0 && (
            <button type="button" className={`chip failing ${only === "failing" ? "active" : ""}`} onClick={() => toggle("failing")}>
              <span className="dot" /> {counts.failing} failing
            </button>
          )}
          {counts.stale > 0 && (
            <button type="button" className={`chip stale ${only === "stale" ? "active" : ""}`} onClick={() => toggle("stale")}>
              <span className="dot" /> {counts.stale} stale
            </button>
          )}
          <label className="search">
            <input
              ref={search}
              value={query}
              placeholder="Search tables and columns"
              onChange={(e) => setQuery(e.target.value)}
              onKeyDown={(e) => {
                if (e.key !== "Enter") return;
                const first = graph.nodes.find((n) => matches(n, query));
                if (first) {
                  setQuery("");
                  choose(first.id);
                }
              }}
            />
            <kbd>/</kbd>
          </label>
        </div>
      </header>

      {node && (
        <aside className="panel">
          <button type="button" className="close" onClick={() => setSelected(undefined)} aria-label="Close">
            ×
          </button>
          <div className="eyebrow">
            <NodeIcon node={node} size={14} />
            <span>
              {node.kind === "source" ? (sourceTitle(node.source_kind) ?? "source") : KIND_WORD[node.kind]}
              {node.materialized ? ` · ${node.materialized}` : ""}
            </span>
          </div>
          <h1>{node.label}</h1>
          {node.schema && <div className="schema">{node.schema}</div>}
          <div className={`state state-${node.state}`}>
            <span className="dot" />
            {node.state === "ok" && (node.kind === "model" ? "Built since the last sync upstream" : "Synced")}
            {node.state === "stale" && "Built before the last sync upstream"}
            {node.state === "failing" && "The last run did not land"}
            {node.state === "unknown" &&
              (node.kind === "external" ? "haul did not write this" : node.kind === "model" ? "No build on record" : "No sync on record")}
          </div>
          {node.error && <pre className="error">{node.error}</pre>}
          {node.state === "failing" && node.pipeline && <code className="fix">haul sync {node.pipeline}</code>}
          {node.state === "stale" && <code className="fix">haul build -s {node.label}</code>}
          {node.description && <p className="about">{node.description}</p>}
          <dl>
            {node.source && (
              <>
                <dt>Source</dt>
                <dd>
                  <button type="button" onClick={() => choose(`source:${node.source}`)}>
                    {node.source}
                  </button>
                </dd>
              </>
            )}
            {node.pipeline && (
              <>
                <dt>Pipeline</dt>
                <dd>{node.pipeline}</dd>
              </>
            )}
            {node.freshness && (
              <>
                <dt>{node.kind === "model" ? "Data as of" : "Last synced"}</dt>
                <dd>{utc(node.freshness)}</dd>
              </>
            )}
            {node.built_at && (
              <>
                <dt>Last built</dt>
                <dd>{utc(node.built_at)}</dd>
              </>
            )}
          </dl>
          {[
            ["Reads", upstream],
            ["Read by", downstream],
          ].map(([title, ids]) =>
            (ids as string[]).length > 0 ? (
              <section key={title as string}>
                <h2>
                  {title as string} <span>{(ids as string[]).length}</span>
                </h2>
                <ul className="links">
                  {(ids as string[]).map((id) => (
                    <li key={id}>
                      <button type="button" onClick={() => choose(id)}>
                        <span className={`dot state-${byId.get(id)?.state ?? "unknown"}`} />
                        {id.replace(/^source:/, "")}
                      </button>
                    </li>
                  ))}
                </ul>
              </section>
            ) : null,
          )}
          {node.columns && node.columns.length > 0 && (
            <section>
              <h2>
                Columns <span>{node.columns.length}</span>
              </h2>
              <ul className="columns">
                {node.columns.map((column) => (
                  <li key={column.name} className={column.system ? "system" : ""}>
                    <div className="row">
                      <span className="col">{column.name}</span>
                      {column.primary_key && <span className="tag">key</span>}
                      {column.pii && <span className="tag pii">{column.pii}</span>}
                      {column.unit && <span className="tag">{column.unit}</span>}
                      <span className="type">{column.data_type.toLowerCase()}</span>
                    </div>
                    {column.description && <div className="desc">{column.description}</div>}
                    {column.refers_to && <div className="desc">→ {column.refers_to}</div>}
                  </li>
                ))}
              </ul>
            </section>
          )}
        </aside>
      )}
      {graph.nodes.length === 0 && (
        <div className="empty">
          <b>Nothing to draw yet.</b>
          <span>Run haul sync and haul build, then write this page again.</span>
        </div>
      )}
    </div>
  );
}
