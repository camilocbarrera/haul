import type { Graph } from "./types";

export const NODE_WIDTH = 252;
export const NODE_HEIGHT = 62;
const COLUMN = NODE_WIDTH + 132;
const GAP = 18;
const LANE = 10;

export interface Placement {
  /** Each node's top left corner. */
  nodes: Map<string, { x: number; y: number }>;
  /** For an arrow that skips columns: the lane it runs along in each column it crosses. */
  lanes: Map<string, { x: number; y: number }[]>;
}

export const edgeId = (from: string, to: string) => `${from}->${to}`;

/**
 * Left to right, in the order data moves, one column per step: sources, the
 * tables they land, then models by how many models sit between them and a
 * table. Within a column, a node sits as close as it can to what it is joined
 * to. An arrow that skips a column gets a lane of its own in it, so it runs
 * between the nodes there and never behind one.
 */
export function layout(graph: Graph): Placement {
  const kind = new Map(graph.nodes.map((n) => [n.id, n.kind]));
  const parents = new Map<string, string[]>(graph.nodes.map((n) => [n.id, []]));
  for (const edge of graph.edges) parents.get(edge.to)?.push(edge.from);

  const rank = new Map<string, number>();
  const rankOf = (id: string, seen: Set<string>): number => {
    const known = rank.get(id);
    if (known !== undefined) return known;
    let value = 1;
    if (kind.get(id) === "source") value = 0;
    else if (kind.get(id) === "model" && !seen.has(id)) {
      seen.add(id);
      value = 2;
      for (const parent of parents.get(id) ?? []) value = Math.max(value, rankOf(parent, seen) + 1);
    }
    rank.set(id, value);
    return value;
  };
  for (const node of graph.nodes) rankOf(node.id, new Set());

  // Slots: every node, and one lane per column an arrow passes through.
  const height = new Map<string, number>(graph.nodes.map((n) => [n.id, NODE_HEIGHT]));
  const up = new Map<string, string[]>(graph.nodes.map((n) => [n.id, []]));
  const down = new Map<string, string[]>(graph.nodes.map((n) => [n.id, []]));
  const through = new Map<string, string[]>();
  const link = (from: string, to: string) => {
    down.get(from)?.push(to);
    up.get(to)?.push(from);
  };
  for (const edge of graph.edges) {
    const from = rank.get(edge.from);
    const to = rank.get(edge.to);
    if (from === undefined || to === undefined) continue;
    let last = edge.from;
    const lanes: string[] = [];
    for (let at = from + 1; at < to; at++) {
      const lane = `lane:${edgeId(edge.from, edge.to)}:${at}`;
      rank.set(lane, at);
      height.set(lane, LANE);
      up.set(lane, []);
      down.set(lane, []);
      link(last, lane);
      lanes.push(lane);
      last = lane;
    }
    link(last, edge.to);
    if (lanes.length > 0) through.set(edgeId(edge.from, edge.to), lanes);
  }

  const columns: string[][] = [];
  for (const [id, at] of rank) (columns[at] ??= []).push(id);
  for (let i = 0; i < columns.length; i++) columns[i] ??= [];

  // Order each column by where its neighbours sit, sweeping both ways.
  const index = new Map<string, number>();
  for (const column of columns) column.forEach((id, i) => index.set(id, i));
  const mean = (ids: string[], of: Map<string, number>): number | undefined => {
    const values = ids.map((id) => of.get(id)).filter((v): v is number => v !== undefined);
    return values.length > 0 ? values.reduce((a, b) => a + b, 0) / values.length : undefined;
  };
  for (let sweep = 0; sweep < 8; sweep++) {
    const forward = sweep % 2 === 0;
    const order = forward ? [...columns.keys()] : [...columns.keys()].reverse();
    for (const c of order) {
      const column = columns[c] ?? [];
      const weight = new Map(
        column.map((id, i) => [id, mean((forward ? up : down).get(id) ?? [], index) ?? index.get(id) ?? i]),
      );
      column.sort((a, b) => (weight.get(a) ?? 0) - (weight.get(b) ?? 0));
      column.forEach((id, i) => index.set(id, i));
    }
  }

  // Then heights, by each slot's centre: pulled toward its neighbours, never overlapping.
  const centre = new Map<string, number>();
  const step = (above: string, below: string) => ((height.get(above) ?? 0) + (height.get(below) ?? 0)) / 2 + GAP;
  for (const column of columns) {
    let at = 0;
    column.forEach((id, i) => {
      if (i > 0) at += step(column[i - 1] as string, id);
      centre.set(id, at);
    });
    const shift = at / 2;
    for (const id of column) centre.set(id, (centre.get(id) ?? 0) - shift);
  }
  const settle = (column: string[], towards: Map<string, string[]>) => {
    const wanted = column.map((id) => mean(towards.get(id) ?? [], centre) ?? centre.get(id) ?? 0);
    const placed: number[] = [];
    wanted.forEach((want, i) =>
      placed.push(i === 0 ? want : Math.max(want, (placed[i - 1] ?? 0) + step(column[i - 1] as string, column[i] as string))),
    );
    const drift = placed.reduce((sum, at, i) => sum + at - (wanted[i] ?? 0), 0) / Math.max(placed.length, 1);
    column.forEach((id, i) => centre.set(id, (placed[i] ?? 0) - drift));
  };
  for (let pass = 0; pass < 6; pass++) {
    for (let c = 1; c < columns.length; c++) settle(columns[c] ?? [], up);
    for (let c = columns.length - 2; c >= 0; c--) settle(columns[c] ?? [], down);
  }

  const nodes = new Map<string, { x: number; y: number }>();
  for (const node of graph.nodes) {
    nodes.set(node.id, { x: (rank.get(node.id) ?? 0) * COLUMN, y: (centre.get(node.id) ?? 0) - NODE_HEIGHT / 2 });
  }
  const lanes = new Map<string, { x: number; y: number }[]>();
  for (const [edge, ids] of through) {
    lanes.set(edge, ids.map((id) => ({ x: (rank.get(id) ?? 0) * COLUMN, y: centre.get(id) ?? 0 })));
  }
  return { nodes, lanes };
}

/** Everything upstream (or downstream) of the given nodes, themselves included. */
export function reach(graph: Graph, from: Iterable<string>, direction: "up" | "down"): Set<string> {
  const next = new Map<string, string[]>();
  for (const edge of graph.edges) {
    const [here, there] = direction === "down" ? [edge.from, edge.to] : [edge.to, edge.from];
    const list = next.get(here);
    if (list) list.push(there);
    else next.set(here, [there]);
  }
  const seen = new Set<string>(from);
  const pending = [...seen];
  while (pending.length > 0) {
    const at = pending.pop() as string;
    for (const there of next.get(at) ?? []) {
      if (!seen.has(there)) {
        seen.add(there);
        pending.push(there);
      }
    }
  }
  return seen;
}
