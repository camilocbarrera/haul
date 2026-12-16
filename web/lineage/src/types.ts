export type Kind = "source" | "table" | "model" | "external";
export type State = "ok" | "stale" | "failing" | "unknown";

export interface Column {
  name: string;
  data_type: string;
  description?: string;
  pii?: string;
  unit?: string;
  format?: string;
  values?: string[];
  refers_to?: string;
  primary_key?: boolean;
  system?: boolean;
}

export interface GraphNode {
  id: string;
  kind: Kind;
  label: string;
  schema?: string;
  source_kind?: string;
  source?: string;
  pipeline?: string;
  materialized?: "table" | "view";
  description?: string;
  state: State;
  error?: string;
  freshness?: string;
  built_at?: string;
  columns?: Column[];
}

export interface Graph {
  location: string;
  focus?: string;
  generated_at?: string;
  counts: { sources: number; tables: number; models: number; failing: number; stale: number };
  nodes: GraphNode[];
  edges: { from: string; to: string }[];
}
