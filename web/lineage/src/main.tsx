import { ReactFlowProvider } from "@xyflow/react";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "@xyflow/react/dist/style.css";
import "./styles.css";
import { App } from "./App";
import type { Graph } from "./types";

/** The graph `haul lineage` wrote into the page; a sample when the page runs under `pnpm dev`. */
async function load(): Promise<Graph> {
  const text = document.getElementById("haul-lineage")?.textContent ?? "";
  if (import.meta.env.DEV && text.startsWith("__")) return (await import("./sample")).sample;
  return JSON.parse(text) as Graph;
}

const root = document.getElementById("root");
if (root) {
  load().then((graph) => {
    createRoot(root).render(
      <StrictMode>
        <ReactFlowProvider>
          <App graph={graph} />
        </ReactFlowProvider>
      </StrictMode>,
    );
  });
}
