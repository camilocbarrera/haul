import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";
import { viteSingleFile } from "vite-plugin-singlefile";

// One self-contained file: the binary embeds it, and the page it writes opens
// from disk, from a pull request artifact or from any static host, with no
// network.
export default defineConfig({
  plugins: [react(), viteSingleFile()],
  build: { target: "es2022", cssCodeSplit: false, assetsInlineLimit: 100_000_000, reportCompressedSize: false },
});
