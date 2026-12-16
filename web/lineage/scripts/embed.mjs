// Copies the built page to where the binary embeds it from, after checking the
// one thing `haul lineage` relies on: exactly one placeholder for the graph.
import { copyFileSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const built = resolve(here, "../dist/index.html");
const target = resolve(here, "../../../crates/haul-cli/assets/lineage.html");
const PLACEHOLDER = "__HAUL_LINEAGE__";

const html = readFileSync(built, "utf8");
const found = html.split(PLACEHOLDER).length - 1;
if (found !== 1) {
  console.error(`the built page holds the placeholder ${found} times, not once`);
  process.exit(1);
}
if (/(src|href)="https?:\/\//.test(html)) {
  console.error("the built page loads something from the network");
  process.exit(1);
}
copyFileSync(built, target);
console.log(`${target} (${Math.round(html.length / 1024)} KB)`);
