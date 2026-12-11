// Fails when the production bundle references an external URL. The dashboard
// may only talk to its own API, so no https:// URL belongs in dist/.
import { readdir, readFile } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const dist = resolve(dirname(fileURLToPath(import.meta.url)), "../dist");

async function* files(dir) {
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) yield* files(path);
    else yield path;
  }
}

const findings = [];
for await (const file of files(dist)) {
  // Licence notices may cite their source; nothing else may.
  if (/LICEN[CS]E/i.test(file)) continue;
  const text = await readFile(file, "utf8");
  for (const match of text.matchAll(/https:\/\/[^\s"'`)<>]+/g)) {
    findings.push(`${relative(dist, file)}: ${match[0]}`);
  }
}

if (findings.length) {
  console.error(`External URLs found in the production bundle:\n${findings.join("\n")}`);
  process.exit(1);
}
console.log("No external URLs in dist/.");
