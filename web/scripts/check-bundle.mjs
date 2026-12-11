// Fails when the production bundle contains an http(s) URL that is not on the
// allow-list in bundle-urls.mjs.
import { readdir, readFile } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { disallowedUrls } from "./bundle-urls.mjs";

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
  for (const url of disallowedUrls(await readFile(file, "utf8"))) {
    findings.push(`${relative(dist, file)}: ${url}`);
  }
}

if (findings.length) {
  console.error(`URLs not on the allow-list found in the production bundle:\n${findings.join("\n")}`);
  process.exit(1);
}
console.log("No external URLs in dist/ beyond the allow-listed inert library strings.");
