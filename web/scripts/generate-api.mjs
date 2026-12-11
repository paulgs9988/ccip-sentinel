// Generates src/api/schema.d.ts from ../api/openapi.yaml.
// With --check, exits non-zero when the committed file differs from a fresh generation.
import { readFile, writeFile } from "node:fs/promises";
import { dirname, resolve, relative } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import openapiTS, { astToString } from "openapi-typescript";

const here = dirname(fileURLToPath(import.meta.url));
const specPath = resolve(here, "../../api/openapi.yaml");
const outPath = resolve(here, "../src/api/schema.d.ts");
const check = process.argv.includes("--check");

const header =
  "/**\n" +
  " * Generated from api/openapi.yaml by `npm run generate:api`. Do not edit by hand.\n" +
  " */\n\n";

const ast = await openapiTS(pathToFileURL(specPath));
const generated = header + astToString(ast);

if (check) {
  let current = "";
  try {
    current = await readFile(outPath, "utf8");
  } catch {
    // Missing file is reported as stale below.
  }
  if (current !== generated) {
    console.error(
      `${relative(process.cwd(), outPath)} is stale: run \`npm run generate:api\` and commit the result.`,
    );
    process.exit(1);
  }
  console.log(`${relative(process.cwd(), outPath)} is up to date.`);
} else {
  await writeFile(outPath, generated);
  console.log(`Wrote ${relative(process.cwd(), outPath)}.`);
}
