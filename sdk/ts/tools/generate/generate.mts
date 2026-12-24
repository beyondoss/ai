// Writes sandbox/src/generated/execd.ts from execd's OpenAPI document. With --check, writes nothing and fails if the
// committed file differs. A dev tool outside the npm workspace: the package itself gets no dependency.
import { readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import openapiTS, { astToString } from "openapi-typescript";

const root = resolve(import.meta.dirname, "../../../..");
const spec = "crates/execd/src/rest/openapi.json";
const out = join(root, "sdk/ts/sandbox/src/generated/execd.ts");

// The parser takes a JSON string. `defaultNonNullable: false`: a member with a default is still optional in a request.
const ast = await openapiTS(readFileSync(join(root, spec), "utf8"), {
  defaultNonNullable: false,
});
const next =
  `// Generated from ${spec} by \`mise run generate:ts-types\`. Do not edit.\n\n${
    astToString(ast)
  }`;

if (!process.argv.includes("--check")) {
  writeFileSync(out, next);
} else if (readFileSync(out, "utf8") !== next) {
  console.error(
    `sdk/ts/sandbox/src/generated/execd.ts is stale: run \`mise run generate:ts-types\``,
  );
  process.exit(1);
}
