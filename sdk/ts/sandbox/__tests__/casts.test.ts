import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { describe, expect, it } from "vitest";

const src = fileURLToPath(new URL("../src", import.meta.url));

/**
 * Every cast left in `src`, per file, and why none is on server data. A cast takes a value on someone's word: what
 * the sandbox says is `unknown` until a check narrows it (`isObject`, `typeof`). `as const` is not a cast.
 */
const ALLOWED: Record<string, { count: number; why: string }> = {
  "bulk.ts": {
    count: 3,
    why: "errors thrown by the local filesystem, read for their OS code",
  },
  "driver-args.ts": {
    count: 1,
    why: "the conformance driver's own request, after an object check",
  },
  "driver-bulk.ts": { count: 1, why: "the conformance driver's own request" },
  "driver-core.ts": {
    count: 10,
    why: "the conformance driver's requests, environment and our own errors",
  },
  "driver-handle.ts": { count: 3, why: "the conformance driver's own request" },
  "driver-serve.ts": {
    count: 1,
    why: "the conformance driver's own request, after an object check",
  },
  "kernel/kernel.ts": {
    count: 6,
    why:
      "the inlined WASM module: its exports and the opaque state bytes it writes",
  },
};

function casts(file: string): string[] {
  const source = ts.createSourceFile(
    file,
    readFileSync(file, "utf8"),
    ts.ScriptTarget.Latest,
    true,
  );
  const found: string[] = [];
  const walk = (node: ts.Node): void => {
    const cast = (ts.isAsExpression(node) || ts.isTypeAssertionExpression(node))
      && node.type.getText() !== "const";
    if (cast || node.kind === ts.SyntaxKind.AnyKeyword) {
      const { line } = source.getLineAndCharacterOfPosition(node.getStart());
      found.push(`${line + 1}: ${node.getText().slice(0, 80)}`);
    }
    ts.forEachChild(node, walk);
  };
  walk(source);
  if (/@ts-(ignore|expect-error|nocheck)/.test(source.text)) {
    found.push("an ignore comment");
  }
  return found;
}

describe("no casts on server data", () => {
  const files = readdirSync(src, { recursive: true, encoding: "utf8" })
    .filter((f) => f.endsWith(".ts"))
    .map((f) => join(src, f));

  it("has only the casts listed here", () => {
    const over: Record<string, string[]> = {};
    for (const file of files) {
      const name = relative(src, file);
      const found = casts(file);
      if (found.length !== (ALLOWED[name]?.count ?? 0)) over[name] = found;
    }
    expect(over).toEqual({});
  });
});
