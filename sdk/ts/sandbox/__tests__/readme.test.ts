/**
 * Every `ts` block of README.md and ADVANCED.md, a program of its own as written: it type-checks against the built
 * package (`mise run build:ts`) and runs against a real `execd`.
 */
import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, inject, it } from "vitest";

const run = promisify(execFile);
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const execd = inject("execd");

const blocks: { name: string; code: string }[] = [];
for (const file of ["README.md", "ADVANCED.md"]) {
  const markdown = await readFile(join(root, file), "utf8");
  let heading = "";
  for (const m of markdown.matchAll(/^## ([^\n]+)$|^```ts\n(.*?)^```$/gms)) {
    if (m[1] !== undefined) heading = m[1];
    else blocks.push({ name: `${file}: ${heading}`, code: m[2]! });
  }
}

describe("the documentation's blocks", () => {
  // Inside the package, so that a block imports it by its name.
  let made: string;

  beforeAll(async () => {
    if (!existsSync(join(root, "dist/index.d.mts"))) {
      throw new Error("no dist/: run `mise run build:ts` first");
    }
    made = await mkdtemp(join(root, ".readme-"));
    await mkdir(join(made, "out"));
    for (const [i, b] of blocks.entries()) {
      await writeFile(join(made, `block${i}.mts`), b.code);
    }
    const tsc = join(
      dirname(
        createRequire(import.meta.url).resolve("typescript/package.json"),
      ),
      "bin/tsc",
    );
    await writeFile(
      join(made, "tsconfig.json"),
      JSON.stringify({
        compilerOptions: {
          target: "ESNext",
          module: "NodeNext",
          lib: ["ESNext", "DOM", "DOM.AsyncIterable"],
          types: ["node"],
          strict: true,
          skipLibCheck: true,
          rootDir: ".",
          outDir: "out",
        },
        files: blocks.map((_, i) => `block${i}.mts`),
      }),
    );
    await run(process.execPath, [tsc, "-p", made]).catch(
      (e: { stdout: string }) => {
        throw new Error(e.stdout);
      },
    );
  }, 60_000);

  afterAll(async () => {
    if (made !== undefined) await rm(made, { recursive: true, force: true });
  });

  it.each(blocks.map((b, i) => ({ ...b, i })))("$name", async ({ i }) => {
    if (!execd) throw new Error("no execd binary: set EXECD_BIN");
    const cwd = await mkdtemp(join(tmpdir(), "readme-"));
    try {
      await run(process.execPath, [join(made, `out/block${i}.mjs`)], {
        cwd,
        env: {
          ...process.env,
          // As the README has it: the server's address, with no path.
          EXECD_URL: new URL("/", execd.url).href,
          EXECD_TOKEN: execd.token,
        },
        timeout: 25_000,
      });
    } finally {
      await rm(cwd, { recursive: true, force: true });
    }
  });
});
