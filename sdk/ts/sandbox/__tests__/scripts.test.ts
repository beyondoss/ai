import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import * as scripts from "../src/scripts.js";

const here = dirname(fileURLToPath(import.meta.url));
const spec = readFileSync(
  join(here, "../../../conformance/FILES-OVER-EXEC.md"),
  "utf8",
);

/** The scripts are constants sent byte for byte: scripts.ts must be the spec's appendix, exactly. */
describe("the scripts are the spec's appendix", () => {
  const appendix = spec.slice(spec.indexOf("## 7. Appendix: the scripts"));
  const names: Array<keyof typeof scripts> = ["GIT_SCRIPT", "DIRS_SCRIPT"];
  for (const name of names) {
    it(name, () => {
      const m = appendix.match(
        new RegExp(
          `### [A-Z]\\. ${name}[^\\n]*\\n\\n\`\`\`sh\\n([\\s\\S]*?)\\n\`\`\``,
        ),
      );
      expect(m, `script ${name} in the spec`).not.toBeNull();
      expect(scripts[name]).toBe(m![1]);
    });
  }
});
