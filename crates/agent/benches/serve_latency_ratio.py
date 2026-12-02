#!/usr/bin/env python3
"""B/A ratios from a `serve_latency` run with SERVE_LATENCY_BIN_A and _B set.

    serve_latency_ratio.py bench.out

Reads the markdown tables the bench prints (rows labelled `A` and `B`), and for every table
prints each numeric column as A, B and B/A (p50, p95, p99, agent cpu, rss, ...), then a spread
summary per table: the min and max B/A of p50 and p95. Run A=B (the same binary twice) to read
the noise floor; a change is beyond noise only if its ratio leaves that spread.
"""
import re
import sys


def num(s):
    try:
        return float(s)
    except ValueError:
        return None


def main(path):
    title, cols, rows, tables = None, None, {}, []
    for line in open(path, encoding="utf-8"):
        line = line.rstrip("\n")
        if line.startswith("### "):
            if title and rows:
                tables.append((title, cols, rows))
            title, cols, rows = line[4:], None, {}
        elif title and line.startswith("|"):
            cells = [c.strip() for c in line.strip("|").split("|")]
            if cells[0] == "bin":
                cols = cells
            elif cells[0] in ("A", "B"):
                rows[cells[0]] = cells
    if title and rows:
        tables.append((title, cols, rows))

    print("## B/A ratios\n")
    spread = []
    for title, cols, rows in tables:
        if "A" not in rows or "B" not in rows or not cols:
            continue
        print(f"### {title}\n")
        print("| metric | A | B | B/A |\n|---|---|---|---|")
        ratios = {}
        for i, name in enumerate(cols):
            if i == 0 or name == "n":
                continue
            a, b = num(rows["A"][i]), num(rows["B"][i])
            if a is None or b is None:
                continue
            r = b / a if a else float("nan")
            ratios[name] = r
            print(f"| {name} | {a:g} | {b:g} | {r:.3f} |")
        print()
        short = re.sub(r"[:(].*", "", title).strip()
        spread.append((short, ratios))

    print("## Spread of B/A per scenario\n")
    print("| scenario | p50 B/A | p95 B/A | agent cpu B/A |\n|---|---|---|---|")
    seen = {}
    for short, ratios in spread:
        cpu = [v for k, v in ratios.items() if "cpu" in k]
        print(
            f"| {short} | {ratios.get('p50 ms', float('nan')):.3f} "
            f"| {ratios.get('p95 ms', float('nan')):.3f} "
            f"| {', '.join(f'{c:.3f}' for c in cpu) or '-'} |"
        )
        for k in ("p50 ms", "p95 ms"):
            if k in ratios:
                seen.setdefault(k, []).append(ratios[k])
    for k, v in seen.items():
        print(f"\n{k}: B/A min {min(v):.3f} max {max(v):.3f} over {len(v)} tables")


if __name__ == "__main__":
    main(sys.argv[1])
