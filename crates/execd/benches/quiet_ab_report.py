#!/usr/bin/env python3
"""Budget table of exec_compare summaries: A/A (is the box quiet enough?) and A/B (does the candidate stay in budget?).

usage: quiet_ab_report.py --aa aa.json [--ab ab.json]

Budgets (crates/execd/docs/rest/PLAN.md): latency p50 +5%, p95 and p99 +10%, throughput -5%, idle RSS/PSS max(2 MiB, 10%).
Latency is pooled over all rounds; throughput and memory are the median of the per-round samples.
A/A passes ("quiet") only if every metric is inside its budget; an A/B is only read after that."""
import argparse, json, sys

LAT = ["v11_true_seq", "v11_cat4k_seq", "v11_true_new_conn_each", "v11_true_conc16", "v11_cat4k_conc16",
       "v11_true_plus_100_idle_procs", "ttff", "kill_on_disconnect", "job_start", "job_read", "job_write", "job_list"]
LAT_BUDGET = {"p50": 5.0, "p95": 10.0, "p99": 10.0}
THR = ["stream_zeros_mb_s", "stream_random_mb_s", "stream16_256MiB_mb_s"]
MEM = ["rss_idle", "pss_idle"]
INFO = ["stream_zeros_cpu_s_per_gb", "stream_random_cpu_s_per_gb", "stream16_256MiB_cpu_s_per_gb",
        "rss_100_streams", "rss_slow_16x256MiB_hwm", "leftover_stream_server_cpu_s"]


def rows(doc):
    a, b = doc["results"]["A"], doc["results"]["B"]
    out = []  # (metric, stat, A, B, delta %, budget text, ok)
    for k in LAT:
        for st, lim in LAT_BUDGET.items():
            x, y = a[k].get(st), b[k].get(st)
            if x is None or y is None:
                out.append((k, st, x, y, None, f"+{lim:g}%", False))
                continue
            d = (y / x - 1) * 100
            out.append((k, st, x, y, d, f"+{lim:g}%", d <= lim))
    for k in THR:
        x, y = a[k]["median"], b[k]["median"]
        d = None if x is None or y is None else (y / x - 1) * 100
        out.append((k, "median", x, y, d, "-5%", d is not None and d >= -5.0))
    for k in MEM:
        x, y = a[k]["median"], b[k]["median"]
        d = None if x is None or y is None else (y / x - 1) * 100
        allow = max(2.0, 0.10 * (x or 0))  # MiB
        out.append((k, "median MiB", x, y, d, f"+{allow:.2f} MiB", d is not None and y - x <= allow))
    for k in INFO:
        x, y = a[k]["median"], b[k]["median"]
        d = None if not x or y is None else (y / x - 1) * 100
        out.append((k, "median (info)", x, y, d, "-", True))
    return out


def show(title, doc):
    r = rows(doc)
    print(f"\n### {title}  (rounds {doc['rounds']}, scale {doc['scale']}, label {doc['host']['label']}, {doc['host']['cpu']})")
    print(f"{'metric':<30} {'stat':<14} {'A':>12} {'B':>12} {'B/A':>8}  {'budget':<10} ok")
    bad = 0
    for k, st, x, y, d, bud, ok in r:
        bad += not ok
        f = lambda v: "n/a" if v is None else f"{v:12.3f}"
        print(f"{k:<30} {st:<14} {f(x):>12} {f(y):>12} {('n/a' if d is None else f'{d:+7.1f}%'):>8}  {bud:<10} {'ok' if ok else 'OVER'}")
    return bad, len([x for x in r if x[5] != "-"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--aa", required=True)
    ap.add_argument("--ab")
    a = ap.parse_args()
    bad, n = show("A/A: base vs a copy of base", json.load(open(a.aa)))
    print(f"\nVERDICT A/A: {'QUIET' if bad == 0 else 'NOT QUIET'} ({bad} of {n} budgeted metrics out of budget)")
    if a.ab:
        bad2, n2 = show("A/B: base vs candidate", json.load(open(a.ab)))
        print(f"\nVERDICT A/B: {'PASS' if bad2 == 0 else 'FAIL'} ({bad2} of {n2} budgeted metrics out of budget)"
              f"{'' if bad == 0 else '; A/A was NOT QUIET, so this reading is not valid'}")
        return 1 if bad2 or bad else 0
    return 1 if bad else 0


sys.exit(main())
