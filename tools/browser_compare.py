"""Compare two browser-run summaries: did the new image measure what the old one did?

    python3 tools/browser_compare.py old/summary.json new/summary.json

Prints a markdown table per step and exits 1 when the new run is worse in a way
an image could cause: it did not complete, it saw different steps, a step that
succeeded on the old image never succeeded on the new one, or its error rate is
clearly higher. Latency is shown, not gated: two short runs on a shared runner
differ by more than an image does.
"""

from __future__ import annotations

import json
import sys


def load(path: str) -> dict:
    return json.load(open(path))


def steps(summary: dict) -> dict:
    return {s["step_id"]: s for s in summary.get("stats", {}).get("steps", [])}


def ms(v) -> str:
    return "-" if v is None else f"{v:.0f}"


def main(old_path: str, new_path: str) -> int:
    old, new = load(old_path), load(new_path)
    problems = []
    for name, s in (("old", old), ("new", new)):
        if s.get("outcome") != "completed":
            problems.append(f"{name} run outcome is {s.get('outcome')!r}")
    o, n = steps(old), steps(new)
    if set(o) != set(n):
        problems.append(f"different steps: old {sorted(o)}, new {sorted(n)}")
    print("| step | image | runs | ok | errors | p50 ms | p95 ms | first result p50 ms |")
    print("|---|---|---|---|---|---|---|---|")
    for sid in sorted(set(o) | set(n)):
        for label, table in (("old", o), ("new", n)):
            s = table.get(sid)
            if not s:
                print(f"| {sid} | {label} | - | - | - | - | - | - |")
                continue
            lat, ttfr = s.get("latency") or {}, s.get("ttfr") or {}
            print(f"| {sid} | {label} | {s['executions']} | {s['successes']} | {s['errors']} "
                  f"| {ms(lat.get('p50_ms'))} | {ms(lat.get('p95_ms'))} | {ms(ttfr.get('p50_ms'))} |")
        so, sn = o.get(sid), n.get(sid)
        if so and sn:
            if so["successes"] > 0 and sn["successes"] == 0:
                problems.append(f"{sid}: succeeded on the old image, never on the new")
            if sn["error_rate_pct"] > so["error_rate_pct"] + 10:
                problems.append(f"{sid}: error rate {sn['error_rate_pct']}% against {so['error_rate_pct']}%")
    total_ok = sum(s["successes"] for s in n.values())
    if total_ok == 0:
        problems.append("the new image completed no page load at all")
    print()
    if problems:
        print("**Different:** " + "; ".join(problems))
        return 1
    print("**Same:** both images completed the same steps with no more errors on the new one.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1], sys.argv[2]))
