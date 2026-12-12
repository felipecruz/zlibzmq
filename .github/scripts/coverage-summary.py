"""Markdown summary of a kcov coverage.json: the total, then files by coverage.

With --badge <path>, also writes a shields.io endpoint file for the README badge.
"""

import argparse
import json

parser = argparse.ArgumentParser()
parser.add_argument("report")
parser.add_argument("--badge")
args = parser.parse_args()

with open(args.report) as f:
    report = json.load(f)

root = report["files"][0]["file"]
root = root[: root.rindex("/src/") + len("/src/")] if "/src/" in root else ""
print(f"### Line coverage of `src/`: {report['percent_covered']}% "
      f"({report['covered_lines']} of {report['total_lines']} lines)\n")
print("| File | Coverage | Lines |")
print("|---|---:|---:|")
for entry in sorted(report["files"], key=lambda e: float(e["percent_covered"])):
    name = entry["file"].removeprefix(root)
    print(f"| `{name}` | {entry['percent_covered']}% | {entry['covered_lines']} / {entry['total_lines']} |")

if args.badge:
    percent = float(report["percent_covered"])
    color = next(c for limit, c in [(90, "brightgreen"), (80, "green"), (70, "yellowgreen"), (60, "yellow"), (0, "red")]
                 if percent >= limit)
    with open(args.badge, "w") as f:
        json.dump({"schemaVersion": 1, "label": "coverage", "message": f"{percent:.1f}%", "color": color}, f)
