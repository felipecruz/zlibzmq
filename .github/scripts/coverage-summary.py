"""Markdown summary of a kcov coverage.json: the total, then files by coverage."""

import json
import sys

with open(sys.argv[1]) as f:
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
