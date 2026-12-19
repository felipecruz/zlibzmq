"""Markdown summary of kcov line coverage, merged across test binaries.

    coverage-summary.py <kcov-output-dir> [--badge <path>]

Takes the union of covered lines from every per-binary cobertura.xml under
<kcov-output-dir> (kcov's own merge has dropped files on CI), prints the
total and a per-file table, and with --badge also writes a shields.io
endpoint file for the README badge.
"""

import argparse
import json
import os
import sys
import xml.etree.ElementTree as ET

parser = argparse.ArgumentParser()
parser.add_argument("kcov_dir")
parser.add_argument("--badge")
parser.add_argument("--min-files", type=int, default=0,
                    help="fail, writing no badge, if fewer source files have line data")
args = parser.parse_args()

# file -> line -> covered by some binary
lines: dict[str, dict[int, bool]] = {}
reports = 0
for entry in sorted(os.listdir(args.kcov_dir)):
    path = os.path.join(args.kcov_dir, entry, "cobertura.xml")
    # Per-binary directories only; the names without a hash are symlinks.
    if entry == "kcov-merged" or os.path.islink(os.path.join(args.kcov_dir, entry)) or not os.path.isfile(path):
        continue
    reports += 1
    for cls in ET.parse(path).getroot().iter("class"):
        file_lines = lines.setdefault(cls.get("filename"), {})
        for line in cls.iter("line"):
            n = int(line.get("number"))
            file_lines[n] = file_lines.get(n, False) or int(line.get("hits")) > 0

if not lines:
    sys.exit(f"no kcov reports in {args.kcov_dir}")

def percent(covered: int, total: int) -> float:
    return 100.0 * covered / total if total else 100.0

rows = []
for name, file_lines in lines.items():
    covered = sum(file_lines.values())
    rows.append((percent(covered, len(file_lines)), name, covered, len(file_lines)))
covered = sum(r[2] for r in rows)
total = sum(r[3] for r in rows)
total_percent = percent(covered, total)

print(f"### Line coverage of `src/`: {total_percent:.1f}% ({covered} of {total} lines, "
      f"{len(rows)} files, {reports} test binaries)\n")
print("| File | Coverage | Lines |")
print("|---|---:|---:|")
for pct, name, c, t in sorted(rows):
    print(f"| `{name}` | {pct:.1f}% | {c} / {t} |")

if len(rows) < args.min_files:
    sys.exit(f"only {len(rows)} files have line data (expected at least {args.min_files}): "
             "kcov didn't read the binaries' debug info")

if args.badge:
    color = next(c for limit, c in [(90, "brightgreen"), (80, "green"), (70, "yellowgreen"), (60, "yellow"), (0, "red")]
                 if total_percent >= limit)
    with open(args.badge, "w") as f:
        json.dump({"schemaVersion": 1, "label": "coverage", "message": f"{total_percent:.1f}%", "color": color}, f)
