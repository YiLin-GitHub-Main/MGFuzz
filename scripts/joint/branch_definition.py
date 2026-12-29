#!/usr/bin/env python3
"""Frozen pure-branch (B) definition and LCOV parser for P6.1 audit.

Frozen rule (matches adapters/mongodb/p3_coverage.py):
- Branch feature id: B:<normalized_source_path>:<line>:<block>:<branch_index>
- Only BRDA entries whose taken count is numeric and > 0 are counted ('-' excluded).
- One feature per taken direction; LCOV BRDA does not carry a column or an explicit
  true/false label, so <branch_index> is the only direction disambiguator. This
  limitation is recorded; lines (L:) are kept separate and never mixed.
- Source path normalization follows p3_coverage.py (source_root strip, or
  '/src/mongo/' split with 'generated/' prefix for bazel-out paths).
"""
from pathlib import Path

FROZEN = {
    "tool": "MongoDB LLVM 19.1.7 llvm-cov (mongo_toolchain_v5/v5/bin)",
    "command": ("llvm-cov export <binary> -format=lcov -instr-profile=<profdata> "
                "-ignore-filename-regex=(/src/third_party/|/external/)"),
    "source_root": str(Path(__file__).resolve().parents[2] / "upstream/mongo/src/mongo"),
    "branch_id": "B:<normalized_source_path>:<line>:<block>:<branch_index>",
    "line_id": "L:<normalized_source_path>:<line>",
    "count_rule": "BRDA count != '-' and int(count) > 0",
    "merge_rule": "deduplicated as a set; no extra macro/template merging beyond llvm-cov report",
    "limitations": "LCOV BRDA lacks columns and explicit true/false direction; branch_index distinguishes directions within block.",
}


def normalize_source(path, source_root):
    source_root = str(Path(source_root).resolve()) + "/"
    mongo_tree = source_root.endswith("/src/mongo/")
    filename = path[len(source_root):] if path.startswith(source_root) else None
    if filename is None and mongo_tree:
        normalized = "/" + path
        marker = "/src/mongo/"
        if marker in normalized:
            filename = ("generated/" if path.startswith("bazel-out/") else "") + \
                       normalized.split(marker, 1)[1]
    return filename


def parse_lcov_features(lines, source_root):
    """Parse LCOV lines into (line_features, branch_features, totals)."""
    src_root = str(Path(source_root).resolve()) + "/"
    lines_out, branches_out = set(), set()
    totals = {"lines": 0, "branches": 0}
    filename = None
    for line in lines:
        if line.startswith("SF:"):
            filename = normalize_source(line[3:].strip(), src_root)
        elif filename and line.startswith("DA:"):
            row, count, *_ = line[3:].strip().split(",")
            totals["lines"] += 1
            if int(count) > 0:
                lines_out.add(f"L:{filename}:{row}")
        elif filename and line.startswith("BRDA:"):
            row, block, branch, count = line[5:].strip().split(",")
            totals["branches"] += 1
            if count != "-" and int(count) > 0:
                branches_out.add(f"B:{filename}:{row}:{block}:{branch}")
    return lines_out, branches_out, totals
