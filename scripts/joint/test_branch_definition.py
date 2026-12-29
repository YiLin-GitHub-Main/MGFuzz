#!/usr/bin/env python3
"""Minimal unit tests for the frozen pure-branch (B) definition."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from branch_definition import parse_lcov_features, FROZEN

ROOT = str(Path(__file__).resolve().parents[2] / "upstream/mongo/src/mongo")


def test_one_side_hit_is_one():
    lcov = [
        f"SF:{ROOT}/db/test.cpp\n",
        "DA:10,1\n",
        "BRDA:10,0,0,1\n",
        "BRDA:10,0,1,0\n",
        "END:\n",
    ]
    lines, branches, totals = parse_lcov_features(lcov, ROOT)
    assert branches == {"B:db/test.cpp:10:0:0"}, branches
    assert lines == {"L:db/test.cpp:10"}, lines
    assert totals == {"lines": 1, "branches": 2}, totals


def test_both_sides_hit_is_two():
    lcov = [
        f"SF:{ROOT}/db/test.cpp\n",
        "BRDA:11,0,0,1\n",
        "BRDA:11,0,1,1\n",
        "END:\n",
    ]
    _, branches, _ = parse_lcov_features(lcov, ROOT)
    assert branches == {"B:db/test.cpp:11:0:0", "B:db/test.cpp:11:0:1"}, branches


def test_unexecuted_branch_excluded():
    lcov = [
        f"SF:{ROOT}/db/test.cpp\n",
        "BRDA:12,0,0,-\n",
        "END:\n",
    ]
    _, branches, totals = parse_lcov_features(lcov, ROOT)
    assert branches == set(), branches
    assert totals["branches"] == 1


def test_generated_prefix():
    lcov = [
        "SF:bazel-out/k8-fastbuild/bin/src/mongo/db/repl/oplog_entry_gen.cpp\n",
        "BRDA:5,0,0,1\n",
        "END:\n",
    ]
    _, branches, _ = parse_lcov_features(lcov, ROOT)
    assert branches == {"B:generated/db/repl/oplog_entry_gen.cpp:5:0:0"}, branches


if __name__ == "__main__":
    test_one_side_hit_is_one()
    test_both_sides_hit_is_two()
    test_unexecuted_branch_excluded()
    test_generated_prefix()
    print("branch definition tests OK")
    print("frozen:", FROZEN)
