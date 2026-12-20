"""Tests of reddit_zst_filter_zstd_jq.py.

The pipeline needs bash, zstd, jq and GNU split, so most of these tests run
only on Linux, macOS or WSL and are skipped elsewhere.
"""
import json
import shutil
import sys

import zstandard

import pandas as pd
import pytest

from conftest import (
    JQ_SCRIPT, PYTHON_SCRIPT, RECORDS, read_parquet_output, run_filter, write_corrupt_zst,
    write_truncated_zst,
)

HAS_TOOLS = (
    sys.platform != "win32"
    and all(shutil.which(tool) for tool in ("zstd", "jq"))
    and bool(shutil.which("gsplit") or shutil.which("split"))
)
needs_tools = pytest.mark.skipif(
    not HAS_TOOLS, reason="needs bash, zstd, jq and GNU split (Linux, macOS or WSL)")

FILTERS = [
    pytest.param(["--value", "AskReddit"], id="exact-mixed-case"),
    pytest.param(["--value", "askreddit,ukraine"], id="several-values"),
    pytest.param(["--field", "body", "--regex", "--value", "Kyiv"], id="regex-uppercase"),
    pytest.param(["--field", "score", "--value", "5"], id="numeric-field"),
    pytest.param(["--field", "body", "--value", 'it\'s "quoted"'], id="value-with-quotes"),
]


@needs_tools
@pytest.mark.parametrize("args", FILTERS)
def test_jq_method_returns_same_rows_as_python_method(args, dump_dir, tmp_path, config_path):
    py = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "py", config_path, "--format", "parquet", *args)
    jq = run_filter(JQ_SCRIPT, dump_dir, tmp_path / "jq", config_path, "--format", "parquet",
                    "--chunk_size", "2", *args)
    assert py.returncode == 0, py.stderr
    assert jq.returncode == 0, jq.stderr

    expected = read_parquet_output(tmp_path / "py")
    assert len(expected) > 0
    pd.testing.assert_frame_equal(read_parquet_output(tmp_path / "jq"), expected)


@needs_tools
def test_jq_method_counts_lines_scanned(dump_dir, tmp_path, config_path):
    result = run_filter(JQ_SCRIPT, dump_dir, tmp_path / "out", config_path,
                        "--value", "askreddit", "--chunk_size", "2")
    assert result.returncode == 0, result.stderr
    assert "Total lines scanned: 7" in result.stderr
    assert "Total records matched: 3" in result.stderr


@needs_tools
def test_jq_method_keeps_rows_read_before_an_error(tmp_path, config_path):
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    write_corrupt_zst(dump_dir / "RC_2020-02.zst", n_records=3000)
    out = tmp_path / "out"

    result = run_filter(JQ_SCRIPT, dump_dir, out, config_path, "--format", "parquet", "--value", "askreddit")

    assert result.returncode == 1
    assert "RC_2020-02.zst" in result.stderr
    rows = read_parquet_output(out, "RC_2020-02")
    assert 0 < len(rows) < 3000


@needs_tools
def test_jq_method_reports_truncated_dump(tmp_path, config_path):
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    write_truncated_zst(dump_dir / "RC_2020-03.zst", n_records=3000)
    out = tmp_path / "out"

    result = run_filter(JQ_SCRIPT, dump_dir, out, config_path, "--format", "parquet", "--value", "askreddit")

    assert result.returncode == 1
    assert "Partial RC_2020-03.zst" in result.stderr
    rows = read_parquet_output(out, "RC_2020-03")
    assert 0 < len(rows) < 3000


@needs_tools
def test_jq_method_default_format_comes_from_config(dump_dir, tmp_path, config_path):
    config = json.loads(config_path.read_text(encoding="utf-8"))
    config["output"]["default_format"] = "parquet"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    out = tmp_path / "out"

    result = run_filter(JQ_SCRIPT, dump_dir, out, config_path, "--value", "askreddit")

    assert result.returncode == 0, result.stderr
    assert read_parquet_output(out)["id"].tolist() == ["c1", "c2", "c7"]


@needs_tools
def test_jq_method_skips_malformed_lines_like_python_method(tmp_path, config_path):
    """A bad line is counted as an error and the rest of the chunk is still read."""
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    lines = [json.dumps(r, separators=(",", ":"), ensure_ascii=False) for r in RECORDS]
    # A malformed line, a number, a null and an array, before the matching records
    lines[1:1] = ['{"id": "bad", "subreddit": "AskReddit"', "5", "null", "[1, 2]"]
    (dump_dir / "RC_2020-03.zst").write_bytes(
        zstandard.ZstdCompressor().compress("\n".join(lines).encode("utf-8")))

    args = ["--format", "parquet", "--value", "askreddit", "--no_prefilter"]
    py = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "py", config_path, *args)
    jq = run_filter(JQ_SCRIPT, dump_dir, tmp_path / "jq", config_path, *args[:-1])
    assert py.returncode == 0, py.stderr
    assert jq.returncode == 0, jq.stderr

    for result in (py, jq):
        assert f"Total lines scanned: {len(lines)}" in result.stderr
        assert "Total errors: 4" in result.stderr
    pd.testing.assert_frame_equal(read_parquet_output(tmp_path / "jq", "RC_2020-03"),
                                  read_parquet_output(tmp_path / "py", "RC_2020-03"))


def test_jq_method_stops_when_tools_are_missing(dump_dir, tmp_path, config_path):
    empty = tmp_path / "empty_path"
    empty.mkdir()
    result = run_filter(JQ_SCRIPT, dump_dir, tmp_path / "out", config_path, env={"PATH": str(empty)})
    assert result.returncode == 1
    assert "Processing Complete" not in result.stderr
