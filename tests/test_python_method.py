"""End-to-end tests of reddit_zst_filter_zstandard.py on a tiny generated dump."""
import csv
import json

import pandas as pd
import pytest

from conftest import PYTHON_SCRIPT, read_parquet_output, run_filter, write_corrupt_zst


def filter_ids(dump_dir, tmp_path, config_path, *args):
    out = tmp_path / "out"
    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "parquet", *args)
    assert result.returncode == 0, result.stderr
    return read_parquet_output(out)["id"].tolist(), result


@pytest.mark.parametrize("value", ["askreddit", "AskReddit", "ASKREDDIT"])
def test_exact_match_ignores_case_and_reads_last_line(value, dump_dir, tmp_path, config_path):
    ids, _ = filter_ids(dump_dir, tmp_path, config_path, "--value", value)
    assert ids == ["c1", "c2", "c7"]


def test_regex_with_uppercase_letters_matches(dump_dir, tmp_path, config_path):
    ids, _ = filter_ids(dump_dir, tmp_path, config_path, "--field", "body", "--regex", "--value", "Kyiv")
    assert ids == ["c1", "c3"]


def test_numeric_field_can_be_filtered(dump_dir, tmp_path, config_path):
    ids, _ = filter_ids(dump_dir, tmp_path, config_path, "--field", "score", "--value", "5")
    assert ids == ["c1", "c4"]


def test_value_with_quotes_matches(dump_dir, tmp_path, config_path):
    ids, _ = filter_ids(dump_dir, tmp_path, config_path, "--field", "body", "--value", 'it\'s "quoted"')
    assert ids == ["c2"]


def test_missing_or_null_field_is_not_an_error(dump_dir, tmp_path, config_path):
    _, result = filter_ids(dump_dir, tmp_path, config_path, "--value", "askreddit")
    assert "Total lines scanned: 7" in result.stderr
    assert "Total errors: 0" in result.stderr


def test_parquet_keeps_nulls_ints_and_nested_json(dump_dir, tmp_path, config_path):
    ids, _ = filter_ids(dump_dir, tmp_path, config_path, "--value", "askreddit")
    df = read_parquet_output(tmp_path / "out").set_index("id")

    assert pd.api.types.is_integer_dtype(df["score"])
    assert df.loc["c1", "score"] == 5
    assert pd.isna(df.loc["c2", "score"])

    assert pd.isna(df.loc["c1", "distinguished"])
    assert df.loc["c2", "distinguished"] == "moderator"

    assert json.loads(df.loc["c1", "gildings"]) == {"gid_1": 1}
    assert json.loads(df.loc["c1", "author_flair_richtext"]) == []
    assert json.loads(df.loc["c2", "author_flair_richtext"]) == [{"e": "text", "t": "Київ"}]


def test_csv_writes_nulls_as_empty_cells(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "csv", "--value", "askreddit")
    assert result.returncode == 0, result.stderr
    with open(out / "RC_2020-01.csv", newline="", encoding="utf-8") as f:
        rows = {row["id"]: row for row in csv.DictReader(f)}

    assert rows["c1"]["distinguished"] == ""
    assert rows["c1"]["score"] == "5"
    assert rows["c2"]["score"] == ""
    assert json.loads(rows["c1"]["gildings"]) == {"gid_1": 1}


def test_log_file_is_written_as_utf8(dump_dir, tmp_path, config_path):
    # PYTHONUTF8=0 keeps the platform's default encoding (cp1252 on Windows).
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path,
                        "--value", "askreddit", env={"PYTHONUTF8": "0"})
    assert result.returncode == 0, result.stderr
    assert "Logging error" not in result.stderr
    log_text = (tmp_path / "logs" / "bot.log").read_text(encoding="utf-8")
    assert "✓ Completed RC_2020-01.zst" in log_text


def test_read_error_keeps_rows_read_before_it(tmp_path, config_path):
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    write_corrupt_zst(dump_dir / "RC_2020-02.zst", n_records=3000)
    out = tmp_path / "out"

    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "parquet", "--value", "askreddit")

    assert result.returncode == 1
    assert "RC_2020-02.zst" in result.stderr
    rows = read_parquet_output(out, "RC_2020-02")
    assert 0 < len(rows) < 3000
