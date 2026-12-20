"""End-to-end tests of reddit_zst_filter_zstandard.py on a tiny generated dump."""
import csv
import json

import pandas as pd
import pytest

import zstandard

from conftest import (
    PYTHON_SCRIPT, RECORDS, read_parquet_output, run_filter, write_corrupt_zst, write_truncated_zst,
)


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


def test_truncated_dump_is_reported_partial(tmp_path, config_path):
    """A .zst file cut short, like an interrupted download, must not look complete."""
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    write_truncated_zst(dump_dir / "RC_2020-03.zst", n_records=3000)
    out = tmp_path / "out"

    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "parquet", "--value", "askreddit")

    assert result.returncode == 1
    assert "truncated" in result.stderr
    assert "Partial RC_2020-03.zst" in result.stderr
    # The cut-off last line is dropped, not counted as a malformed record
    assert "Total errors: 0" in result.stderr
    rows = read_parquet_output(out, "RC_2020-03")
    assert 0 < len(rows) < 3000


def test_dump_made_of_several_zstd_frames_is_read_to_the_end(tmp_path, config_path):
    """zstd -dc reads every frame of a file, so the Python method must too."""
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    frames = [RECORDS[:3], RECORDS[3:]]
    data = b"".join(
        zstandard.ZstdCompressor().compress(
            ("\n".join(json.dumps(r) for r in part) + "\n").encode("utf-8"))
        for part in frames)
    (dump_dir / "RC_2020-01.zst").write_bytes(data)

    ids, result = filter_ids(dump_dir, tmp_path, config_path, "--value", "askreddit")

    assert ids == ["c1", "c2", "c7"]
    assert "Total lines scanned: 7" in result.stderr


def test_default_format_comes_from_config(dump_dir, tmp_path, config_path):
    config = json.loads(config_path.read_text(encoding="utf-8"))
    config["output"]["default_format"] = "parquet"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    out = tmp_path / "out"

    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--value", "askreddit")

    assert result.returncode == 0, result.stderr
    assert read_parquet_output(out)["id"].tolist() == ["c1", "c2", "c7"]


def test_partition_by_value_writes_one_folder_per_value(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "parquet",
                        "--value", "AskReddit,ukraine", "--partition_by_value")

    assert result.returncode == 0, result.stderr
    assert read_parquet_output(out / "subreddit=AskReddit")["id"].tolist() == ["c1", "c2", "c7"]
    assert read_parquet_output(out / "subreddit=ukraine")["id"].tolist() == ["c3"]
    assert not (out / "RC_2020-01.parquet").exists()


def test_partition_by_value_with_streaming_fields(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    result = run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "csv",
                        "--value", "AskReddit,ukraine", "--partition_by_value",
                        "--fields", "id,subreddit", "--batch_size", "1")

    assert result.returncode == 0, result.stderr
    with open(out / "subreddit=AskReddit" / "RC_2020-01.csv", newline="", encoding="utf-8") as f:
        assert [row["id"] for row in csv.DictReader(f)] == ["c1", "c2", "c7"]
    with open(out / "subreddit=ukraine" / "RC_2020-01.csv", newline="", encoding="utf-8") as f:
        assert [row["id"] for row in csv.DictReader(f)] == ["c3"]


def test_partition_by_value_rejects_regex(dump_dir, tmp_path, config_path):
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path,
                        "--regex", "--value", "ask.*", "--partition_by_value")

    assert result.returncode == 2
    assert "--partition_by_value needs exact values, not --regex" in result.stderr


def test_partition_by_value_rejects_value_that_is_not_a_folder_name(dump_dir, tmp_path, config_path):
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path,
                        "--field", "body", "--value", "a/b", "--partition_by_value")

    assert result.returncode == 2
    assert "cannot be used as a folder name" in result.stderr
