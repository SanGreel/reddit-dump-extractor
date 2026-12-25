"""Resume: finished files are skipped on the next run into the same --output_dir."""
import json
import os
import threading

from conftest import (
    PYTHON_SCRIPT, RECORDS, read_parquet_output, run_filter, start_arctic, wait_until, write_corrupt_zst,
    write_zst,
)
from fake_arctic import make_records, month_bounds


def run(dump_dir, out, config_path, *args):
    return run_filter(PYTHON_SCRIPT, dump_dir, out, config_path, "--format", "parquet", *args)


def test_second_run_skips_finished_files(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    first = run(dump_dir, out, config_path, "--value", "askreddit")
    assert first.returncode == 0, first.stderr
    mtime = os.path.getmtime(out / "RC_2020-01.parquet")

    second = run(dump_dir, out, config_path, "--value", "askreddit")

    assert second.returncode == 0, second.stderr
    assert "Skipping 1 file(s) already done" in second.stderr
    assert os.path.getmtime(out / "RC_2020-01.parquet") == mtime


def test_files_without_matches_are_not_redone(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "nomatch").returncode == 0

    second = run(dump_dir, out, config_path, "--value", "nomatch")

    assert second.returncode == 0, second.stderr
    assert "Skipping 1 file(s) already done" in second.stderr


def test_changed_filter_redoes_files(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 0

    second = run(dump_dir, out, config_path, "--value", "ukraine")

    assert second.returncode == 0, second.stderr
    assert "Skipping" not in second.stderr
    assert read_parquet_output(out)["id"].tolist() == ["c3"]


def test_changed_fields_redo_files(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 0

    second = run(dump_dir, out, config_path, "--value", "askreddit", "--fields", "id,score")

    assert second.returncode == 0, second.stderr
    assert list(read_parquet_output(out).columns) == ["id", "score"]


def test_redo_option_processes_again(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 0

    second = run(dump_dir, out, config_path, "--value", "askreddit", "--redo")

    assert second.returncode == 0, second.stderr
    assert "Skipping" not in second.stderr
    assert "Completed RC_2020-01.zst" in second.stderr


def test_deleted_output_is_redone(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 0
    os.remove(out / "RC_2020-01.parquet")

    second = run(dump_dir, out, config_path, "--value", "askreddit")

    assert second.returncode == 0, second.stderr
    assert read_parquet_output(out)["id"].tolist() == ["c1", "c2", "c7"]


def test_failed_file_is_retried_next_run(tmp_path, config_path):
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    write_corrupt_zst(dump_dir / "RC_2020-02.zst")
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 1

    second = run(dump_dir, out, config_path, "--value", "askreddit")

    assert second.returncode == 1
    assert "Skipping" not in second.stderr
    assert "RC_2020-02.zst" in second.stderr


def test_leftovers_from_killed_run_are_removed(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    out.mkdir()
    (out / "RC_2020-01.parquet.tmp").write_bytes(b"half a file")
    (out / "subreddit=ukraine").mkdir()
    (out / "subreddit=ukraine" / "RC_2020-01.parquet.rows.tmp").write_text('["c3"]\n')
    (out / "notes.txt.tmp").write_text("not ours")

    result = run(dump_dir, out, config_path, "--value", "askreddit")

    assert result.returncode == 0, result.stderr
    assert "Removed 2 leftover temporary file(s)" in result.stderr
    assert not (out / "RC_2020-01.parquet.tmp").exists()
    assert not (out / "subreddit=ukraine" / "RC_2020-01.parquet.rows.tmp").exists()
    assert (out / "notes.txt.tmp").exists()
    assert read_parquet_output(out)["id"].tolist() == ["c1", "c2", "c7"]


def test_resume_works_with_workers(tmp_path, config_path):
    dump_dir = tmp_path / "dumps"
    dump_dir.mkdir()
    write_zst(dump_dir / "RC_2020-01.zst", RECORDS)
    write_zst(dump_dir / "RC_2020-02.zst", RECORDS)
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit", "--workers", "2").returncode == 0

    second = run(dump_dir, out, config_path, "--value", "askreddit", "--workers", "2")

    assert second.returncode == 0, second.stderr
    assert "Skipping 2 file(s) already done" in second.stderr


def test_status_prints_summary(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 0

    result = run_filter(PYTHON_SCRIPT, None, out, config_path, "--status")

    assert result.returncode == 0, result.stderr
    assert "ok: 1" in result.stdout
    assert "Rows written: 3" in result.stdout


def test_manifest_records_each_file(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    assert run(dump_dir, out, config_path, "--value", "askreddit").returncode == 0

    lines = (out / "_manifest.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[-1])

    assert record["task"] == "RC_2020-01.zst"
    assert record["status"] == "ok"
    assert record["rows"] == 3
    assert record["outputs"] == ["RC_2020-01.parquet"]


def test_resume_with_partition_by_value(dump_dir, tmp_path, config_path):
    out = tmp_path / "out"
    args = ("--value", "AskReddit,ukraine", "--partition_by_value")
    assert run(dump_dir, out, config_path, *args).returncode == 0
    os.remove(out / "subreddit=ukraine" / "RC_2020-01.parquet")

    second = run(dump_dir, out, config_path, *args)

    # One of the file's two outputs is gone, so the file is processed again
    assert second.returncode == 0, second.stderr
    assert "Skipping" not in second.stderr
    assert read_parquet_output(out / "subreddit=ukraine")["id"].tolist() == ["c3"]
    third = run(dump_dir, out, config_path, *args)
    assert "Skipping 1 file(s) already done" in third.stderr


def test_second_run_into_the_same_folder_is_refused(fake_arctic, dump_dir, tmp_path, config_path):
    """While one run writes into --output_dir, another must not delete its temporary files."""
    fake_arctic.records["comments"] = make_records(30, "AskReddit", *month_bounds("2020-01"))
    fake_arctic.gate = threading.Event()  # holds the first run in the middle of its download
    out = tmp_path / "out"
    first = start_arctic(fake_arctic, out, config_path, "--value", "AskReddit", "--kind", "comments",
                         "--start", "2020-01", "--end", "2020-01")
    try:
        assert wait_until(lambda: fake_arctic.log), "the first run made no request"
        being_written = out / "RS_2020-01.csv.tmp"  # stands for a file the first run is writing
        being_written.write_text("id\n1\n")

        second = run(dump_dir, out, config_path, "--value", "askreddit")

        kept = being_written.exists()
    finally:
        fake_arctic.gate.set()
        code, log = first.finish()
    assert second.returncode == 1
    assert f"Another run is using {out}" in second.stderr
    assert kept
    assert not (out / "RC_2020-01.parquet").exists()
    assert code == 0, log
