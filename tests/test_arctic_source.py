"""--source arctic: the same command downloads months from the Arctic Shift API (fake, no network)."""
import json
import os
import threading

import pandas as pd

from conftest import (
    PYTHON_SCRIPT, RECORDS, read_parquet_output, run_arctic, run_filter, start_arctic, wait_until, write_zst,
)
from fake_arctic import make_records, month_bounds

START, END = month_bounds("2020-01")
JAN = ("--start", "2020-01", "--end", "2020-01")


def dated(records, start=START):
    """RECORDS with a created_utc inside the month, in order."""
    return [{**r, "created_utc": start + 1000 * (i + 1)} for i, r in enumerate(records)]


def test_arctic_download_matches_dump_filter(fake_arctic, tmp_path, config_path):
    records = dated(RECORDS)
    fake_arctic.records["comments"] = records
    dumps = tmp_path / "dumps"
    dumps.mkdir()
    write_zst(dumps / "RC_2020-01.zst", records)

    dump = run_filter(PYTHON_SCRIPT, dumps, tmp_path / "from_dump", config_path,
                      "--format", "parquet", "--value", "askreddit")
    arctic = run_arctic(fake_arctic, tmp_path / "from_api", config_path,
                        "--format", "parquet", "--value", "askreddit", "--kind", "comments", *JAN)

    assert dump.returncode == 0, dump.stderr
    assert arctic.returncode == 0, arctic.stderr
    pd.testing.assert_frame_equal(read_parquet_output(tmp_path / "from_api"),
                                  read_parquet_output(tmp_path / "from_dump"))


def test_arctic_downloads_posts_as_rs_files(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(30, "AskReddit", START, END)
    fake_arctic.records["posts"] = make_records(12, "AskReddit", START, END, kind="posts")
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--format", "parquet", "--value", "AskReddit",
                        "--kind", "both", *JAN)

    assert result.returncode == 0, result.stderr
    assert len(read_parquet_output(out, "RC_2020-01")) == 30
    assert len(read_parquet_output(out, "RS_2020-01")) == 12


def test_arctic_one_file_per_month(fake_arctic, tmp_path, config_path):
    feb_start, feb_end = month_bounds("2020-02")
    fake_arctic.records["comments"] = (make_records(10, "AskReddit", START, END, prefix="jan")
                                       + make_records(7, "AskReddit", feb_start, feb_end, prefix="feb"))
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--format", "parquet", "--value", "AskReddit",
                        "--kind", "comments", "--start", "2020-01", "--end", "2020-02")

    assert result.returncode == 0, result.stderr
    assert len(read_parquet_output(out, "RC_2020-01")) == 10
    assert len(read_parquet_output(out, "RC_2020-02")) == 7


def test_arctic_several_values_go_into_one_file(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = (make_records(10, "AskReddit", START, END, prefix="a")
                                       + make_records(4, "ukraine", START, END, prefix="u"))
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--format", "parquet",
                        "--value", "AskReddit,ukraine", "--kind", "comments", *JAN)

    assert result.returncode == 0, result.stderr
    assert sorted(read_parquet_output(out, "RC_2020-01")["subreddit"].value_counts().to_dict().items()) == [
        ("AskReddit", 10), ("ukraine", 4)]


def test_arctic_resume_skips_downloaded_months(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(30, "AskReddit", START, END)
    out = tmp_path / "out"
    args = ("--value", "AskReddit", "--kind", "comments", *JAN)
    assert run_arctic(fake_arctic, out, config_path, *args).returncode == 0
    searches = len(fake_arctic.searches())

    second = run_arctic(fake_arctic, out, config_path, *args)

    assert second.returncode == 0, second.stderr
    assert "Skipping 1 month(s) already done" in second.stderr
    assert len(fake_arctic.searches()) == searches


def test_arctic_fields_are_requested_from_api(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(30, "AskReddit", START, END)
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--format", "parquet", "--value", "AskReddit",
                        "--kind", "comments", "--fields", "body", *JAN)

    assert result.returncode == 0, result.stderr
    df = read_parquet_output(out)
    assert list(df.columns) == ["body"] and len(df) == 30
    requested = fake_arctic.searches()[0]["params"]["fields"].split(",")
    assert {"body", "subreddit", "id", "created_utc"} <= set(requested)


def test_arctic_filter_by_author(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(70, "AskReddit", START, END)
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--format", "parquet", "--field", "author",
                        "--value", "user3", "--kind", "comments", *JAN)

    assert result.returncode == 0, result.stderr
    assert set(read_parquet_output(out)["author"]) == {"user3"}


def test_arctic_partition_by_value(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = (make_records(10, "AskReddit", START, END, prefix="a")
                                       + make_records(4, "ukraine", START, END, prefix="u"))
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--format", "parquet", "--value", "AskReddit,ukraine",
                        "--kind", "comments", "--partition_by_value", *JAN)

    assert result.returncode == 0, result.stderr
    assert len(read_parquet_output(out / "subreddit=AskReddit")) == 10
    assert len(read_parquet_output(out / "subreddit=ukraine")) == 4


def test_month_with_no_records_is_done_without_file(fake_arctic, tmp_path, config_path):
    out = tmp_path / "out"
    args = ("--value", "AskReddit", "--kind", "comments", *JAN)

    result = run_arctic(fake_arctic, out, config_path, *args)

    assert result.returncode == 0, result.stderr
    assert not (out / "RC_2020-01.csv").exists()
    record = json.loads((out / "_manifest.jsonl").read_text(encoding="utf-8").splitlines()[-1])
    assert record["task"] == "arctic:comments:2020-01"
    assert record["status"] == "ok" and record["rows"] == 0
    assert "Skipping 1 month(s) already done" in run_arctic(fake_arctic, out, config_path, *args).stderr


def test_arctic_failed_month_exits_1_and_is_retried(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(30, "AskReddit", START, END)
    fake_arctic.failures = [(500, {})] * 8  # more than the client's attempts
    out = tmp_path / "out"
    args = ("--value", "AskReddit", "--kind", "comments", *JAN)

    first = run_arctic(fake_arctic, out, config_path, *args)

    assert first.returncode == 1
    assert "arctic:comments:2020-01" in first.stderr
    assert not os.path.exists(out / "RC_2020-01.csv")
    second = run_arctic(fake_arctic, out, config_path, *args)
    assert second.returncode == 0, second.stderr
    assert len(pd.read_csv(out / "RC_2020-01.csv")) == 30


def test_arctic_rejects_unsupported_field(fake_arctic, tmp_path, config_path):
    result = run_arctic(fake_arctic, tmp_path / "out", config_path, "--field", "body", *JAN)
    assert result.returncode == 2
    assert "--source arctic can filter by subreddit or author only" in result.stderr


def test_arctic_rejects_regex(fake_arctic, tmp_path, config_path):
    result = run_arctic(fake_arctic, tmp_path / "out", config_path, "--regex", "--value", "ask.*", *JAN)
    assert result.returncode == 2
    assert "--source arctic does not support --regex" in result.stderr


def test_arctic_needs_start(fake_arctic, tmp_path, config_path):
    result = run_arctic(fake_arctic, tmp_path / "out", config_path, "--value", "AskReddit")
    assert result.returncode == 2
    assert "--source arctic needs --start" in result.stderr


def test_arctic_rejects_input_folder(fake_arctic, dump_dir, tmp_path, config_path):
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path,
                        "--source", "arctic", "--api_url", fake_arctic.url, *JAN)
    assert result.returncode == 2
    assert "--source arctic downloads from the API; leave out the input folder" in result.stderr


def test_start_needs_source_arctic(dump_dir, tmp_path, config_path):
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path, *JAN)
    assert result.returncode == 2
    assert "--start needs --source arctic" in result.stderr


def test_end_month_that_is_not_ready_is_refused(fake_arctic, tmp_path, config_path):
    """A month the API is still filling would be recorded as done with only part of its records."""
    from reddit_arctic_source import last_ready_month
    y, m = map(int, last_ready_month().split("-"))
    too_recent = f"{y + 1}-01" if m == 12 else f"{y}-{m + 1:02d}"

    result = run_arctic(fake_arctic, tmp_path / "out", config_path,
                        "--value", "AskReddit", "--start", "2020-01", "--end", too_recent)

    assert result.returncode == 2
    assert f"--end {too_recent} is too recent" in result.stderr
    assert fake_arctic.log == []


def test_month_is_ready_three_days_after_it_ends():
    """Arctic Shift updates records with a delay of about 36 hours."""
    from datetime import datetime, timezone

    from reddit_arctic_source import last_ready_month

    def at(*day):
        return last_ready_month(datetime(*day, tzinfo=timezone.utc))

    assert at(2026, 12, 1) == "2026-10"
    assert at(2026, 12, 3, 23, 59) == "2026-10"
    assert at(2026, 12, 4) == "2026-11"
    assert at(2026, 12, 31) == "2026-11"
    assert at(2027, 1, 2) == "2026-11"
    assert at(2027, 1, 4) == "2026-12"


def test_ctrl_c_is_noticed_while_requests_are_waiting(fake_arctic, tmp_path, config_path):
    """Ctrl+C stops the download at once, not only when a month is finished: on Windows a
    wait without a timeout cannot be interrupted."""
    fake_arctic.records["comments"] = make_records(1000, "AskReddit", START, END)  # several pages
    fake_arctic.gate = threading.Event()  # the first request waits until the test opens it
    ctrl_c = tmp_path / "ctrl_c"
    child = start_arctic(fake_arctic, tmp_path / "out", config_path, "--value", "AskReddit",
                         "--kind", "comments", *JAN, mode=["interrupt-on-file", str(ctrl_c)])
    try:
        assert wait_until(lambda: fake_arctic.log), "the run made no request"
        ctrl_c.touch()
        noticed = child.wait_for_line("Stopping", timeout=15)
    finally:
        fake_arctic.gate.set()
        code, log = child.finish()
    assert noticed, log
    assert code == 1
    assert "Interrupted" in log
    assert len(fake_arctic.log) == 1  # no request after Ctrl+C


def test_error_in_main_loop_stops_the_downloads(fake_arctic, tmp_path, config_path):
    """After an unexpected error (here the manifest cannot be written) no more months are
    downloaded, since none of them could be recorded."""
    months = ["2020-01", "2020-02", "2020-03", "2020-04"]
    fake_arctic.records["comments"] = [r for i, ym in enumerate(months)
                                       for r in make_records(1000, "AskReddit", *month_bounds(ym), prefix=f"m{i}_")]
    child = start_arctic(fake_arctic, tmp_path / "out", config_path, "--value", "AskReddit",
                         "--kind", "comments", "--start", "2020-01", "--end", "2020-04", mode="manifest-fails")

    code, log = child.finish()

    assert code == 1
    assert "No space left on device" in log
    april = month_bounds("2020-04")[0]
    assert [r for r in fake_arctic.searches() if int(r["params"]["after"]) >= april - 1] == []
