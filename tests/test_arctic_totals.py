"""--totals: exact monthly counts from the fake Arctic Shift API, nothing downloaded."""
import csv

from conftest import PYTHON_SCRIPT, run_arctic, run_filter
from fake_arctic import make_records, month_bounds

JAN, FEB = month_bounds("2020-01"), month_bounds("2020-02")
TWO_MONTHS = ("--start", "2020-01", "--end", "2020-02")


def fill(fake):
    fake.records["comments"] = (make_records(30, "AskReddit", *JAN, prefix="cj")
                                + make_records(20, "AskReddit", *FEB, prefix="cf"))
    fake.records["posts"] = (make_records(5, "AskReddit", *JAN, kind="posts", prefix="pj")
                             + make_records(3, "AskReddit", *FEB, kind="posts", prefix="pf"))


def read_totals(out):
    with open(out / "_monthly_totals.csv", newline="", encoding="utf-8") as f:
        return {row["month"]: row for row in csv.DictReader(f)}


def test_totals_match_record_counts(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--value", "AskReddit", "--totals", *TWO_MONTHS)

    assert result.returncode == 0, result.stderr
    totals = read_totals(out)
    assert totals["2020-01"]["value"] == "AskReddit"
    assert (totals["2020-01"]["comments_total"], totals["2020-01"]["submissions_total"]) == ("30", "5")
    assert (totals["2020-02"]["comments_total"], totals["2020-02"]["submissions_total"]) == ("20", "3")
    assert totals["2020-01"]["comments_source"] == "exact_count"


def test_totals_download_nothing(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    out = tmp_path / "out"

    run_arctic(fake_arctic, out, config_path, "--value", "AskReddit", "--totals", *TWO_MONTHS)

    assert fake_arctic.searches() == []
    assert sorted(p.name for p in out.iterdir()) == ["_monthly_totals.csv", "_run.lock"]


def test_totals_use_statistics_when_available(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    fake_arctic.statistics = {"2020-01"}
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--value", "AskReddit", "--totals", *TWO_MONTHS)

    assert result.returncode == 0, result.stderr
    totals = read_totals(out)
    assert totals["2020-01"]["comments_source"] == "statistics"
    assert totals["2020-01"]["comments_total"] == "30"
    assert totals["2020-02"]["comments_source"] == "exact_count"


def test_totals_rerun_only_counts_missing(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    out = tmp_path / "out"
    args = ("--value", "AskReddit", "--totals")
    assert run_arctic(fake_arctic, out, config_path, *args, "--start", "2020-01", "--end", "2020-01").returncode == 0
    requests = len(fake_arctic.log)

    assert run_arctic(fake_arctic, out, config_path, *args, "--start", "2020-01", "--end", "2020-01").returncode == 0
    assert len(fake_arctic.log) == requests

    assert run_arctic(fake_arctic, out, config_path, *args, *TWO_MONTHS).returncode == 0
    assert set(read_totals(out)) == {"2020-01", "2020-02"}


def test_totals_by_author(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    out = tmp_path / "out"

    result = run_arctic(fake_arctic, out, config_path, "--field", "author", "--value", "user3",
                        "--kind", "comments", "--totals", *TWO_MONTHS)

    assert result.returncode == 0, result.stderr
    totals = read_totals(out)
    assert totals["2020-01"]["comments_total"] == str(sum(1 for i in range(30) if i % 7 == 3))
    assert totals["2020-01"]["submissions_total"] == ""


def test_totals_failed_month_exits_1_and_is_counted_next_run(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    # 3 for the attempts of the monthly statistics (then exact counts), 4 for those of the first count
    fake_arctic.failures = [(500, {})] * 7
    out = tmp_path / "out"
    args = ("--value", "AskReddit", "--kind", "comments", "--totals", *TWO_MONTHS)

    first = run_arctic(fake_arctic, out, config_path, *args)

    assert first.returncode == 1
    assert "AskReddit|comments|2020-0" in first.stderr
    assert len(read_totals(out)) == 1
    assert run_arctic(fake_arctic, out, config_path, *args).returncode == 0
    assert {m: r["comments_total"] for m, r in read_totals(out).items()} == {"2020-01": "30", "2020-02": "20"}


def test_totals_need_source_arctic(dump_dir, tmp_path, config_path):
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path, "--totals")
    assert result.returncode == 2
    assert "--totals needs --source arctic" in result.stderr


def test_totals_and_sample_together_are_refused(fake_arctic, tmp_path, config_path):
    result = run_arctic(fake_arctic, tmp_path / "out", config_path, "--value", "AskReddit",
                        "--totals", "--sample", "10", *TWO_MONTHS)
    assert result.returncode == 2
    assert "--totals only counts" in result.stderr


def test_subreddit_and_author_with_the_same_name_are_counted_apart(fake_arctic, tmp_path, config_path):
    authored = [{**r, "author": "foo"} for r in make_records(4, "other", *JAN, prefix="a")]
    fake_arctic.records["comments"] = make_records(30, "foo", *JAN, prefix="s") + authored
    out = tmp_path / "out"
    args = ("--value", "foo", "--kind", "comments", "--totals", "--start", "2020-01", "--end", "2020-01")

    assert run_arctic(fake_arctic, out, config_path, "--field", "subreddit", *args).returncode == 0
    assert run_arctic(fake_arctic, out, config_path, "--field", "author", *args).returncode == 0

    with open(out / "_monthly_totals.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert sorted((r.get("field"), r["value"], r["comments_total"]) for r in rows) == [
        ("author", "foo", "4"), ("subreddit", "foo", "30")]


def test_totals_redo_counts_again(fake_arctic, tmp_path, config_path):
    fill(fake_arctic)
    out = tmp_path / "out"
    args = ("--value", "AskReddit", "--kind", "comments", "--totals", "--start", "2020-01", "--end", "2020-01")
    assert run_arctic(fake_arctic, out, config_path, *args).returncode == 0
    fake_arctic.records["comments"] += make_records(5, "AskReddit", *JAN, prefix="late")

    result = run_arctic(fake_arctic, out, config_path, *args, "--redo")

    assert result.returncode == 0, result.stderr
    assert read_totals(out)["2020-01"]["comments_total"] == "35"
