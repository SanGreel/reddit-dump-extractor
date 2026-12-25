"""--sample: reproducible random samples in batches, from the fake Arctic Shift API."""
import json

from conftest import PYTHON_SCRIPT, read_parquet_output, run_arctic, run_filter
from fake_arctic import make_records, month_bounds

START, END = month_bounds("2020-01")
JAN = ("--start", "2020-01", "--end", "2020-01")


def sample(fake, out, config_path, *args):
    return run_arctic(fake, out, config_path, "--format", "parquet", "--value", "AskReddit",
                      "--kind", "comments", *JAN, *args)


def sample_ids(out, batch=1):
    return read_parquet_output(out, f"RC_2020-01_sample_b{batch}")["id"].tolist()


def plan_entry(out, key="askreddit|2020-01"):
    plan = json.loads((out / "_sample_plan_subreddit_comments.json").read_text(encoding="utf-8"))
    return plan["entries"][key]


def last_record(out):
    return json.loads((out / "_manifest.jsonl").read_text(encoding="utf-8").splitlines()[-1])


def test_sample_is_reproducible(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)

    first = sample(fake_arctic, tmp_path / "a", config_path, "--sample", "100")
    second = sample(fake_arctic, tmp_path / "b", config_path, "--sample", "100")

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    ids = sample_ids(tmp_path / "a")
    assert 100 <= len(ids) < 600
    assert ids == sample_ids(tmp_path / "b")


def test_other_seed_gives_other_sample(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)

    sample(fake_arctic, tmp_path / "a", config_path, "--sample", "100")
    sample(fake_arctic, tmp_path / "b", config_path, "--sample", "100", "--seed", "other")

    assert sample_ids(tmp_path / "a") != sample_ids(tmp_path / "b")


def test_batches_do_not_overlap_and_cover_month(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)
    out = tmp_path / "out"
    batches = []
    for batch in range(1, 20):
        result = sample(fake_arctic, out, config_path, "--sample", "100", "--batch", str(batch))
        assert result.returncode == 0, result.stderr
        record = last_record(out)
        if record["rows"]:
            batches.append(set(sample_ids(out, batch)))
        if record["complete_month"]:
            break

    assert len(batches) > 1
    assert set().union(*batches) == {f"r{i}" for i in range(600)}
    assert sum(len(b) for b in batches) == 600  # pairwise disjoint


def test_small_month_is_complete_in_batch_one(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(60, "AskReddit", START, END)
    out = tmp_path / "out"

    result = sample(fake_arctic, out, config_path, "--sample", "100")

    assert result.returncode == 0, result.stderr
    assert len(sample_ids(out)) == 60
    assert last_record(out)["complete_month"] is True


def test_batch_two_needs_batch_one(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)
    out = tmp_path / "out"

    result = sample(fake_arctic, out, config_path, "--sample", "100", "--batch", "2")

    assert result.returncode == 1
    record = last_record(out)
    assert record["status"] == "failed"
    assert "run --batch 1 first" in record["error"]


def test_saved_plan_is_reused_with_other_target(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)
    out = tmp_path / "out"
    assert sample(fake_arctic, out, config_path, "--sample", "100").returncode == 0
    ids = sample_ids(out)

    again = sample(fake_arctic, out, config_path, "--sample", "50", "--redo")

    assert again.returncode == 0, again.stderr
    assert "saved sample plan" in again.stderr
    assert sample_ids(out) == ids


def test_sample_rows_carry_batch_and_slot_start(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)
    out = tmp_path / "out"

    sample(fake_arctic, out, config_path, "--sample", "100", "--fields", "id,body")

    df = read_parquet_output(out, "RC_2020-01_sample_b1")
    assert list(df.columns) == ["id", "body", "batch", "slot_start"]
    assert set(df["batch"].astype(int)) == {1}
    slot_starts = df["slot_start"].astype(int)
    assert ((slot_starts >= START) & (slot_starts < END)).all()


def test_sample_plan_file_is_written(fake_arctic, tmp_path, config_path):
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)
    out = tmp_path / "out"

    sample(fake_arctic, out, config_path, "--sample", "100")

    plan = json.loads((out / "_sample_plan_subreddit_comments.json").read_text(encoding="utf-8"))
    assert plan["seed"] == "reddit-dump-extractor-v1" and plan["target"] == 100
    entry = plan["entries"]["askreddit|2020-01"]
    assert entry["count_estimate"] == 600
    assert entry["batches"]["1"]["start_pos"] == 0 and entry["batches"]["1"]["rows"] >= 100


def test_sample_needs_source_arctic(dump_dir, tmp_path, config_path):
    result = run_filter(PYTHON_SCRIPT, dump_dir, tmp_path / "out", config_path, "--sample", "10")
    assert result.returncode == 2
    assert "--sample needs --source arctic" in result.stderr


def test_batch_needs_sample(fake_arctic, tmp_path, config_path):
    result = sample(fake_arctic, tmp_path / "out", config_path, "--batch", "2")
    assert result.returncode == 2
    assert "--batch needs --sample" in result.stderr


def test_samples_of_subreddit_and_author_with_the_same_name_are_planned_apart(fake_arctic, tmp_path, config_path):
    authored = [{**r, "author": "foo"} for r in make_records(60, "other", START, END, prefix="a")]
    fake_arctic.records["comments"] = make_records(600, "foo", START, END, prefix="s") + authored
    out = tmp_path / "out"

    def run(field, batch):
        result = run_arctic(fake_arctic, out, config_path, "--value", "foo", "--field", field, "--kind", "comments",
                            *JAN, "--sample", "100", "--batch", str(batch))
        assert result.returncode == 0, result.stderr
        return last_record(out)

    run("subreddit", 1)
    by_author = run("author", 1)
    subreddit_batch_2 = run("subreddit", 2)

    assert (by_author["rows"], by_author["complete_month"]) == (60, True)  # fewer than 100: the whole month
    assert subreddit_batch_2["rows"] >= 100 and not subreddit_batch_2["complete_month"]


def test_batch_run_again_takes_the_same_slots(fake_arctic, tmp_path, config_path):
    """A batch run again takes exactly its saved slots, even when the API now has other
    records, so it never overlaps the batches after it."""
    fake_arctic.records["comments"] = make_records(600, "AskReddit", START, END)
    out = tmp_path / "out"
    assert sample(fake_arctic, out, config_path, "--sample", "100").returncode == 0
    assert sample(fake_arctic, out, config_path, "--sample", "100", "--batch", "2").returncode == 0
    second = set(sample_ids(out, 2))
    saved = plan_entry(out)["batches"]["1"]
    fake_arctic.records["comments"] = fake_arctic.records["comments"][::2]  # half of them are gone now

    again = sample(fake_arctic, out, config_path, "--sample", "100", "--redo")

    assert again.returncode == 0, again.stderr
    first = set(sample_ids(out, 1))
    assert first and not first & second
    now = plan_entry(out)["batches"]["1"]
    assert (now["start_pos"], now["end_pos"]) == (saved["start_pos"], saved["end_pos"])
