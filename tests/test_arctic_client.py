"""ArcticClient against the local fake API (tests/fake_arctic.py): no network."""
import logging

import pytest

from fake_arctic import FakeArctic, make_records, month_bounds
from reddit_arctic_source import ArcticClient

START, END = month_bounds("2020-01")


@pytest.fixture
def fake():
    with FakeArctic() as server:
        yield server


def client_for(fake):
    return ArcticClient(fake.url, min_interval=0, log=logging.getLogger("test"), retry_delay=0)


def fetch_ids(fake, **kwargs):
    records = list(client_for(fake).fetch_range("comments", "subreddit", "AskReddit", START, END, **kwargs))
    return [r.get("id") for r in records], records


def test_fetch_range_returns_every_record_once(fake):
    fake.records["comments"] = make_records(450, "AskReddit", START, END)

    ids, records = fetch_ids(fake)

    assert len(ids) == 450 and len(set(ids)) == 450
    times = [r["created_utc"] for r in records]
    assert times == sorted(times)


def test_value_case_does_not_matter(fake):
    fake.records["comments"] = make_records(30, "AskReddit", START, END)

    records = list(client_for(fake).fetch_range("comments", "subreddit", "askreddit", START, END))

    assert len(records) == 30


def test_records_outside_the_range_are_left_out(fake):
    fake.records["comments"] = (make_records(5, "AskReddit", START - 100, START, prefix="before")
                                + make_records(20, "AskReddit", START, END)
                                + make_records(5, "AskReddit", END, END + 100, prefix="after"))

    ids, _ = fetch_ids(fake)

    assert sorted(ids) == sorted(f"r{i}" for i in range(20))


def test_records_sharing_one_second_are_not_duplicated(fake):
    same_second = [{"id": f"s{i}", "subreddit": "AskReddit", "created_utc": START + 10} for i in range(150)]
    later = make_records(50, "AskReddit", START + 100, END, prefix="l")
    fake.records["comments"] = same_second + later

    ids, _ = fetch_ids(fake)

    assert len(ids) == 200 and len(set(ids)) == 200


def test_rate_limit_waits_and_retries(fake):
    fake.records["comments"] = make_records(120, "AskReddit", START, END)
    fake.failures = [(429, {"X-RateLimit-Reset": "0"})]

    ids, _ = fetch_ids(fake)

    assert len(set(ids)) == 120


def test_server_error_is_retried(fake):
    fake.records["comments"] = make_records(120, "AskReddit", START, END)
    fake.failures = [(500, {}), (502, {})]

    ids, _ = fetch_ids(fake)

    assert len(set(ids)) == 120


def test_server_timeout_shrinks_window(fake):
    fake.records["comments"] = make_records(300, "AskReddit", START, END)
    fake.max_window_seconds = 86400

    ids, _ = fetch_ids(fake)

    assert len(set(ids)) == 300


def test_fields_rejected_falls_back_to_full_records(fake):
    fake.records["comments"] = make_records(120, "AskReddit", START, END)
    fake.reject_fields = True

    ids, records = fetch_ids(fake, fields=["id", "body"])

    assert len(set(ids)) == 120
    assert all(set(r) == {"id", "body"} for r in records)


def test_fields_always_include_id_and_created_utc(fake):
    fake.records["comments"] = make_records(120, "AskReddit", START, END)

    records = list(client_for(fake).fetch_range("comments", "subreddit", "AskReddit", START, END,
                                                fields=["body"]))

    requested = fake.searches()[0]["params"]["fields"].split(",")
    assert {"id", "created_utc", "body"} <= set(requested)
    assert len(records) == 120
    assert all(set(r) == {"body"} for r in records)


def test_filter_by_author(fake):
    fake.records["comments"] = make_records(70, "AskReddit", START, END)

    records = list(client_for(fake).fetch_range("comments", "author", "USER3", START, END))

    assert len(records) == 10
    assert all(r["author"] == "user3" for r in records)
    assert "author" in fake.searches()[0]["params"]


def test_exact_count_matches_records(fake):
    fake.records["posts"] = make_records(321, "AskReddit", START, END, kind="posts")

    assert client_for(fake).exact_count("posts", "subreddit", "AskReddit", START, END) == 321


def test_exact_count_splits_windows_that_time_out(fake):
    fake.records["comments"] = make_records(500, "AskReddit", START, END)
    fake.failures = [(422, {})]

    assert client_for(fake).exact_count("comments", "subreddit", "AskReddit", START, END) == 500


def test_time_series_counts_from_statistics(fake):
    fake.records["comments"] = make_records(40, "AskReddit", START, END)
    fake.statistics = {"2020-01"}

    counts = client_for(fake).time_series_counts("comments", "AskReddit", "2020-01", "2020-02")

    assert counts == {"2020-01": 40}


def test_stop_ends_fetch(fake):
    fake.records["comments"] = make_records(450, "AskReddit", START, END)
    client = client_for(fake)
    client.stop.set()

    with pytest.raises(ArcticClient.Stop):
        list(client.fetch_range("comments", "subreddit", "AskReddit", START, END))


def test_month_count_uses_counts_by_field(fake):
    fake.records["comments"] = make_records(321, "AskReddit", START, END)

    assert client_for(fake).month_count("comments", "subreddit", "AskReddit", "2020-01") == 321


def test_month_count_estimates_when_counts_fail(fake):
    fake.records["comments"] = make_records(3000, "AskReddit", START, END)
    fake.failures = [(500, {})] * 2  # month_count tries the count twice

    estimate = client_for(fake).month_count("comments", "subreddit", "AskReddit", "2020-01")

    assert 2000 < estimate < 4500
