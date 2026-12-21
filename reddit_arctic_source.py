"""Download Reddit comments and posts from the Arctic Shift API.

Used by `reddit_zst_filter_zstandard.py --source arctic`, for those who don't
have the monthly dump torrents. API: https://arctic-shift.photon-reddit.com
"""
import calendar
import csv
import hashlib
import json
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterator, List, Optional, Tuple

import requests

from reddit_filter_utils import field_matches

DEFAULT_API = "https://arctic-shift.photon-reddit.com"
USER_AGENT = "reddit-dump-extractor (+https://github.com/SanGreel/reddit-dump-extractor)"

# CLI kind -> (API endpoint, file name prefix as in the dumps)
KINDS = {"comments": ("comments", "RC"), "submissions": ("posts", "RS")}

# Fields the API can filter on
FILTER_FIELDS = ("subreddit", "author")

MIN_PAGE = 100  # limit=auto returns >= 100 rows unless the range is exhausted

DEFAULT_SEED = "reddit-dump-extractor-v1"
# Aim for about this many records per sample time slot (by API endpoint)
SLOT_TARGETS = {"comments": 1000, "posts": 200}
NICE_MINUTES = [1, 2, 3, 5, 10, 15, 20, 30, 60, 120, 180, 240, 360, 480, 720,
                1440, 2880, 4320, 10080]


def to_int(v) -> Optional[int]:
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def month_bounds(ym: str) -> Tuple[int, int]:
    """Unix times of the first second of month ym and of the next month."""
    y, m = map(int, ym.split("-"))
    start = int(datetime(y, m, 1, tzinfo=timezone.utc).timestamp())
    end = start + calendar.monthrange(y, m)[1] * 86400
    return start, end


def month_list(start: str, end: str) -> List[str]:
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    out = []
    while (y, m) <= (ey, em):
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


# Days after a month ends before it counts as ready: the API keeps updating records
# (scores, comment counts) for about 36 hours after they are posted
READY_DAYS = 3


def last_ready_month(now: Optional[datetime] = None) -> str:
    """The last month that ended at least READY_DAYS ago."""
    t = (now or datetime.now(timezone.utc)) - timedelta(days=READY_DAYS)
    y, m = (t.year - 1, 12) if t.month == 1 else (t.year, t.month - 1)
    return f"{y}-{m:02d}"


def slot_order(seed: str, value: str, ym: str, n_slots: int) -> List[int]:
    """Fixed pseudo-random order of slot numbers (the same on every computer)."""
    key = lambda i: hashlib.sha256(f"{seed}|{value.lower()}|{ym}|{i}".encode()).hexdigest()  # noqa: E731
    return sorted(range(n_slots), key=key)


def choose_slot_minutes(month_count: int, month_minutes: int, slot_target: int) -> int:
    if month_count <= 0:
        return month_minutes
    ideal = month_minutes * slot_target / month_count
    fitting = [m for m in NICE_MINUTES if m <= ideal]
    return fitting[-1] if fitting else NICE_MINUTES[0]


def download_month(client: "ArcticClient", endpoint: str, field: str, values, typed: List[str], ym: str,
                   writer, fields: Optional[List[str]] = None) -> int:
    """Fetch month ym for each value in typed (as typed in --value) and add the records to writer.

    Records are checked with the same rule as for dumps (field_matches against the
    lowercase values), so both sources keep the same records. With fields, only those
    fields (and the filter field) are requested. Returns the number of records added.
    """
    start, end = month_bounds(ym)
    api_fields = list(dict.fromkeys([*fields, field])) if fields else None
    added = 0
    for value in typed:
        for record in client.fetch_range(endpoint, field, value, start, end, api_fields):
            if field_matches(record, field, values, False):
                writer.add(record)
                added += 1
    return added


TOTALS_NAME = "_monthly_totals.csv"
TOTALS_COLUMNS = ["field", "value", "month", "comments_total", "comments_source",
                  "submissions_total", "submissions_source"]


def read_totals(path: str) -> Dict[Tuple[str, str, str], dict]:
    """Rows of the totals file keyed by (field, value in lowercase, month)."""
    totals = {}
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                totals[(row["field"], row["value"].lower(), row["month"])] = row
    return totals


def write_totals(path: str, totals: Dict[Tuple[str, str, str], dict]):
    tmp = path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=TOTALS_COLUMNS, restval="")
        writer.writeheader()
        for key in sorted(totals):
            writer.writerow(totals[key])
    os.replace(tmp, path)


def count_totals(client: "ArcticClient", field: str, typed: List[str], months: List[str], kinds: List[str],
                 path: str, log: logging.Logger, redo: bool = False) -> List[str]:
    """Count records per value, month and kind into the totals CSV at path.

    Uses the API's precomputed monthly statistics where it has them (subreddits,
    from 2018 on), else exact counts. Months already in the file are not counted
    again, unless redo. Returns the "value|kind|month" entries that could not be counted.
    """
    totals = read_totals(path)
    failed = []
    for kind in kinds:
        endpoint = KINDS[kind][0]
        for value in typed:
            missing = [ym for ym in months
                       if redo or totals.get((field, value.lower(), ym), {}).get(f"{kind}_total") in (None, "")]
            if not missing:
                continue
            statistics = {}
            if field == "subreddit":
                try:
                    statistics = client.time_series_counts(endpoint, value, missing[0], missing[-1])
                except Stop:
                    raise
                except Exception as exc:  # noqa: BLE001 - fall back to exact counts
                    log.warning(f"Monthly statistics for {value} {kind} not available ({type(exc).__name__})")
            for ym in missing:
                try:
                    if ym in statistics:
                        count, source = statistics[ym], "statistics"
                    else:
                        a, b = month_bounds(ym)
                        count, source = client.exact_count(endpoint, field, value, a, b), "exact_count"
                except Stop:
                    raise
                except Exception as exc:  # noqa: BLE001 - counted again on the next run
                    failed.append(f"{value}|{kind}|{ym}")
                    log.error(f"Could not count {value}|{kind}|{ym}: {type(exc).__name__}: {str(exc)[:200]}")
                    continue
                row = totals.setdefault((field, value.lower(), ym), {"field": field, "value": value, "month": ym})
                row[f"{kind}_total"] = count
                row[f"{kind}_source"] = source
            write_totals(path, totals)
            log.info(f"Counted {kind} of {field}={value}: {len(missing)} month(s)")
    return failed


class SamplePlan:
    """How each value-month is sampled: slot length and the slots each batch used.

    Saved as JSON next to the data. A saved plan always wins over the command
    line (its seed and records per batch), so later batches continue exactly
    where earlier ones stopped and any batch can be reproduced.
    """

    def __init__(self, path: str, seed: str, slot_target: int, target: int, log: logging.Logger):
        self.path = path
        self.lock = threading.Lock()
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                self.data = json.load(f)
            if self.data["seed"] != seed or self.data["target"] != target:
                log.info(f"Using the saved sample plan {path} (seed {self.data['seed']!r}, "
                         f"{self.data['target']:,} records per batch) instead of seed {seed!r}, "
                         f"{target:,} records, so batches stay consistent")
        else:
            self.data = {"seed": seed, "slot_target": slot_target, "target": target, "entries": {}}

    @property
    def seed(self) -> str:
        return self.data["seed"]

    @property
    def target(self) -> int:
        return self.data["target"]

    def entry(self, value: str, ym: str, count_for) -> dict:
        """The plan of one value-month; count_for() is called only when it is new."""
        key = f"{value.lower()}|{ym}"
        with self.lock:
            entry = self.data["entries"].get(key)
        if entry is not None:
            return entry
        count = count_for()
        start, end = month_bounds(ym)
        month_minutes = (end - start) // 60
        entry = {
            "count_estimate": count,
            # a month with fewer records than one batch is one slot: batch 1 takes it all
            "slot_minutes": month_minutes if count <= self.target
            else choose_slot_minutes(count, month_minutes, self.data["slot_target"]),
            "batches": {},
        }
        with self.lock:
            return self.data["entries"].setdefault(key, entry)

    def set_batch(self, value: str, ym: str, batch: int, info: dict):
        with self.lock:
            self.data["entries"][f"{value.lower()}|{ym}"]["batches"][str(batch)] = info

    def save(self):
        with self.lock:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.data, f, indent=1, sort_keys=True)
            os.replace(tmp, self.path)


def sample_month(client: "ArcticClient", plan: SamplePlan, endpoint: str, field: str, values, value: str,
                 ym: str, batch: int, writer, fields: Optional[List[str]], count_for) -> dict:
    """Add batch `batch` of the sample of one value-month to writer.

    The month is cut into equal time slots, put in a fixed pseudo-random order
    (slot_order). Batch 1 takes whole slots from the top of that order until it
    has at least plan.target records; batch K continues where batch K-1 stopped,
    so batches never overlap and all of them together are the full month. A batch
    that is already in the plan takes exactly its saved slots again: the API's
    records can change, and picking anew could overlap the batches after it. Each
    record gets `batch` and `slot_start`.

    Returns {"rows", "complete_month", "batch_info"}; save batch_info in the plan
    (plan.set_batch) once the output is written.
    """
    entry = plan.entry(value, ym, lambda: count_for(value, ym))
    start, end = month_bounds(ym)
    slot_s = entry["slot_minutes"] * 60
    n_slots = -(-(end - start) // slot_s)
    saved = entry["batches"].get(str(batch))
    if saved is not None:
        first, last = saved["start_pos"], saved["end_pos"]
    else:
        earlier = {int(b): v for b, v in entry["batches"].items() if int(b) < batch}
        if earlier and max(v["end_pos"] for v in earlier.values()) >= n_slots:
            return {"rows": 0, "complete_month": True, "batch_info": None}  # earlier batches took it all
        for b in range(1, batch):
            if b not in earlier:
                raise RuntimeError(f"batch {b} is missing for {value} {ym} - run --batch {b} first")
        first, last = max((v["end_pos"] for v in earlier.values()), default=0), None
    order = slot_order(plan.seed, value, ym, n_slots)
    api_fields = list(dict.fromkeys([*fields, field])) if fields else None
    pos, rows = first, 0
    while pos < n_slots and (rows < plan.target if last is None else pos < last):
        s0 = start + order[pos] * slot_s
        s1 = min(s0 + slot_s, end)
        for record in client.fetch_range(endpoint, field, value, s0, s1, api_fields):
            if field_matches(record, field, values, False):
                writer.add({**record, "batch": batch, "slot_start": s0})
                rows += 1
        pos += 1
    return {"rows": rows, "complete_month": pos >= n_slots,
            "batch_info": {"start_pos": first, "end_pos": pos, "rows": rows}}


class Stop(Exception):
    """The run is stopping (Ctrl+C): end the current request loop."""


class ServerTimeout(Exception):
    """HTTP 422 from Arctic Shift: the server gave up on a (too heavy) query."""


class ArcticClient:
    """Polite API client: shared rate limit, retries with back-off, 429 handling.

    One client can be shared by several threads; min_interval is the minimum
    time between two requests across all of them.
    """

    Stop = Stop

    def __init__(self, base_url: str, min_interval: float, log: logging.Logger, retry_delay: float = 5.0):
        self.base = base_url.rstrip("/")
        self.min_interval = min_interval
        self.log = log
        self.retry_delay = retry_delay
        self.lock = threading.Lock()
        self.next_time = 0.0
        self.local = threading.local()
        self.requests = 0
        self.stop = threading.Event()
        self.no_fields = set()  # endpoints that rejected the fields= parameter

    def session(self) -> requests.Session:
        if not hasattr(self.local, "s"):
            self.local.s = requests.Session()
            self.local.s.headers["User-Agent"] = USER_AGENT
        return self.local.s

    def _wait_turn(self):
        with self.lock:
            now = time.time()
            wait = self.next_time - now
            self.next_time = max(now, self.next_time) + self.min_interval
        if wait > 0:
            self.sleep(wait)

    def sleep(self, seconds: float):
        if self.stop.wait(seconds):
            raise Stop()

    def get(self, path: str, params: dict, attempts: int = 8, raise_422: bool = False) -> list:
        if path in self.no_fields:
            params = {k: v for k, v in params.items() if k != "fields"}
        delay = self.retry_delay
        for attempt in range(1, attempts + 1):
            if self.stop.is_set():
                raise Stop()
            self._wait_turn()
            try:
                r = self.session().get(self.base + path, params=params, timeout=90)
                self.requests += 1
                if r.status_code == 429:
                    reset = to_int(r.headers.get("X-RateLimit-Reset"))
                    reset = 60 if reset is None else reset
                    self.log.warning(f"Arctic Shift: rate limited, waiting {reset}s")
                    with self.lock:
                        self.next_time = max(self.next_time, time.time() + reset + 1)
                    continue
                if r.status_code == 422 and raise_422:
                    raise ServerTimeout()
                if r.status_code == 400 and "fields" in params:
                    self.no_fields.add(path)
                    self.log.warning(f"Arctic Shift rejected 'fields' on {path}; requesting full records")
                    params = {k: v for k, v in params.items() if k != "fields"}
                    continue
                r.raise_for_status()
                js = r.json()
                if js.get("error"):
                    raise RuntimeError(f"API error: {js['error']}")
                return js.get("data") or []
            except (requests.RequestException, ValueError, RuntimeError) as exc:
                if attempt == attempts:
                    raise
                self.log.warning(f"Arctic Shift request failed ({type(exc).__name__}: {str(exc)[:120]}), "
                                 f"retry {attempt}/{attempts - 1} in {delay}s")
                self.sleep(delay)
                delay = min(delay * 2, 300)
        raise RuntimeError(f"Arctic Shift: no answer from {path} after {attempts} attempts")

    def fetch_range(self, endpoint: str, field: str, value: str, start: int, end: int,
                    fields: Optional[List[str]] = None) -> Iterator[dict]:
        """Yield every record with start <= created_utc < end where field == value, oldest first.

        endpoint is "comments" or "posts"; field is "subreddit" or "author".
        With fields, only those keys are requested and yielded (id and created_utc
        are requested too, for paging).

        Arctic Shift answers HTTP 422 when a query takes it too long. Then the same
        request tends to fail again, while a lighter one succeeds. So on a 422 the
        query window is made smaller (down to 1 minute) and the page size switches
        between "auto" and 100; after successes the window grows back. Only if even
        the smallest queries keep failing for ~25 minutes does the month fail.
        """
        path = f"/api/{endpoint}/search"
        params = {field: value, "sort": "asc"}
        if fields:
            params["fields"] = ",".join(dict.fromkeys(["id", "created_utc", *fields]))
        full_span = end - start + 1
        cursor, last_ts, boundary_ids, stuck = start - 1, None, set(), 0
        span, limit, timeouts, wait = full_span, "auto", 0, self.retry_delay
        while True:
            hi = min(end, cursor + span)  # query window (cursor, hi]
            try:
                page = self.get(path, {**params, "after": cursor, "before": hi + 1, "limit": limit},
                                raise_422=True)
            except ServerTimeout:
                timeouts += 1
                limit = "100" if limit == "auto" else "auto"
                if span > 60:
                    span = max(60, span // 4)  # lighter query, try again at once
                    continue
                if timeouts >= 30:
                    raise RuntimeError(f"server keeps timing out (HTTP 422) at {cursor} even for "
                                       f"1-minute queries")
                if timeouts in (6, 15, 25):
                    self.log.warning(f"{field}={value}: server timeouts (HTTP 422), still retrying "
                                     f"with small queries, waiting {wait:.0f}s")
                self.sleep(wait)
                wait = min(wait * 2, 120)
                continue
            timeouts, wait = 0, self.retry_delay
            new = 0
            for d in page:
                ts = to_int(d.get("created_utc"))
                if ts is None or ts < start or ts >= end:
                    continue
                if last_ts is not None and (ts < last_ts or (ts == last_ts and d.get("id") in boundary_ids)):
                    continue  # already yielded
                if ts != last_ts:
                    last_ts, boundary_ids = ts, set()
                boundary_ids.add(d.get("id"))
                new += 1
                yield {k: d[k] for k in fields if k in d} if fields else d
            if len(page) < MIN_PAGE:  # this window is exhausted
                if hi >= end:
                    return
                cursor = hi
                span = min(full_span, span * 2)  # things work: grow the window again
                stuck = 0
                continue
            page_last = max(to_int(d.get("created_utc")) or 0 for d in page)
            if page_last >= end:
                return
            if new == 0:
                # a page full of already-seen records from one second: "auto" pages vary in
                # size, so ask again a few times for a bigger page before stepping over it
                stuck += 1
                if stuck <= 5:
                    limit = "auto"
                    continue
                self.log.warning(f"{field}={value}: more records in one second than one page holds "
                                 f"at {page_last}; some may be skipped")
                cursor, stuck = max(cursor + 1, page_last), 0
                if cursor >= end:
                    return
            else:
                stuck = 0
                cursor = page_last - 1  # re-read the last second (dedup above)

    def time_series_counts(self, endpoint: str, value: str, start_ym: str, end_ym: str) -> Dict[str, int]:
        """{YYYY-MM: count} of a subreddit's comments or posts from the API's precomputed
        monthly statistics (fast; available from 2018 on)."""
        s, _ = month_bounds(start_ym)
        _, e = month_bounds(end_ym)
        data = self.get("/api/time_series", {"key": f"r/{value}/{endpoint}/count",
                                              "precision": "month", "after": s, "before": e},
                        attempts=3)
        out = {}
        for b in data:
            t = to_int(b.get("date"))
            if t is None:
                continue
            t = t / 1000 if t > 1e11 else t
            out[datetime.fromtimestamp(t + 2 * 86400, timezone.utc).strftime("%Y-%m")] = to_int(b.get("value")) or 0
        return out

    def exact_count(self, endpoint: str, field: str, value: str, a: int, b: int, attempts: int = 4) -> int:
        """Exact number of records with a <= created_utc < b where field == value.

        Asks the aggregate endpoint for counts grouped by the filter field itself
        (aggregate=subreddit or author): grouping by created_utc answers every
        bucket with 0 on the live API (checked December 2026). Windows that time
        out (HTTP 422) are split into 4 smaller ones, down to 1 hour; 1-hour windows
        are retried with waits. The API's after and before are both exclusive, so
        after is x - 1.
        """
        path = f"/api/{endpoint}/search/aggregate"
        total, stack, small_fails, wait = 0, [(a, b)], 0, self.retry_delay
        while stack:
            x, y = stack.pop()
            try:
                data = self.get(path, {"aggregate": field, field: value, "after": x - 1, "before": y},
                                attempts=attempts, raise_422=True)
            except ServerTimeout:
                if y - x > 3600:
                    step = -(-(y - x) // 4)
                    stack.extend((z, min(z + step, y)) for z in range(x, y, step))
                    continue
                small_fails += 1
                if small_fails > 20:
                    raise RuntimeError(f"aggregate keeps timing out (HTTP 422) at {x}")
                self.sleep(wait)
                wait = min(wait * 2, 120)
                stack.append((x, y))
                continue
            total += sum(to_int(r.get("count")) or 0 for r in data
                         if str(r.get("key", value)).lower() == value.lower())
        return total

    def month_count(self, endpoint: str, field: str, value: str, ym: str) -> int:
        """Approximate number of records in one month (only used to choose the sample
        slot length). Tries the aggregate endpoint, then estimates the rate from three
        short pages."""
        start, end = month_bounds(ym)
        try:
            return self.exact_count(endpoint, field, value, start, end, attempts=2)
        except Stop:
            raise
        except Exception:  # noqa: BLE001
            pass
        # fixed page size (not "auto", whose size varies with server load) so the estimate,
        # and therefore the slot length, is the same every time it is computed
        rates = []
        for k in range(3):
            p0 = start + (end - start) * k // 3
            page = self.get(f"/api/{endpoint}/search",
                            {field: value, "after": p0 - 1, "before": end, "limit": 100,
                             "sort": "asc", "fields": "id,created_utc"})
            times = [t for t in (to_int(d.get("created_utc")) for d in page) if t is not None and t < end]
            if len(times) >= MIN_PAGE:
                rates.append(len(times) / max(1, max(times) - p0))
            else:
                rates.append(len(times) / max(1, end - p0))
        return int(sum(rates) / len(rates) * (end - start))
