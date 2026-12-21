"""A small local stand-in for the Arctic Shift API, so tests never use the network.

It serves the endpoints reddit_arctic_source uses, from records held in memory:
  /api/comments/search, /api/posts/search            filter by subreddit or author
  /api/comments/search/aggregate, /api/posts/...     counts per subreddit or author
  /api/time_series                                   precomputed monthly counts
"""
import calendar
import datetime
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

AUTO_PAGE = 250  # rows returned for limit=auto (the real API returns 100 to 1000)


def month_start(ts):
    d = datetime.datetime.fromtimestamp(ts, datetime.timezone.utc)
    return int(datetime.datetime(d.year, d.month, 1, tzinfo=datetime.timezone.utc).timestamp())


def ym_of(ts):
    return datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).strftime("%Y-%m")


class FakeArctic:
    """Context manager running the fake API on 127.0.0.1 in a thread.

    records:            {"comments": [...], "posts": [...]}
    failures:           [(status, headers), ...], one is popped per request and answered instead
    reject_fields:      answer 400 to requests that use fields=
    max_window_seconds: answer 422 ("server timeout") to searches over a longer window
    statistics:         months ("YYYY-MM") that /api/time_series knows about
    gate:               a threading.Event: requests are logged, then wait until it is set
    log:                every request as {"path": ..., "params": {...}}
    """

    def __init__(self):
        self.records = {"comments": [], "posts": []}
        self.failures = []
        self.reject_fields = False
        self.max_window_seconds = None
        self.statistics = set()
        self.gate = None
        self.log = []
        self.lock = threading.Lock()

    def __enter__(self):
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                url = urlparse(self.path)
                params = {k: v[0] for k, v in parse_qs(url.query).items()}
                with fake.lock:
                    fake.log.append({"path": url.path, "params": params})
                    failure = fake.failures.pop(0) if fake.failures else None
                if fake.gate is not None:
                    fake.gate.wait(60)
                if failure:
                    status, headers = failure
                    self.send_response(status)
                    for k, v in headers.items():
                        self.send_header(k, v)
                    self.end_headers()
                    return
                status, body = fake.answer(url.path, params)
                data = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()

    def searches(self):
        return [r for r in self.log if r["path"].endswith("/search")]

    # ---------------------------------------------------------------- endpoints
    def matching(self, kind, params):
        """Records of kind in (after, before), filtered by subreddit or author, oldest first."""
        after = int(params.get("after", -1))
        before = int(params.get("before", 2 ** 62))
        out = []
        for r in self.records[kind]:
            if not after < r["created_utc"] < before:
                continue
            if "subreddit" in params and str(r.get("subreddit", "")).lower() != params["subreddit"].lower():
                continue
            if "author" in params and str(r.get("author", "")).lower() != params["author"].lower():
                continue
            out.append(r)
        return sorted(out, key=lambda r: r["created_utc"])  # stable: ties keep their order

    def answer(self, path, params):
        parts = path.strip("/").split("/")
        if parts[:1] != ["api"]:
            return 404, {"error": "not found"}
        if parts[1:] == ["time_series"]:
            return 200, {"data": self.time_series(params)}
        kind = parts[1]
        if kind not in self.records:
            return 404, {"error": "not found"}
        if parts[2:] == ["search"]:
            return self.search(kind, params)
        if parts[2:] == ["search", "aggregate"]:
            return self.aggregate(kind, params)
        return 404, {"error": "not found"}

    def search(self, kind, params):
        if self.reject_fields and "fields" in params:
            return 400, {"error": "fields not supported"}
        if self.max_window_seconds is not None:
            window = int(params.get("before", 0)) - int(params.get("after", 0))
            if window > self.max_window_seconds:
                return 422, {"error": "Timeout. Maybe slow down a bit"}
        limit = params.get("limit", "auto")
        size = AUTO_PAGE if limit == "auto" else min(int(limit), 100)
        page = self.matching(kind, params)[:size]
        if "fields" in params:
            keep = params["fields"].split(",")
            page = [{k: r[k] for k in keep if k in r} for r in page]
        return 200, {"data": page}

    def aggregate(self, kind, params):
        """Counts per value of the aggregate field, as strings like the real API.

        Aggregating by created_utc is refused: on the real API (December 2026) it
        answers every bucket with a count of 0, so the client must not rely on it.
        """
        field = params.get("aggregate")
        if field not in ("subreddit", "author"):
            return 400, {"error": f"aggregate by {field} not supported by the fake"}
        counts = {}
        for r in self.matching(kind, params):
            key = str(r.get(field, "")).lower()
            counts[key] = counts.get(key, 0) + 1
        return 200, {"data": [{"key": k, "count": str(n)} for k, n in sorted(counts.items())]}

    def time_series(self, params):
        _, sub, kind, _ = params["key"].split("/")
        records = self.matching(kind, {"subreddit": sub, "after": int(params["after"]) - 1,
                                       "before": params["before"]})
        counts = {}
        for r in records:
            counts[ym_of(r["created_utc"])] = counts.get(ym_of(r["created_utc"]), 0) + 1
        out = []
        for ym in sorted(self.statistics):
            y, m = map(int, ym.split("-"))
            start = int(datetime.datetime(y, m, 1, tzinfo=datetime.timezone.utc).timestamp())
            if int(params["after"]) <= start < int(params["before"]):
                out.append({"date": start * 1000, "value": counts.get(ym, 0)})
        return out


def make_records(n, subreddit, start, end, kind="comments", prefix="r"):
    """n records of one subreddit spread evenly over [start, end)."""
    step = (end - start) / n
    records = []
    for i in range(n):
        record = {"id": f"{prefix}{i}", "subreddit": subreddit, "author": f"user{i % 7}",
                  "created_utc": int(start + i * step), "score": i % 11}
        if kind == "comments":
            record["body"] = f"comment {i}"
        else:
            record["title"] = f"post {i}"
        records.append(record)
    return records


def month_bounds(ym):
    y, m = map(int, ym.split("-"))
    start = int(datetime.datetime(y, m, 1, tzinfo=datetime.timezone.utc).timestamp())
    return start, start + calendar.monthrange(y, m)[1] * 86400
