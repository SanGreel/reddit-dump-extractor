"""Shared helpers: tiny generated .zst dumps, a test config and a CLI runner."""
import json
import os
import random
import subprocess
import sys
import threading
import time
from pathlib import Path

import pandas as pd
import pytest
import zstandard

REPO = Path(__file__).resolve().parent.parent
PYTHON_SCRIPT = "reddit_zst_filter_zstandard.py"
JQ_SCRIPT = "reddit_zst_filter_zstd_jq.py"

# Records shaped like Reddit comments. They cover mixed-case subreddit names,
# int fields with nulls, nested fields, a null field and a missing field.
RECORDS = [
    {"id": "c1", "author": "Alice", "subreddit": "AskReddit", "body": "Kyiv in spring",
     "score": 5, "edited": False, "distinguished": None,
     "gildings": {"gid_1": 1}, "author_flair_richtext": []},
    {"id": "c2", "author": "bob", "subreddit": "askreddit", "body": "It's \"quoted\"",
     "score": None, "edited": 1467331200, "distinguished": "moderator",
     "gildings": {}, "author_flair_richtext": [{"e": "text", "t": "Київ"}]},
    {"id": "c3", "author": "carol", "subreddit": "ukraine", "body": "KYIV again",
     "score": 12, "edited": False, "distinguished": None,
     "gildings": {}, "author_flair_richtext": []},
    {"id": "c4", "author": "dave", "subreddit": "Python", "body": "nothing to see",
     "score": 5, "edited": False, "distinguished": None,
     "gildings": {}, "author_flair_richtext": []},
    {"id": "c5", "author": "erin", "subreddit": None, "body": "null subreddit",
     "score": 1, "edited": False, "distinguished": None,
     "gildings": {}, "author_flair_richtext": []},
    {"id": "c6", "author": "frank", "body": "no subreddit key",
     "score": 2, "edited": False, "distinguished": None,
     "gildings": {}, "author_flair_richtext": []},
    {"id": "c7", "author": "gina", "subreddit": "ASKREDDIT", "body": "last line, no newline",
     "score": 7, "edited": False, "distinguished": None,
     "gildings": {}, "author_flair_richtext": []},
]


def write_zst(path, records, trailing_newline=False):
    """Write records as a compact JSON-lines .zst file, like the Reddit dumps."""
    text = "\n".join(json.dumps(r, separators=(",", ":"), ensure_ascii=False) for r in records)
    if trailing_newline:
        text += "\n"
    Path(path).write_bytes(zstandard.ZstdCompressor().compress(text.encode("utf-8")))


def random_records(n_records):
    """Matching records with random bodies, so they don't compress to almost nothing."""
    rng = random.Random(1)
    return [
        {"id": f"r{i}", "subreddit": "AskReddit",
         "body": "".join(rng.choice("abcdefgh ") for _ in range(200))}
        for i in range(n_records)
    ]


def compress_records(records):
    text = "\n".join(json.dumps(r, separators=(",", ":")) for r in records) + "\n"
    return zstandard.ZstdCompressor().compress(text.encode("utf-8"))


def write_truncated_zst(path, n_records=3000, keep=0.5):
    """Write only the first part of a .zst file, like an interrupted download."""
    data = compress_records(random_records(n_records))
    Path(path).write_bytes(data[:int(len(data) * keep)])


def write_corrupt_zst(path, n_records=3000):
    """Write a .zst file whose last quarter is damaged, so reading fails part way."""
    data = bytearray(compress_records(random_records(n_records)))
    start = len(data) * 3 // 4
    for i in range(start, start + 64):
        data[i] ^= 0xFF
    Path(path).write_bytes(bytes(data))


@pytest.fixture
def config_path(tmp_path):
    """config.json from the repo, with logs in tmp_path and small reads."""
    config = json.loads((REPO / "config.json").read_text(encoding="utf-8"))
    config["logging"]["log_dir"] = str(tmp_path / "logs")
    # Small reads so tests cross chunk boundaries like real dumps do.
    config["file_reading"]["chunk_size_bytes"] = 4096
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


@pytest.fixture
def dump_dir(tmp_path):
    folder = tmp_path / "dumps"
    folder.mkdir()
    write_zst(folder / "RC_2020-01.zst", RECORDS)
    return folder


def filter_args(input_dir, output_dir, config_path, *args):
    """Command line arguments of a filter script (input_dir None leaves out the input folder)."""
    return [*([str(input_dir)] if input_dir is not None else []),
            "--output_dir", str(output_dir), "--config", str(config_path), *args]


def run_filter(script, input_dir, output_dir, config_path, *args, env=None):
    """Run a filter script the way a user does and return the CompletedProcess.

    input_dir None leaves out the input folder (e.g. for --status or --source arctic).
    """
    cmd = [sys.executable, str(REPO / script), *filter_args(input_dir, output_dir, config_path, *args)]
    full_env = {**os.environ, "PYTHONUTF8": "1", **(env or {})}
    return subprocess.run(
        cmd, capture_output=True, text=True, encoding="utf-8",
        env=full_env, cwd=str(Path(config_path).parent),
    )


class Child:
    """A run of the Python method in the background. Its log (stderr) is collected line by line.

    mode None runs the script itself; otherwise tests/patched_run.py with that mode
    (a list for a mode with arguments).
    """

    def __init__(self, mode, output_dir, config_path, *args):
        if mode is None:
            target = [str(REPO / PYTHON_SCRIPT)]
        else:
            target = [str(REPO / "tests" / "patched_run.py"), *([mode] if isinstance(mode, str) else mode)]
        self.proc = subprocess.Popen(
            [sys.executable, *target, *filter_args(None, output_dir, config_path, *args)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            text=True, encoding="utf-8", env={**os.environ, "PYTHONUTF8": "1"},
            cwd=str(Path(config_path).parent),
        )
        self.lines = []
        self.changed = threading.Condition()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.proc.stderr:
            with self.changed:
                self.lines.append(line)
                self.changed.notify_all()

    def wait_for_line(self, text, timeout=30):
        """True once a log line contains text; False after timeout seconds."""
        with self.changed:
            return self.changed.wait_for(lambda: any(text in line for line in self.lines), timeout)

    def finish(self, timeout=60):
        """Wait for the run to end; returns (exit code, whole log)."""
        self.proc.wait(timeout)
        self.reader.join(timeout)
        return self.proc.returncode, "".join(self.lines)


def start_arctic(fake, output_dir, config_path, *args, mode=None):
    """Like run_arctic, but in the background: returns a Child."""
    return Child(mode, output_dir, config_path, "--source", "arctic", "--api_url", fake.url,
                 "--min_interval", "0", "--retry_delay", "0", *args)


def wait_until(condition, timeout=30):
    """Poll condition() until it is true; False after timeout seconds."""
    end = time.time() + timeout
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.05)
    return False


def read_parquet_output(output_dir, name="RC_2020-01"):
    return pd.read_parquet(Path(output_dir) / f"{name}.parquet")


@pytest.fixture
def fake_arctic():
    """A local fake of the Arctic Shift API (tests/fake_arctic.py)."""
    from fake_arctic import FakeArctic
    with FakeArctic() as server:
        yield server


def run_arctic(fake, output_dir, config_path, *args):
    """Run the Python method with --source arctic against the fake API, without waits."""
    return run_filter(PYTHON_SCRIPT, None, output_dir, config_path, "--source", "arctic",
                      "--api_url", fake.url, "--min_interval", "0", "--retry_delay", "0", *args)
