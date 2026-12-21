"""Run state for resuming: a manifest of finished tasks in the output folder.

Each finished task (an input file, or later an Arctic Shift month) gets one JSON
line in <output_dir>/_manifest.jsonl. On the next run with the same filter, tasks
whose outputs still exist are skipped, so an interrupted run continues where it
stopped. Only the main process writes the manifest.
"""
import datetime
import hashlib
import json
import os
from typing import Dict, List, Optional

MANIFEST_NAME = "_manifest.jsonl"
LOCK_NAME = "_run.lock"

# Temporary files our writers create; a run that was killed can leave them behind
LEFTOVER_SUFFIXES = (".parquet.tmp", ".parquet.rows.tmp", ".csv.tmp", ".csv.gz.tmp")


def filter_signature(args, fields: Optional[List[str]]) -> str:
    """Hash of everything that changes the output, so a different filter redoes the work."""
    values = [v.strip() for v in args.value.split(",") if v.strip()]
    if not args.regex:
        values = [v.lower() for v in values]  # exact matching ignores case
    parts = {
        "source": getattr(args, "source", None) or "dumps",
        "field": args.field,
        "values": sorted(set(values)),
        "regex": bool(args.regex),
        "fields": fields,
        "format": args.format,
        "partition_by_value": bool(getattr(args, "partition_by_value", False)),
        "sample": getattr(args, "sample", None),
        "seed": getattr(args, "seed", None),
    }
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode("utf-8")).hexdigest()


def read_manifest(output_dir: str) -> Dict[str, dict]:
    """Last record per task. A line cut short by a crash is ignored."""
    path = os.path.join(output_dir, MANIFEST_NAME)
    records = {}
    if not os.path.exists(path):
        return records
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                record = json.loads(line)
                records[record["task"]] = record
            except (json.JSONDecodeError, KeyError, TypeError):
                continue
    return records


def append_manifest(output_dir: str, record: dict) -> None:
    record = {**record, "finished_at": datetime.datetime.now().isoformat(timespec="seconds")}
    with open(os.path.join(output_dir, MANIFEST_NAME), "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def is_done(record: Optional[dict], signature: str, output_dir: str) -> bool:
    """True when the task finished without errors, with this filter, and its outputs still exist."""
    return (
        record is not None
        and record.get("status") == "ok"
        and record.get("signature") == signature
        and all(os.path.exists(os.path.join(output_dir, p)) for p in record.get("outputs", []))
    )


def lock_output_dir(output_dir: str):
    """Lock output_dir for this run, so a second run cannot delete or overwrite its files.

    Returns the open lock file, to keep open until the run ends, or None when another
    run holds the lock. The operating system releases the lock when the process ends,
    even when it is killed, so a crash never leaves the folder locked.
    """
    f = open(os.path.join(output_dir, LOCK_NAME), "a+")
    try:
        if os.name == "nt":
            import msvcrt
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return None
    return f


def remove_leftovers(output_dir: str) -> int:
    """Delete temporary output files under output_dir. Returns how many were removed."""
    removed = 0
    for root, _dirs, files in os.walk(output_dir):
        for name in files:
            if name.endswith(LEFTOVER_SUFFIXES):
                os.remove(os.path.join(root, name))
                removed += 1
    return removed


def print_status(output_dir: str) -> None:
    records = read_manifest(output_dir)
    print(f"Manifest: {os.path.join(output_dir, MANIFEST_NAME)}")
    if not records:
        print("No finished tasks yet.")
        return
    counts: Dict[str, int] = {}
    for record in records.values():
        counts[record.get("status", "?")] = counts.get(record.get("status", "?"), 0) + 1
    for status in sorted(counts):
        print(f"{status}: {counts[status]}")
    print(f"Rows written: {sum(r.get('rows', 0) for r in records.values() if r.get('status') == 'ok'):,}")
    failed = sorted(task for task, r in records.items() if r.get("status") != "ok")
    if failed:
        print("Not finished (run the same command again to retry):")
        for task in failed:
            print(f"  {task}")
