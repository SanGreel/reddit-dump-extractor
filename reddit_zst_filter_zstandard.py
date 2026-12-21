#!/usr/bin/env python3
import argparse
import json
import logging
import logging.handlers
import multiprocessing as mp
import os
import sys
import time
import re
import threading
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Dict, Union, List, Set, Tuple, Optional

import pandas as pd
import psutil

from reddit_filter_utils import (
    build_parser, Config, MemoryMonitor, load_filter_values, resolve_output_format,
    collect_input_files, generate_output_path, FileReader, json_loads,
    DataNormalizer, setup_logging, build_prefilter, iter_candidate_lines,
    resolve_fields, format_eta, field_matches, write_dataframe, value_to_text
)
from reddit_run_state import (
    filter_signature, read_manifest, append_manifest, is_done, lock_output_dir, remove_leftovers, print_status
)


class OutputWriter:
    """
    Collects matched records and writes them out.

    Without `fields`: keeps every record in memory and writes once at the end
    (original behaviour, all columns).
    With `fields`: keeps only those columns and, for CSV, appends to the output
    file every `batch_size` records, so memory stays flat on huge files.

    Output goes to a temporary file that gets its final name only in close(),
    so an interrupted or failed run never leaves a half-written file that
    looks finished.

    With `in_partition`, a PartitionedWriter decides when to flush, and Parquet
    batches are appended to a rows file (opened only while writing) that close()
    turns into the Parquet file: one open ParquetWriter per value would hit the
    limit of open files with many values.
    """

    def __init__(self, output_path: str, output_format: str, config: Config,
                 fields: Optional[List[str]], batch_size: int, in_partition: bool = False):
        self.output_path = output_path
        self.output_format = output_format
        self.config = config
        self.fields = fields
        # with a fixed column list both formats can be written in batches
        self.stream = fields is not None
        self.batch_size = batch_size
        self.in_partition = in_partition
        self.buffer = []
        self.written = 0
        self.count = 0
        self.parquet_writer = None
        self.tmp_path = output_path + '.tmp'
        self.rows_path = output_path + '.rows.tmp'

    def add(self, obj: dict):
        if self.fields is not None:
            obj = {k: obj[k] for k in self.fields if k in obj}
        self.buffer.append(obj)
        self.count += 1
        if self.stream and not self.in_partition and len(self.buffer) >= self.batch_size:
            self.flush()

    def _frame(self) -> pd.DataFrame:
        return DataNormalizer.to_dataframe(self.buffer, self.config, columns=self.fields)

    def flush(self):
        """Write the buffered records out (streaming mode)."""
        if not self.buffer:
            return
        df = self._frame()
        if self.output_format == 'parquet':
            columns = [self._strings(df[c]) for c in self.fields]
            if self.in_partition:
                self._append_rows(columns)
            else:
                self._write_parquet_batch(columns)
        else:
            df.to_csv(
                self.tmp_path,
                mode='w' if self.written == 0 else 'a',
                header=self.written == 0,
                compression=self.config.get('output', 'csv_compression'),
                index=False
            )
        self.written += len(self.buffer)
        self.buffer = []

    @staticmethod
    def _strings(col: pd.Series) -> List[Optional[str]]:
        """
        Parquet needs the same schema for every batch, but pandas infers types per
        batch (a column can be int in one batch and all-empty in the next). So in
        streaming mode every column is stored as a string, with missing values as
        nulls; the values are the same text the CSV output would contain. Cast
        types after loading if needed.
        """
        col = col.astype(object)
        col = col.where(col.notna(), None)
        return [None if v is None else str(v) for v in col]

    def _write_parquet_batch(self, columns: List[List[Optional[str]]]):
        """Append one row group, one list of strings per field."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        if self.parquet_writer is None:
            schema = pa.schema([(c, pa.string()) for c in self.fields])
            self.parquet_writer = pq.ParquetWriter(
                self.tmp_path, schema,
                compression=self.config.get('output', 'parquet_compression'))
        arrays = [pa.array(values, type=pa.string()) for values in columns]
        self.parquet_writer.write_table(pa.Table.from_arrays(arrays, schema=self.parquet_writer.schema))

    def _append_rows(self, columns: List[List[Optional[str]]]):
        with open(self.rows_path, 'a', encoding='utf-8') as f:
            for row in zip(*columns):
                f.write(json.dumps(row) + '\n')

    def _rows_to_parquet(self):
        """Turn the rows file into the Parquet file, batch_size rows per row group."""
        rows = []
        with open(self.rows_path, encoding='utf-8') as f:
            for line in f:
                rows.append(json.loads(line))
                if len(rows) >= self.batch_size:
                    self._write_parquet_batch([list(c) for c in zip(*rows)])
                    rows = []
        if rows:
            self._write_parquet_batch([list(c) for c in zip(*rows)])
        os.remove(self.rows_path)

    def close(self):
        """Write whatever is left and give the file its final name. Returns True if an output file exists."""
        if self.stream:
            self.flush()
            if self.in_partition and self.output_format == 'parquet' and self.written:
                self._rows_to_parquet()
            if self.parquet_writer is not None:
                self.parquet_writer.close()
                self.parquet_writer = None
            if self.written == 0:
                return False
            os.replace(self.tmp_path, self.output_path)
            return True
        if not self.buffer:
            return False
        write_dataframe(self._frame(), self.output_path, self.output_format, self.config)
        self.buffer = []
        return True

    def abort(self):
        """Remove the temporary file after an error or Ctrl+C."""
        if self.parquet_writer is not None:
            try:
                self.parquet_writer.close()
            except Exception:
                pass
            self.parquet_writer = None
        for path in (self.tmp_path, self.rows_path):
            if os.path.exists(path):
                os.remove(path)


# Characters that Windows, macOS or Linux do not allow in a folder name
_UNSAFE_FOLDER_CHARS = set('<>:"/\\|?*')


def typed_values(value_arg: str) -> Dict[str, str]:
    """--value as typed, keyed by its lowercase form: names the --partition_by_value folders."""
    typed = {}
    for v in value_arg.split(","):
        v = v.strip()
        if v:
            typed.setdefault(v.lower(), v)
    return typed


def partition_output_path(output_path: str, field: str, typed_value: str) -> str:
    """output/RC_2020-01.csv -> output/subreddit=AskReddit/RC_2020-01.csv"""
    return os.path.join(os.path.dirname(output_path), f"{field}={typed_value}",
                        os.path.basename(output_path))


class PartitionedWriter:
    """One OutputWriter per filter value, each in its own <field>=<value> folder.

    With fields (streaming), all values together buffer at most batch_size records,
    so memory does not grow with the number of values.
    """

    def __init__(self, output_path: str, field: str, partition: Dict[str, str], output_format: str,
                 config: Config, fields: Optional[List[str]], batch_size: int):
        self.output_path = output_path
        self.field = field
        self.partition = partition
        self.stream = fields is not None
        self.batch_size = batch_size
        self.buffered = 0
        self.args = (output_format, config, fields, batch_size)
        self.writers: Dict[str, OutputWriter] = {}

    @property
    def count(self) -> int:
        return sum(w.count for w in self.writers.values())

    def add(self, obj: dict):
        typed = self.partition[value_to_text(obj.get(self.field)).lower()]
        writer = self.writers.get(typed)
        if writer is None:
            path = partition_output_path(self.output_path, self.field, typed)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            writer = self.writers[typed] = OutputWriter(path, *self.args, in_partition=True)
        writer.add(obj)
        if self.stream:
            self.buffered += 1
            if self.buffered >= self.batch_size:
                for w in self.writers.values():
                    w.flush()
                self.buffered = 0

    def close(self):
        created = False
        for writer in self.writers.values():
            created = writer.close() or created
        return created

    def abort(self):
        for writer in self.writers.values():
            writer.abort()


def process_file_python(
        file_path: str,
        field: str,
        values: Union[Set[str], List[re.Pattern]],
        regex: bool,
        output_path: str,
        output_format: str,
        config: Config,
        log,
        file_reader: FileReader,
        prefilter=None,
        fields: Optional[List[str]] = None,
        batch_size: int = 100000,
        partition: Optional[Dict[str, str]] = None,
) -> Tuple[str, int, int, int, bool]:
    """
    Process one .zst file using Python's zstandard library.

    With a prefilter, only lines whose raw bytes contain  "field":"value"
    are parsed; the exact check below is unchanged, so the matched records
    are the same. Malformed lines are then counted only among candidates.

    With `partition` (lowercase value -> value as typed), each value is written to
    its own folder next to output_path, see partition_output_path.

    Returns (file_path, lines, matched, error_lines, failed). failed is True when the
    file could not be read to the end or the output could not be written.
    """
    if log is None:  # inside a worker process
        log = logging.getLogger("reddit_filter")
    if partition:
        writer = PartitionedWriter(output_path, field, partition, output_format, config, fields, batch_size)
        where = partition_output_path(output_path, field, "*")
    else:
        writer = OutputWriter(output_path, output_format, config, fields, batch_size)
        where = output_path
    lines_processed = 0
    error_lines = 0
    failed = False
    name = os.path.basename(file_path)

    process = psutil.Process()
    process.cpu_percent()  # first call always returns 0.0; prime it
    log_interval = config.get('processing', 'progress_log_interval')
    next_log = log_interval
    start = time.time()

    def check(line: bytes):
        nonlocal error_lines
        try:
            obj = json_loads(line)
            if field_matches(obj, field, values, regex):
                writer.add(obj)
        except (json.JSONDecodeError, AttributeError):
            # Not valid JSON, or valid JSON that is not an object
            error_lines += 1

    try:
        for block, pos, total in file_reader.iter_blocks(file_path):
            if prefilter is not None:
                for line in iter_candidate_lines(block, prefilter):
                    check(line)
            else:
                for line in block.split(b'\n')[:-1]:
                    check(line)
            lines_processed += block.count(b'\n')

            if lines_processed >= next_log:
                next_log = (lines_processed // log_interval + 1) * log_interval
                elapsed = time.time() - start
                frac = pos / total if total else 0
                eta = format_eta(elapsed * (1 - frac) / frac) if frac > 0 else "?"
                mem = process.memory_info().rss / (1024 ** 3)
                log.info(
                    f"{name}: {frac:6.1%} | {lines_processed:,} lines, "
                    f"{writer.count:,} matched | ETA {eta} | "
                    f"CPU: {process.cpu_percent()}%, RAM: {mem:.2f} GB")

    except Exception as err:
        # Keep what was read so far: a damaged dump or a disk read error still gives the first part
        log.error(f"Error processing {file_path} after {lines_processed:,} lines: {err}")
        failed = True
    except BaseException:
        writer.abort()
        raise

    try:
        created = writer.close()
    except Exception as e:
        writer.abort()
        log.error(f"Failed to write output file {output_path}: {e}")
        return file_path, lines_processed, 0, error_lines, True
    except BaseException:
        writer.abort()
        raise

    status = "⚠ Partial" if failed else "✓ Completed"
    if created:
        log.info(
            f"{status} {name}: {lines_processed:,} lines, "
            f"{writer.count:,} matched, {error_lines:,} errors -> {where}")
    else:
        log.info(
            f"{status} {name}: {lines_processed:,} lines, "
            f"0 matched, {error_lines:,} errors (no output file created)")

    return file_path, lines_processed, writer.count, error_lines, failed


def _init_worker(log_queue):
    """Worker processes send log records to the main process through a queue."""
    log = logging.getLogger("reddit_filter")
    log.handlers.clear()
    log.setLevel(logging.INFO)
    log.addHandler(logging.handlers.QueueHandler(log_queue))


def _run_task(task):
    """Unpack one file's arguments; runs in a worker process."""
    return process_file_python(*task)


def add_python_method_arguments(parser):
    """Options only the Python method has."""
    parser.add_argument(
        "--redo",
        help="Process files again even if an earlier run into --output_dir finished them",
        action='store_true',
        default=False
    )
    parser.add_argument(
        "--status",
        help="Print what earlier runs into --output_dir finished, and exit",
        action='store_true',
        default=False
    )
    parser.add_argument(
        "--partition_by_value",
        help="Write each --value to its own folder, e.g. output/subreddit=AskReddit/RC_2020-01.csv",
        action='store_true',
        default=False
    )
    arctic = parser.add_argument_group(
        "Arctic Shift API (no dump files needed)",
        "Download months from https://arctic-shift.photon-reddit.com instead of reading .zst files. "
        "Output files are named like the dumps: RC_2020-01 (comments), RS_2020-01 (submissions).")
    arctic.add_argument(
        "--source",
        help="Where records come from: dumps (.zst files in the input folder, default) or arctic (the API)",
        choices=['dumps', 'arctic'],
        default='dumps'
    )
    arctic.add_argument("--start", help="First month to download, e.g. 2020-01 (needed for --source arctic)")
    arctic.add_argument("--end", help="Last month to download (default: the last month that ended at least "
                                      "3 days ago)")
    arctic.add_argument(
        "--kind",
        help="What to download: comments, submissions or both (default: both)",
        choices=['comments', 'submissions', 'both']
    )
    arctic.add_argument(
        "--min_interval",
        type=float,
        help="Minimum seconds between API requests, over all workers (default: 0.5, i.e. 2 requests/s)"
    )
    arctic.add_argument(
        "--sample",
        type=int,
        help="Download a reproducible random sample of about N records per value and month, "
             "instead of whole months")
    arctic.add_argument(
        "--batch",
        type=int,
        help="With --sample: batch number (default: 1). Batch 2 is another sample of the same size "
             "that never overlaps batch 1, and so on")
    arctic.add_argument("--seed", help="With --sample: seed of the random order (default: reddit-dump-extractor-v1)")
    arctic.add_argument(
        "--totals",
        help="Only count records per value, month and kind into _monthly_totals.csv; download nothing "
             "(with --redo, count months that are already in it again)",
        action='store_true',
        default=None
    )
    arctic.add_argument("--api_url", help=argparse.SUPPRESS)
    arctic.add_argument("--retry_delay", type=float, default=5.0, help=argparse.SUPPRESS)


# Options that only mean something with --source arctic
ARCTIC_ONLY_OPTIONS = ("start", "end", "kind", "min_interval", "sample", "batch", "seed", "totals")
_MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def parse_python_arguments():
    parser = build_parser(input_optional=True)
    add_python_method_arguments(parser)
    args = parser.parse_args()
    if args.source == 'arctic':
        from reddit_arctic_source import DEFAULT_API, DEFAULT_SEED, FILTER_FIELDS, READY_DAYS, last_ready_month
        if args.input is not None:
            parser.error("--source arctic downloads from the API; leave out the input folder")
        if args.field not in FILTER_FIELDS:
            parser.error("--source arctic can filter by subreddit or author only")
        if args.regex:
            parser.error("--source arctic does not support --regex")
        if not args.start:
            parser.error("--source arctic needs --start (first month, e.g. 2020-01)")
        args.end = args.end or last_ready_month()
        for name in ("start", "end"):
            if not _MONTH_RE.match(getattr(args, name)):
                parser.error(f"--{name} must be a month like 2020-01")
        if args.end > last_ready_month():
            # it would be recorded as done while the API may still add or update its records
            parser.error(f"--end {args.end} is too recent: a month is ready {READY_DAYS} days after it ends; "
                         f"the last ready month is {last_ready_month()}")
        if args.start > args.end:
            parser.error("--start is after --end")
        args.kind = args.kind or 'both'
        if args.totals and args.sample is not None:
            parser.error("--totals only counts; leave out --sample")
        if args.sample is None:
            for name in ("batch", "seed"):
                if getattr(args, name) is not None:
                    parser.error(f"--{name} needs --sample")
        elif args.sample < 1:
            parser.error("--sample must be at least 1")
        else:
            args.batch = 1 if args.batch is None else args.batch
            args.seed = args.seed or DEFAULT_SEED
            if args.batch < 1:
                parser.error("--batch must be at least 1")
        args.min_interval = 0.5 if args.min_interval is None else args.min_interval
        args.api_url = args.api_url or DEFAULT_API
    else:
        for name in ARCTIC_ONLY_OPTIONS:
            if getattr(args, name) is not None:
                parser.error(f"--{name} needs --source arctic")
        if args.input is None and not args.status:
            parser.error("the following arguments are required: input")
    if args.partition_by_value:
        if args.regex:
            parser.error("--partition_by_value needs exact values, not --regex")
        for v in typed_values(args.value).values():
            if v in ('.', '..') or _UNSAFE_FOLDER_CHARS & set(v):
                parser.error(f"--partition_by_value: value {v!r} cannot be used as a folder name")
    return args


def run_arctic(args, config, log, values, fields, batch_size, signature, manifest):
    """--source arctic: download each month from the Arctic Shift API into files named like the dumps."""
    from reddit_arctic_source import (
        ArcticClient, KINDS, SLOT_TARGETS, TOTALS_NAME, SamplePlan, Stop, count_totals, download_month,
        month_bounds, month_list, sample_month,
    )

    typed = typed_values(args.value)
    if args.totals:
        client = ArcticClient(args.api_url, args.min_interval, log, args.retry_delay)
        path = os.path.join(args.output_dir, TOTALS_NAME)
        kinds = ['comments', 'submissions'] if args.kind == 'both' else [args.kind]
        failed = count_totals(client, args.field, list(typed.values()), month_list(args.start, args.end),
                              kinds, path, log, redo=args.redo)
        log.info(f"Monthly totals: {path} ({client.requests:,} API requests)")
        if failed:
            log.error(f"{len(failed)} month(s) could not be counted; run the same command again to retry:")
            for entry in failed:
                log.error(f"  {entry}")
            sys.exit(1)
        return

    partition = typed if args.partition_by_value else None
    kinds = ['comments', 'submissions'] if args.kind == 'both' else [args.kind]
    suffix = f"_sample_b{args.batch}" if args.sample else ""
    jobs = []
    for kind in kinds:
        endpoint, prefix = KINDS[kind]
        for ym in month_list(args.start, args.end):
            output_path = generate_output_path(f"{prefix}_{ym}{suffix}.zst", args.output_dir, args.format, config)
            jobs.append((f"arctic:{kind}:{ym}{':' + suffix[1:] if suffix else ''}", kind, ym, output_path))
    if not args.redo:
        done = {job for job in jobs if is_done(manifest.get(job[0]), signature, args.output_dir)}
        if done:
            log.info(f"Skipping {len(done)} month(s) already done (use --redo to download them again)")
            jobs = [job for job in jobs if job not in done]
    if not jobs:
        log.info("Nothing left to do.")
        return

    client = ArcticClient(args.api_url, args.min_interval, log, args.retry_delay)
    out_fields = fields
    plans = {}
    if args.sample:
        if fields:
            out_fields = fields + [f for f in ("batch", "slot_start") if f not in fields]
        for kind in kinds:
            endpoint = KINDS[kind][0]
            # one plan per field: a subreddit and an author can have the same name
            plans[kind] = SamplePlan(os.path.join(args.output_dir, f"_sample_plan_{args.field}_{kind}.json"),
                                     args.seed, SLOT_TARGETS[endpoint], args.sample, log)

    statistics, statistics_lock = {}, threading.Lock()

    def count_for(endpoint, value, ym):
        """Records in one value-month, to choose the sample's slot length."""
        if args.field == 'subreddit':
            with statistics_lock:
                if (endpoint, value) not in statistics:
                    try:
                        statistics[(endpoint, value)] = client.time_series_counts(
                            endpoint, value, args.start, args.end)
                    except Stop:
                        raise
                    except Exception:  # noqa: BLE001 - not available for every month
                        statistics[(endpoint, value)] = {}
            if ym in statistics[(endpoint, value)]:
                return statistics[(endpoint, value)][ym]
        a, b = month_bounds(ym)
        try:
            return client.exact_count(endpoint, args.field, value, a, b)
        except Stop:
            raise
        except Exception:  # noqa: BLE001
            return client.month_count(endpoint, args.field, value, ym)  # last resort: estimate

    workers = max(1, min(args.workers, len(jobs)))
    rate = f"{1 / args.min_interval:.1f}" if args.min_interval else "unlimited"
    log.info(f"{len(jobs)} month(s) to download (workers: {workers}, at most {rate} requests/s)")

    def outputs_of(output_path):
        if partition:
            paths = [partition_output_path(output_path, args.field, v) for v in partition.values()]
        else:
            paths = [output_path]
        return [p for p in paths if os.path.exists(p)]

    def run_job(job):
        """Runs in a worker thread. Returns (task, output_path, rows, error, extra) or None when stopping."""
        task, kind, ym, output_path = job
        endpoint = KINDS[kind][0]
        if partition:
            writer = PartitionedWriter(output_path, args.field, partition, args.format, config, out_fields,
                                       batch_size)
        else:
            writer = OutputWriter(output_path, args.format, config, out_fields, batch_size)
        extra = {}
        try:
            if args.sample:
                plan = plans[kind]
                results = [sample_month(client, plan, endpoint, args.field, values, value, ym, args.batch,
                                        writer, fields, lambda v, m: count_for(endpoint, v, m))
                           for value in typed.values()]
                writer.close()
                for value, result in zip(typed.values(), results):
                    if result["batch_info"]:
                        plan.set_batch(value, ym, args.batch, result["batch_info"])
                plan.save()
                rows = sum(r["rows"] for r in results)
                extra["complete_month"] = all(r["complete_month"] for r in results)
            else:
                rows = download_month(client, endpoint, args.field, values, list(typed.values()), ym,
                                      writer, fields)
                writer.close()
        except Stop:
            writer.abort()
            return None
        except Exception as exc:  # the month is retried on the next run
            writer.abort()
            return task, output_path, 0, f"{type(exc).__name__}: {str(exc)[:200]}", extra
        except BaseException:
            writer.abort()
            raise
        return task, output_path, rows, None, extra

    start_time = time.time()
    total_rows = 0
    created_files, failed_tasks = [], []

    def account(result):
        nonlocal total_rows
        task, output_path, rows, error, extra = result
        created = outputs_of(output_path) if rows and not error else []
        created_files.extend(created)
        total_rows += rows
        record = {
            "task": task,
            "status": "failed" if error else "ok",
            "rows": rows,
            "outputs": [os.path.relpath(p, args.output_dir).replace(os.sep, '/') for p in created],
            "signature": signature,
            **extra,
        }
        if error:
            record["error"] = error
            failed_tasks.append(task)
            log.error(f"✗ Failed {task}: {error}")
        else:
            log.info(f"✓ Completed {task}: {rows:,} records"
                     + (f" -> {', '.join(created)}" if created else " (no output file created)"))
        append_manifest(args.output_dir, record)

    pool = ThreadPoolExecutor(max_workers=workers)
    pending = {pool.submit(run_job, job) for job in jobs}
    try:
        while pending:
            # with a timeout: on Windows, Ctrl+C cannot interrupt a wait without one
            finished, pending = wait(pending, timeout=0.5, return_when=FIRST_COMPLETED)
            for future in finished:
                result = future.result()
                if result is not None:
                    account(result)
    except BaseException as exc:
        # Ctrl+C or an error (e.g. the manifest cannot be written): months finished from
        # now on could not be recorded, so start no more requests and drop queued months
        client.stop.set()
        log.warning("Stopping: waiting for the requests in progress to end")
        pool.shutdown(wait=True, cancel_futures=True)
        if isinstance(exc, KeyboardInterrupt):
            log.warning("Interrupted. Finished months are kept; run the same command again to continue.")
            sys.exit(1)
        raise
    pool.shutdown(wait=True)

    log.info("=" * 80)
    log.info("Download Complete!")
    log.info("=" * 80)
    log.info(f"Months done: {len(jobs) - len(failed_tasks)} of {len(jobs)}")
    log.info(f"Total records: {total_rows:,}")
    log.info(f"API requests: {client.requests:,}")
    log.info(f"Elapsed time: {time.time() - start_time:.1f} seconds")
    log.info(f"Output files created: {len(created_files)}")
    if failed_tasks:
        log.error(f"{len(failed_tasks)} month(s) failed; run the same command again to retry them:")
        for task in failed_tasks:
            log.error(f"  {task}")
        sys.exit(1)


def main():
    args = parse_python_arguments()
    if args.status:
        print_status(args.output_dir)
        return
    config = Config(args.config)
    args.format = resolve_output_format(args.format, config)
    log = setup_logging(config)

    fields = resolve_fields(args.fields, config)
    # .get with defaults: older config.json files don't have the new keys
    batch_size = args.batch_size or config._config.get('processing', {}).get('batch_size', 100000)

    log.info("=" * 80)
    log.info("Method 2 (Python zstandard) - Reddit Dump Filter")
    log.info("=" * 80)
    if args.source == 'arctic':
        log.info(f"Source: Arctic Shift API ({args.api_url}), {args.kind}, {args.start} to {args.end}")
    else:
        log.info(f"Input directory: {args.input}")
    log.info(f"Output directory: {args.output_dir}")
    log.info(f"Output format: {args.format}")
    log.info(f"Field: {args.field} | Value: {args.value} | Regex: {args.regex}")
    if fields:
        log.info(f"Fields ({len(fields)}, streaming, batch {batch_size:,}): {', '.join(fields)}")
    if args.workers > 1:
        log.info(f"Workers: {args.workers} in parallel")
    log.info("=" * 80)

    os.makedirs(args.output_dir, exist_ok=True)
    lock = lock_output_dir(args.output_dir)  # held until this process ends
    if lock is None:
        log.error(f"Another run is using {args.output_dir}; wait for it to end, "
                  f"or give this run another --output_dir")
        sys.exit(1)
    removed = remove_leftovers(args.output_dir)
    if removed:
        log.info(f"Removed {removed} leftover temporary file(s) from an interrupted run")
    signature = filter_signature(args, fields)
    manifest = read_manifest(args.output_dir)

    if args.source == 'arctic':
        run_arctic(args, config, log, load_filter_values(args, log), fields, batch_size, signature, manifest)
        return

    memory_monitor = MemoryMonitor()
    file_reader = FileReader(config)
    values = load_filter_values(args, log)
    prefilter = None
    if args.no_prefilter:
        log.info("Prefilter disabled: --no_prefilter")
    else:
        prefilter = build_prefilter(args.field, values, args.regex, log)

    log.info(f"Scanning for input files matching pattern: {args.file_filter}")
    input_files = collect_input_files(args.input, args.file_filter, config)
    log.info(f"Found {len(input_files)} total files")

    if len(input_files) == 0:
        log.error("No matching files found!")
        sys.exit(1)

    def task_key(input_file):
        return os.path.relpath(input_file, args.input).replace(os.sep, '/')

    if not args.redo:
        done = {f for f in input_files if is_done(manifest.get(task_key(f)), signature, args.output_dir)}
        if done:
            log.info(f"Skipping {len(done)} file(s) already done (use --redo to process them again)")
            input_files = [f for f in input_files if f not in done]
        if not input_files:
            log.info("Nothing left to do.")
            return

    total_processed = 0
    total_lines = 0
    total_matched = 0
    total_errors = 0
    failed_files = []
    start_time = time.time()

    log.info("=" * 80)
    log.info("Starting processing...")
    log.info("=" * 80)

    partition = typed_values(args.value) if args.partition_by_value else None
    tasks = [
        (input_file, args.field, values, args.regex,
         generate_output_path(input_file, args.output_dir, args.format, config),
         args.format, config, None, file_reader, prefilter, fields, batch_size, partition)
        for input_file in input_files
    ]

    output_of = {task[0]: task[4] for task in tasks}  # input file -> its output path
    created_files = []

    def outputs_of(file_path):
        """Output files of one input file that exist now."""
        if partition:
            paths = [partition_output_path(output_of[file_path], args.field, v) for v in partition.values()]
        else:
            paths = [output_of[file_path]]
        return [p for p in paths if os.path.exists(p)]

    def account(result):
        nonlocal total_processed, total_lines, total_matched, total_errors
        file_path, lines_processed, matched_count, error_count, failed = result
        if failed:
            failed_files.append(file_path)
        created = outputs_of(file_path) if matched_count > 0 else []
        created_files.extend(created)
        append_manifest(args.output_dir, {
            "task": task_key(file_path),
            "status": "failed" if failed else "ok",
            "rows": matched_count,
            "lines": lines_processed,
            "errors": error_count,
            "outputs": [os.path.relpath(p, args.output_dir).replace(os.sep, '/') for p in created],
            "signature": signature,
        })
        total_processed += 1
        total_lines += lines_processed
        total_matched += matched_count
        total_errors += error_count
        progress_pct = (total_processed / len(input_files)) * 100
        mem_stats = memory_monitor.get_usage_stats()
        log.info(
            f"Progress: {total_processed}/{len(input_files)} ({progress_pct:.1f}%) | "
            f"Total matched: {total_matched:,} | RAM (main process): {mem_stats['rss_gb']:.2f} GB"
        )

    workers = max(1, min(args.workers, len(tasks)))
    try:
        if workers == 1:
            for task in tasks:
                account(process_file_python(*task[:7], log, *task[8:]))
        else:
            # "spawn" behaves the same on macOS, Linux and Windows
            ctx = mp.get_context("spawn")
            log_queue = ctx.Queue()
            listener = logging.handlers.QueueListener(log_queue, *log.handlers)
            listener.start()
            try:
                with ctx.Pool(workers, initializer=_init_worker, initargs=(log_queue,)) as pool:
                    for result in pool.imap_unordered(_run_task, tasks):
                        account(result)
            finally:
                listener.stop()

    except KeyboardInterrupt:
        log.warning("Processing interrupted by user. Finished files are kept; "
                    "run the same command again to continue.")
        sys.exit(1)
    except Exception as e:
        log.error(f"Error during processing: {e}")
        raise

    elapsed = time.time() - start_time
    log.info("=" * 80)
    log.info("Processing Complete!")
    log.info("=" * 80)
    log.info(f"Files processed: {total_processed}")
    log.info(f"Total lines scanned: {total_lines:,}")
    log.info(f"Total records matched: {total_matched:,}")
    log.info(f"Total errors: {total_errors:,}" + (" (among prefiltered candidates)" if prefilter else ""))
    log.info(f"Elapsed time: {elapsed:.1f} seconds")
    if total_lines > 0 and elapsed > 0:  # elapsed can be 0.0 on Windows for a tiny file
        log.info(f"Processing rate: {total_lines / elapsed:.0f} lines/second")
    log.info(f"Output directory: {args.output_dir}")

    # Only files written by this run: the output dir may already hold files
    # from earlier runs (other months, submissions vs comments, ...).
    log.info(f"Output files created: {len(created_files)}")
    total_size = sum(os.path.getsize(f) for f in created_files)
    log.info(f"Total output size: {total_size / (1024 ** 2):.2f} MB")

    if failed_files:
        log.error(f"{len(failed_files)} file(s) had errors, their output may be incomplete:")
        for file_path in failed_files:
            log.error(f"  {file_path}")
        sys.exit(1)


if __name__ == '__main__':
    main()
