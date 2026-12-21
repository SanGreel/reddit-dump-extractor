# Reddit Dump Extractor

Tools for filtering and extracting data from compressed Reddit dump files (.zst format).

## About

This repository provides **two separate methods** for processing large volumes of Reddit data, optimized for different resource constraints and performance requirements.

### Two Processing Methods

| Method               | File                             | Technology | RAM | Best For |
|----------------------|----------------------------------|-----------|-----|----------|
| **zstd_jq**          | `reddit_zst_filter_zstd_jq.py`   | Shell Pipes | Very Low (2-4GB) | Huge files, limited RAM |
| **zstandard_python** | `reddit_zst_filter_zstandard.py` | Python | About 1 GB plus the matched records; flat with `--fields` | Speed, error tracking, resume, Arctic Shift API |

> **Note.** The byte-level prefilter and streaming output (`--fields`), described in
> [Faster filtering and flat memory](#faster-filtering-and-flat-memory), are implemented
> in `reddit_zst_filter_zstandard.py` only; `reddit_zst_filter_zstd_jq.py` does not have them.
> With `--fields`, the Python method writes matches in batches instead of keeping them
> in memory (under 1 GB per run on full monthly comment dumps in our runs), so it also
> covers the limited-RAM case. The shell method is still available if you prefer `jq`.

**No torrent?** `reddit_zst_filter_zstandard.py --source arctic` downloads the same
records month by month from the [Arctic Shift](https://arctic-shift.photon-reddit.com) API
and writes the same files. See [No torrent? Download from the Arctic Shift API](#no-torrent-download-from-the-arctic-shift-api).

---

## Installation

### macOS / Linux

```bash
python3 -m venv venv
source ./venv/bin/activate
pip install -r requirements.txt
```

**For reddit_zst_filter_zstd_jq method on macOS:**
```bash
brew install zstd coreutils jq
```

**For reddit_zst_filter_zstd_jq method on Linux:**
```bash
sudo apt install zstd coreutils jq
```

**For reddit_zst_filter_zstd_jq method on Windows (WSL recommended):**
```bash
wsl --install
# Inside WSL:
sudo apt update && sudo apt install zstd coreutils jq python3 python3-pip
pip3 install -r requirements.txt
```

---

## reddit_zst_filter_zstd_jq: Shell Pipes

**Run:** `reddit_zst_filter_zstd_jq.py`

Uses Unix pipes (`zstd` + `jq` + GNU `split`, installed as `gsplit` on macOS) for streaming processing. Decompression and filtering happen in the pipes, outside Python; only the matched records are held in memory before the output file is written.

At start the script checks that these tools are installed and stops with a message if one is missing. It needs a Unix shell, so on Windows run it inside WSL.

### Features

- Very low RAM usage (2-4GB sufficient)
- Streaming decompression and filtering; only matches are kept in memory
- Automatic chunking
- Optimized for huge files (>5GB)

### Usage

```bash
python reddit_zst_filter_zstd_jq.py <input_folder> [options]
```

### Options

| Option | Description | Default |
|--------|-------------|---------|
| `--output_dir` | Output directory | `output` |
| `--format` | Format: `parquet` or `csv` | `output.default_format` in `config.json`, else `csv` |
| `--field` | Field to filter | `subreddit` |
| `--value` | Values (comma-separated) | `ukraine` |
| `--regex` | Enable regex patterns | `false` |
| `--file_filter` | Regex for filenames | `^RC_\|^RS_` |
| `--chunk_size` | Lines per chunk | `1000000` |
| `--config` | Path to config.json | `config.json` |

### Examples

**Basic filtering:**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps --value ukraine
```

**Multiple values:**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps \
  --value "ukraine,worldnews,europe"
```

**Regex search in text:**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps \
  --field body \
  --value "kyiv|war" \
  --regex
```

**Smaller chunks for limited memory:**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps \
  --chunk_size 500000
```

**Parquet format:**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps \
  --format parquet \
  --output_dir parquet_output
```

**Only posts from 2021:**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps \
  --file_filter "^RS_2021-"
```

### Memory Optimization via `--chunk_size`

- **250,000** — for 2GB available RAM
- **500,000** — for 3-4GB
- **1,000,000** (default) — for 4-8GB
- **2,000,000** — for 8GB+

---

## reddit_zst_filter_zstandard.py: Python

**Run:** `reddit_zst_filter_zstandard.py`

Uses the `zstandard` Python library for decompression and direct in-memory JSON processing.

### Features

- Fast streaming processing
- Detailed error tracking  
- Intelligent memory management with monitoring
- Flexible filtering (exact match or regex)

### Usage

```bash
python reddit_zst_filter_zstandard.py <input_folder> [options]
```

### Options

| Option | Description | Default |
|--------|-------------|---------|
| `--output_dir` | Output directory | `output` |
| `--format` | Format: `parquet` or `csv` | `output.default_format` in `config.json`, else `csv` |
| `--field` | Field to filter | `subreddit` |
| `--value` | Values (comma-separated) | `ukraine` |
| `--regex` | Enable regex patterns | `false` |
| `--file_filter` | Regex for filenames | `^RC_\|^RS_` |
| `--config` | Path to config.json | `config.json` |
| `--fields` | Keep only these fields: comma list or preset from `config.json` (`submissions`, `comments`). Output is then written in batches (CSV and Parquet) | all fields |
| `--batch_size` | Records per write when `--fields` is set | `100000` |
| `--no_prefilter` | Parse JSON of every line (original behaviour) | `false` |
| `--workers` | Process this many `.zst` files (or, with `--source arctic`, months) in parallel | `1` |
| `--redo` | Process files again even if an earlier run into `--output_dir` finished them | `false` |
| `--status` | Print what earlier runs into `--output_dir` finished, and exit | `false` |
| `--partition_by_value` | Write each `--value` to its own folder, e.g. `output/subreddit=AskReddit/RC_2020-01.csv` | `false` |
| `--source` | `dumps` (`.zst` files in the input folder) or `arctic` (the Arctic Shift API, see [below](#no-torrent-download-from-the-arctic-shift-api)) | `dumps` |

### Faster filtering and flat memory

**Byte-level prefilter (on by default for exact matching).** Before parsing JSON,
each raw block is searched with one compiled regex for
`"<field>" : "<value1|value2|...>"` (case-insensitive; the value may also be
unquoted, for numbers and booleans). Only matching lines are parsed; the exact
check on the parsed object is unchanged, so the matched records are identical.
Lines that match only by accident (e.g. the value inside
`crosspost_parent_list`) are still rejected by the exact check.
The prefilter is switched off automatically in `--regex` mode and for values
that are not plain ASCII names. Note: malformed lines are then counted only
among candidates; use `--no_prefilter` to count them in the whole file.

**Streaming output.** `--fields` keeps only the listed columns and appends to
the output every `--batch_size` records instead of holding all matches in
memory. Useful for comment dumps from large subreddits. Works for CSV and
Parquet; in streaming Parquet every column is stored as a string (missing
values as nulls), because pandas infers types per batch and Parquet needs one
schema per file. The values are the same text as in the CSV output; cast types
after loading if needed.

**Parallel files.** `--workers N` processes N `.zst` files at once (e.g. several
months), one process per file, logs from all workers go to the same console and
log file. Each worker holds its own buffers, so use `--fields` when running
several workers on comment dumps.

```bash
python reddit_zst_filter_zstandard.py /path/to/dumps \
  --file_filter "^RC_" --value "ukraine,europe" --fields comments
```

Progress is logged with percent of the compressed file and ETA.

**Benchmark** (`benchmarks/compare_with_baseline.py`, first 5,000,000 lines of
`RC_2026-07`, 8 subreddits, 9,154 matches; MacBook, Apple M3, 8 CPUs, Python 3.14):

| | wall time | lines/s | peak RSS | output |
|---|---|---|---|---|
| original (`main`) | 44.8 s | 112k | 2.15 GB | reference |
| prefilter, all fields | 20.4 s | 245k | 0.82 GB | byte-identical |
| prefilter + `--fields comments` | 19.8 s | 252k | 0.74 GB | same records |

`--workers 4` on 4 such files: 79.3 s → 28.0 s (2.8×).

On a full month (MacBook, `RS_2026-07`, 45.7M lines): original 18.7 min,
new version 7.2 min, peak RSS 1.14 GB; output byte-identical to the original.
Comments `RC_2026-07` + `RC_2026-08` (739M lines, two runs in parallel,
`--fields`, 82 columns): 28 min, 220–238k lines/s each, RAM under 1 GB per run.

Outputs of the original and the prefiltered run are cell-by-cell identical.
Equivalence on edge cases: `python tests/test_equivalence.py`.

These numbers were measured before the fixes for matching and output were
added. Since then nulls stay null and nested fields are written as JSON, so the
output is no longer byte-identical to `main` (which writes `None` and Python
text); the benchmark checks that it holds the same records instead.

**After the fixes, resume and `--source arctic`** (first 1,000,000 lines of
`RS_2026-07`, 3 subreddits, 3,638 matches; MacBook, Apple M3, Python 3.10):

| | wall time | lines/s | peak RSS | output |
|---|---|---|---|---|
| original (`main`) | 28.5 s | 35k | 2.45 GB | reference |
| all fields | 9.2 s | 109k | 0.89 GB | same records |
| `--fields comments` | 8.3 s | 120k | 0.84 GB | same records |

On this laptop `main` took 28.5–45.4 s on this sample in different runs and the
new version 8.8–10.9 s, so expect about 3–5× faster with a third to a half of the
peak memory.

Reproduce the comparison on your own dump (baseline = `main` or any other git ref
with `--baseline-ref`; the output is checked to be byte-identical or to hold the
same records; peak memory is measured per run):

```bash
python benchmarks/compare_with_baseline.py /path/to/RC_2023-01.zst \
  --value "ukraine,europe" --lines 5000000 --workers 4
```

### Examples

**Filter by subreddit:**
```bash
python reddit_zst_filter_zstandard.py /path/to/dumps --value ukraine
```

**Multiple subreddits:**
```bash
python reddit_zst_filter_zstandard.py /path/to/dumps --value "python,javascript,java"
```

**Regex search:**
```bash
python reddit_zst_filter_zstandard.py /path/to/dumps \
  --field body \
  --value "^(kyiv|ukrainian)" \
  --regex
```

**Parquet format:**
```bash
python reddit_zst_filter_zstandard.py /path/to/dumps \
  --format parquet \
  --output_dir parquet_output
```

**Filter by author:**
```bash
python reddit_zst_filter_zstandard.py /path/to/dumps \
  --field author \
  --value "username"
```

**Only comments from 2023:**
```bash
python reddit_zst_filter_zstandard.py /path/to/dumps \
  --file_filter "^RC_2023-"
```

### Re-running a command (resume)

Each finished file is recorded in `_manifest.jsonl` in `--output_dir`, with its row
count and a fingerprint of the filter (`--field`, `--value`, `--regex`, `--fields`,
`--format`, ...). Running the same command again skips the files that are already
done, so an interrupted run over many months continues where it stopped:

```bash
python reddit_zst_filter_zstandard.py /path/to/dumps --value ukraine   # stopped with Ctrl+C
python reddit_zst_filter_zstandard.py /path/to/dumps --value ukraine   # does only the rest
```

- A file is processed again when the filter changed, when its output file was
  deleted, or when it failed or was cut short last time.
- `--redo` processes every file again (the behaviour before this option existed).
- `--status` prints what is done (`ok` / `failed` counts, rows written) and which
  files still need a run, then exits.
- Temporary `*.tmp` files left by a killed run are removed at the start of the next run.
- Only one run at a time can use an `--output_dir`: a second one stops at once with
  a message. Give parallel runs their own folders.
- Code that reads every file in `--output_dir` should skip names that start with `_`
  (`_manifest.jsonl`, `_run.lock`, and for `--source arctic` `_sample_plan_*.json` and
  `_monthly_totals.csv`).

Resume is in the Python method only; the jq method always processes every file.
The jq method also stops with a message if it is given `--fields`, `--batch_size`,
`--workers` or `--no_prefilter`, which only the Python method has.

### One folder per value (`--partition_by_value`)

```bash
python reddit_zst_filter_zstandard.py /path/to/dumps \
  --value "AskReddit,ukraine" --partition_by_value
# output/subreddit=AskReddit/RC_2020-01.csv
# output/subreddit=ukraine/RC_2020-01.csv
```

Folder names use the values as typed in `--value`. A value with no matches in a
file gets no file. Needs exact values (not `--regex`).

The files still have the `subreddit` (or `author`) column, so with `--format parquet`
read one folder, `pd.read_parquet("output/subreddit=AskReddit")`, or all of them with
`pd.read_parquet("output", partitioning=None)`. Without `partitioning=None` pyarrow
also takes the column from the folder names and fails on the duplicate.

---

## No torrent? Download from the Arctic Shift API

`reddit_zst_filter_zstandard.py --source arctic` gets the records from the
[Arctic Shift](https://arctic-shift.photon-reddit.com) API instead of `.zst` files.
Leave out the input folder and give the months. The output files are named like
the dumps (`RC_2020-01` for comments, `RS_2020-01` for submissions), with the same
columns, so the code that reads them does not change.

```bash
# all comments and submissions of two small subreddits, January to June 2020
python reddit_zst_filter_zstandard.py --source arctic \
  --value "ukraine,kyiv" --start 2020-01 --end 2020-06

# only submissions, only some fields, as Parquet
python reddit_zst_filter_zstandard.py --source arctic \
  --value ukraine --kind submissions --start 2022-01 --fields submissions --format parquet

# all comments of one author
python reddit_zst_filter_zstandard.py --source arctic \
  --field author --value some_user --kind comments --start 2019-01 --end 2019-12
```

| Option | Description | Default |
|--------|-------------|---------|
| `--source arctic` | Download from the API | `dumps` |
| `--start` | First month, e.g. `2020-01` | required |
| `--end` | Last month (one that ended at least 3 days ago) | the last such month |
| `--kind` | `comments`, `submissions` or `both` | `both` |
| `--min_interval` | Minimum seconds between requests, over all workers | `0.5` (2 requests/s) |
| `--sample N` | Download a reproducible random sample of about N records per value and month | whole months |
| `--batch K` | With `--sample`: the K-th sample, never overlapping batches 1..K-1 | `1` |
| `--seed` | With `--sample`: seed of the random order | `reddit-dump-extractor-v1` |
| `--totals` | Only count records per value, month and kind into `_monthly_totals.csv` | off |

- **Use it for small and medium subreddits, single authors and `--sample`.** Arctic Shift
  is a free service: its docs ask users to be considerate and to use the monthly dumps
  for massive amounts of data. For big subreddits (AskReddit, worldnews, ...) download
  the dump torrents instead.
- Filters by `subreddit` or `author` only (what the API can search), without `--regex`.
- `--workers N` downloads N months at once; they share one rate limit, so the API
  is not asked faster than `--min_interval` allows. Rate limits (HTTP 429) and
  server errors are retried with waits.
- A month that fails is not written (no half months) and is listed at the end;
  run the same command again to get it. Finished months are skipped, as with dumps.
- A month can be downloaded from 3 days after it ends: the API keeps updating
  records (scores, comment counts) for about 36 hours after they are posted. A later
  `--end` is refused, so no month is recorded as done before the API has all of it.

**Samples.** `--sample 1000` cuts each month into short time slots, shuffles them
with `--seed` and downloads whole slots until it has at least 1,000 records per
value. Months with fewer records are downloaded whole. Each record gets the
columns `batch` and `slot_start`. `--batch 2` gives another sample of the same size
that never overlaps batch 1; all batches together are the whole month.
This is a cluster sample by time, not a simple random sample of records: records in
one slot often come from the same threads and events, so treat slots (`slot_start`)
as clusters when you compute standard errors.

```bash
python reddit_zst_filter_zstandard.py --source arctic \
  --value ukraine --kind comments --start 2022-01 --end 2022-12 --sample 1000
# later, a second, non-overlapping sample:
python reddit_zst_filter_zstandard.py --source arctic \
  --value ukraine --kind comments --start 2022-01 --end 2022-12 --sample 1000 --batch 2
# output/RC_2022-01_sample_b1.csv, output/RC_2022-01_sample_b2.csv, ...
```

The slots used by each batch are saved in `_sample_plan_subreddit_comments.json`,
`_sample_plan_subreddit_submissions.json` (or `_author_`) in `--output_dir`. **Keep these files with the
data**: a batch is reproducible only with its saved plan, because the number of
records the API returns for a month can change over time. A batch run again
(`--redo`, or after its file was deleted) takes the same time slots as before. When
a plan exists, its seed and sample size win over the command line.

**Totals.** `--totals` downloads nothing; it writes the number of comments and
submissions per value and month to `_monthly_totals.csv` (columns `field, value, month,
comments_total, comments_source, submissions_total, submissions_source`). For
subreddits it uses the API's precomputed monthly statistics where they exist
(`statistics`), otherwise an exact count (`exact_count`). The statistics can be
slightly off, especially for recent months, since the API updates them over a few days. Months already in the file
are not counted again; with `--redo` they are.

```bash
python reddit_zst_filter_zstandard.py --source arctic \
  --value "AskReddit,ukraine" --start 2020-01 --end 2020-12 --totals
```

---

## Matching Rules

Both methods match the same way:

- Case is ignored, for exact values and for regex patterns: `--value AskReddit` and `--value askreddit` find the same rows. The jq method ignores case for ASCII letters only, which covers subreddit and author names.
- Numbers and booleans are compared as text, so `--field score --value 5` works.
- Records where the field is missing or null never match and are not counted as errors.
- Lines that are not valid JSON objects are counted as errors and skipped, in both methods.

---

## Available Fields

- `author` — Comment/post author
- `body` — Text content
- `subreddit` — Subreddit name
- `created_utc` — Creation timestamp (UTC)
- `score` — Number of votes
- `id` — Unique identifier
- `link_id` — Post link ID
- `parent_id` — Parent comment ID
- `edited` — Edit timestamp
- `archived` — Archive status
- `gilded` — Number of awards

---

## Configuration

Both methods use `config.json` for global settings. Example of it you can find in config.json file. `output.default_format` sets the format used when `--format` is not given.

---

## Output

Each input `.zst` file is processed separately and outputs its own file:

- **Parquet:** `output/RC_2023-01.parquet`
- **CSV:** `output/RC_2023-01.csv` or `output/RC_2023-01.csv.gz` (if compression enabled)

Values are kept as they are in the dump: nulls stay null (an empty cell in CSV), integer columns stay integers, and nested fields such as `gildings` are written as JSON text. With `--fields`, Parquet stores every column as text (see [Faster filtering and flat memory](#faster-filtering-and-flat-memory)).

Each file is written as `<name>.tmp` first and renamed when complete, so a file with the final name is never half-written (for example after Ctrl+C).

If a dump cannot be read to the end (for example a damaged or truncated download, or a disk read error), the rows read before the error are still written, the file is logged as `⚠ Partial` and listed at the end of the log, and the script exits with code 1. A truncated `.zst` (one that ends in the middle of a compressed frame) is detected too; before, it was reported as complete. With the Python method such a file is not recorded as done, so the next run tries it again.

### Logging

Both methods log:
- Processing progress
- Memory usage (RAM, CPU)
- Records matched per file
- Final statistics (total lines, matches, errors, processing rate)

Logs are saved to `logs/bot.log` (see `logging.log_file_name` in `config.json`) with file rotation.

---

## Method Selection Guide

### When to Use Method 1 (Shell)

✅ You prefer `jq` and Unix tools  
✅ Need predictable, controlled memory usage without choosing `--fields`  
✅ Simple filters (exact match or basic regex)  

### When to Use Method 2 (Python)

✅ Want maximum processing speed  
✅ Low RAM: with `--fields`, matches are written in batches (under 1 GB per run in our runs)  
✅ Need detailed error reporting  
✅ Want to resume interrupted runs, one folder per value, or several files in parallel  
✅ Have no dump files: `--source arctic` downloads from the Arctic Shift API  
✅ Using complex regex patterns  

---

## Troubleshooting

### Out of Memory Errors

**Option 1: Use Method 1**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps
```

**Option 2: Reduce chunk size (Method 1)**
```bash
python reddit_zst_filter_zstd_jq.py /path/to/dumps --chunk_size 250000
```

**Option 3: Process files individually** instead of directory

**Option 4: Close other applications** to free up RAM

### Command Not Found (Method 1)

**macOS:**
```bash
brew install zstd coreutils jq
```

**Linux:**
```bash
sudo apt install zstd coreutils jq
```

**Windows:**
Use WSL (see Installation above)

### reddit_zst_filter_zstd_jq: Missing Required Tools

The script needs `zstd`, `jq` and GNU `split`. On Linux and WSL GNU `split` is the normal `split`; on macOS `brew install coreutils` installs it as `gsplit` (the built-in macOS `split` has no `--filter` option). Check with:
```bash
which zstd jq
split --version | head -1    # Linux / WSL: should say "GNU coreutils"
gsplit --version | head -1   # macOS
```

---

## Requirements

### Python Dependencies
- Python 3.10+
- pandas
- pyarrow
- zstandard
- orjson
- psutil
- requests (for `--source arctic`)

### For reddit_zst_filter_zstd_jq
- `zstd` (zstandard command-line tool)
- `jq` (JSON processor)
- GNU `split` (part of coreutils; installed as `gsplit` on macOS)

See `requirements.txt` for full list.

---

## File Structure

```
.
├── reddit_filter_utils.py          # Shared utilities
├── reddit_zst_filter_zstd_jq.py    # Method 1 (Shell Pipes)
├── reddit_zst_filter_zstandard.py  # Method 2 (Python)
├── reddit_run_state.py             # Resume: _manifest.jsonl, --redo, --status
├── reddit_arctic_source.py         # --source arctic: API client, samples, totals
├── config.json                     # Configuration
├── requirements.txt                # Python dependencies
├── tests/                          # Tests (pytest, fake Arctic Shift server) and equivalence tests
├── benchmarks/compare_with_baseline.py  # Speed & memory vs. a baseline git ref
└── logs/                           # Processing logs
```

---

## Tests

The tests generate tiny `.zst` files, so no real dumps are needed:

```bash
pip install pytest
python -m pytest
```

The tests of the jq method run only where `zstd`, `jq` and GNU `split` are installed (Linux, macOS, WSL) and are skipped elsewhere. The `--source arctic` tests use a small fake API server on `127.0.0.1`, so they need no network.

The prefilter, streaming and `--workers` checks run as a script: `python tests/test_equivalence.py`.

---

## Data

Reddit dump files can be downloaded from [Academic Torrents](https://academictorrents.com/details/30dee5f0406da7a353aff6a8caa2d54fd01f2ca1)

---

## Credits

This project is based on:
- **[Watchful1](https://github.com/Watchful1)** — author of [PushshiftDumps](https://github.com/Watchful1/PushshiftDumps/tree/master/scripts)
- **Pushshift Team** — for archiving and providing access to Reddit dataset

Updated and restructured version prepared as part of **Computational Social Science (CSS) course, 2025, NaUKMA**