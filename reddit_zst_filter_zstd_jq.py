#!/usr/bin/env python3
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Optional, Union, List, Set, Tuple
import re

from reddit_filter_utils import (
    parse_arguments, Config, MemoryMonitor, load_filter_values, resolve_output_format,
    collect_input_files, generate_output_path, build_jq_filter,
    build_jq_program, DataNormalizer, setup_logging, write_dataframe
)


def find_gnu_split() -> Optional[str]:
    """Return the name of GNU split, which has the --filter option, or None.

    Homebrew on macOS installs it as gsplit; Linux and WSL have it as split.
    """
    for name in ('gsplit', 'split'):
        if shutil.which(name) is None:
            continue
        try:
            version = subprocess.run([name, '--version'], capture_output=True, text=True).stdout
        except OSError:
            continue
        if 'GNU' in version:
            return name
    return None


def check_tools(log) -> str:
    """Exit with a clear message unless zstd, jq and GNU split are available.

    Returns the name of GNU split to use.
    """
    if sys.platform == 'win32':
        log.error("The zstd_jq method needs a Unix shell. On Windows run it inside WSL (see README.md).")
        sys.exit(1)
    missing = [tool for tool in ('zstd', 'jq') if shutil.which(tool) is None]
    split_cmd = find_gnu_split()
    if split_cmd is None:
        missing.append('GNU split (gsplit or split from coreutils)')
    if missing:
        log.error(f"Missing required tools: {', '.join(missing)}. See Installation in README.md.")
        sys.exit(1)
    return split_cmd


def process_file_shell(
        file_path: str,
        field: str,
        values: Union[Set[str], List[re.Pattern]],
        regex: bool,
        output_path: str,
        output_format: str,
        chunk_size: int,
        config: Config,
        log,
        split_cmd: str = 'split'
) -> Tuple[str, int, int, int, bool]:
    """Process file using shell commands (zstd + GNU split + jq).

    Returns (file_path, lines, matched, error_lines, failed). failed is True when the
    pipeline did not finish cleanly or the output could not be written.
    """

    jq_filter = build_jq_filter(field, values, regex)
    log.info(f"Processing {os.path.basename(file_path)} with jq filter: {jq_filter}")

    temp_dir = tempfile.mkdtemp(prefix='reddit_filter_')
    lines_processed = 0
    error_lines = 0
    failed = False

    try:
        # The jq program goes in a file, so values with quotes need no shell escaping
        program_path = os.path.join(temp_dir, 'filter.jq')
        with open(program_path, 'w', encoding='utf-8') as f:
            f.write(build_jq_program(jq_filter))

        chunk_cmd = (
            f'jq -c -n -R -f {shlex.quote(program_path)} '
            f'> {shlex.quote(temp_dir)}/chunk_"$FILE".json'
        )
        # pipefail: a zstd error (e.g. a damaged file) makes the command fail, not only a split error
        cmd = (
            'set -o pipefail; '
            f'zstd -dc --memory=2048MB -T0 {shlex.quote(file_path)} | '
            f'{split_cmd} -l {int(chunk_size)} --filter={shlex.quote(chunk_cmd)} -'
        )

        log.info(f"Executing: {cmd}")

        process = subprocess.Popen(
            cmd,
            shell=True,
            executable='/bin/bash',
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )

        stdout, stderr = process.communicate()

        if process.returncode != 0:
            # Keep the chunks written before the failure: the file's first part is still valid
            log.error(f"Command failed with return code {process.returncode}")
            if stderr:
                log.error(f"stderr: {stderr.decode(errors='replace')}")
            failed = True
        elif stderr:
            log.warning(f"stderr: {stderr.decode(errors='replace')}")

        chunk_files = sorted([
            os.path.join(temp_dir, f)
            for f in os.listdir(temp_dir)
            if f.startswith('chunk_') and f.endswith('.json')
        ])

        if not chunk_files:
            log.info(f"No lines read from {os.path.basename(file_path)}")
            return file_path, 0, 0, 0, failed

        log.info(f"Found {len(chunk_files)} chunk files to process")

        all_records = []
        for chunk_file in chunk_files:
            try:
                with open(chunk_file, 'r', encoding='utf-8') as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                record = json.loads(line)
                            except json.JSONDecodeError:
                                error_lines += 1
                                continue
                            if isinstance(record, dict):
                                all_records.append(record)
                            else:
                                # Last line of a chunk: [lines jq read, malformed or non-object lines]
                                lines_processed += record[0]
                                error_lines += record[1]
            except Exception as e:
                log.error(f"Error reading chunk {chunk_file}: {e}")
                failed = True

        status = "⚠ Partial" if failed else "✓ Completed"
        if not all_records:
            log.info(
                f"{status} {os.path.basename(file_path)}: {lines_processed:,} lines, "
                f"0 matched (no output file created)")
            return file_path, lines_processed, 0, error_lines, failed

        log.info(f"Read {len(all_records)} matched records")

        df = DataNormalizer.to_dataframe(all_records, config)
        write_dataframe(df, output_path, output_format, config)

        log.info(
            f"{status} {os.path.basename(file_path)}: {lines_processed:,} lines, "
            f"{len(all_records):,} matched, {error_lines:,} errors -> {output_path}")

        return file_path, lines_processed, len(all_records), error_lines, failed

    except Exception as e:
        log.error(f"Error processing {file_path}: {e}")
        return file_path, lines_processed, 0, error_lines, True

    finally:
        try:
            shutil.rmtree(temp_dir)
        except Exception as e:
            log.warning(f"Failed to remove temp directory {temp_dir}: {e}")


# Options of the shared parser that only reddit_zst_filter_zstandard.py implements
PYTHON_ONLY_OPTIONS = (("--fields", "fields", None), ("--batch_size", "batch_size", None),
                       ("--workers", "workers", 1), ("--no_prefilter", "no_prefilter", False))


def main():
    args = parse_arguments()
    used = [flag for flag, name, default in PYTHON_ONLY_OPTIONS if getattr(args, name) != default]
    if used:
        sys.exit(f"{', '.join(used)} work only with reddit_zst_filter_zstandard.py; "
                 f"the zstd_jq method does not have them")
    config = Config(args.config)
    args.format = resolve_output_format(args.format, config)
    log = setup_logging(config)

    log.info("=" * 80)
    log.info("Method 1 (Shell Pipes) - Reddit Dump Filter")
    log.info("=" * 80)
    log.info(f"Input directory: {args.input}")
    log.info(f"Output directory: {args.output_dir}")
    log.info(f"Output format: {args.format}")
    log.info(f"Field: {args.field} | Value: {args.value} | Regex: {args.regex}")
    log.info(f"Chunk size: {args.chunk_size:,}")
    log.info("=" * 80)

    split_cmd = check_tools(log)
    os.makedirs(args.output_dir, exist_ok=True)

    memory_monitor = MemoryMonitor()
    values = load_filter_values(args, log)

    log.info(f"Scanning for input files matching pattern: {args.file_filter}")
    input_files = collect_input_files(args.input, args.file_filter, config)
    log.info(f"Found {len(input_files)} total files")

    if len(input_files) == 0:
        log.error("No matching files found!")
        sys.exit(1)

    total_processed = 0
    total_lines = 0
    total_matched = 0
    total_errors = 0
    failed_files = []
    start_time = time.time()

    log.info("=" * 80)
    log.info("Starting processing...")
    log.info("=" * 80)

    try:
        for input_file in input_files:
            output_path = generate_output_path(
                input_file, args.output_dir, args.format, config)
            file_path, lines_processed, matched_count, error_count, failed = process_file_shell(
                input_file,
                args.field,
                values,
                args.regex,
                output_path,
                args.format,
                args.chunk_size,
                config,
                log,
                split_cmd
            )

            total_processed += 1
            total_lines += lines_processed
            total_matched += matched_count
            total_errors += error_count
            if failed:
                failed_files.append(file_path)

            progress_pct = (total_processed / len(input_files)) * 100
            mem_stats = memory_monitor.get_usage_stats()
            log.info(
                f"Progress: {total_processed}/{len(input_files)} ({progress_pct:.1f}%) | "
                f"Total matched: {total_matched:,} | RAM: {mem_stats['rss_gb']:.2f} GB"
            )

    except KeyboardInterrupt:
        log.warning("Processing interrupted by user")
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
    log.info(f"Total errors: {total_errors:,}")
    log.info(f"Elapsed time: {elapsed:.1f} seconds")
    if total_lines > 0 and elapsed > 0:  # elapsed can be 0.0 on Windows for a tiny file
        log.info(f"Processing rate: {total_lines / elapsed:.0f} lines/second")
    log.info(f"Output directory: {args.output_dir}")

    if args.format == 'csv':
        csv_compression = config.get('output', 'csv_compression')
        ext = '.csv.gz' if csv_compression == 'gzip' else '.csv'
    else:
        ext = '.parquet'
    output_files = [f for f in os.listdir(args.output_dir) if f.endswith(ext)]
    log.info(f"Output files created: {len(output_files)}")

    total_size = sum(
        os.path.getsize(os.path.join(args.output_dir, f))
        for f in output_files
    ) if output_files else 0
    log.info(f"Total output size: {total_size / (1024 ** 2):.2f} MB")

    if failed_files:
        log.error(f"{len(failed_files)} file(s) had errors, their output may be incomplete:")
        for file_path in failed_files:
            log.error(f"  {file_path}")
        sys.exit(1)


if __name__ == '__main__':
    main()