#!/usr/bin/env python3
import zstandard
import os
import sys
import argparse
import re
import logging.handlers
from typing import List, Set, Dict, Any, Optional, Union
import json
import pandas as pd
import orjson
import psutil


class Config:
    def __init__(self, config_path: str = "config.json"):
        with open(config_path, 'r') as f:
            self._config = json.load(f)

    def get(self, *keys):
        value = self._config
        for key in keys:
            value = value[key]
        return value


def json_loads(data: Union[str, bytes]) -> Dict[str, Any]:
    if isinstance(data, str):
        data = data.encode('utf-8')
    elif not isinstance(data, bytes):
        data = str(data).encode('utf-8')
    return orjson.loads(data)


def setup_logging(config: Config) -> logging.Logger:
    """Налаштувати логування (не глобально!)"""
    log = logging.getLogger("reddit_filter")

    # Очистити попередні handlers
    log.handlers.clear()

    log.setLevel(logging.INFO)
    log_formatter = logging.Formatter(config.get('logging', 'log_format'))

    log_str_handler = logging.StreamHandler()
    log_str_handler.setFormatter(log_formatter)
    log.addHandler(log_str_handler)

    log_dir = config.get('logging', 'log_dir')
    if not os.path.exists(log_dir):
        os.makedirs(log_dir)

    log_file_handler = logging.handlers.RotatingFileHandler(
        os.path.join(log_dir, config.get('logging', 'log_file_name')),
        maxBytes=config.get('logging', 'log_max_bytes'),
        backupCount=config.get('logging', 'log_backup_count'),
        encoding='utf-8'
    )
    log_file_handler.setFormatter(log_formatter)
    log.addHandler(log_file_handler)

    return log


class TruncatedFileError(Exception):
    """The .zst file ends in the middle of a zstd frame, e.g. after an interrupted download."""


_ZSTD_MAGIC = 0xFD2FB528


def zst_ends_cleanly(path: str) -> bool:
    """True when every zstd frame in the file is complete.

    Walks the frame and block headers without decompressing: a few small reads
    per compressed block, about a second for a 30 GB dump. A file cut short (an
    interrupted download) ends inside a frame, so this returns False for it.
    """
    size = os.path.getsize(path)
    pos = 0
    with open(path, 'rb') as f:
        while pos < size:
            f.seek(pos)
            head = f.read(18)  # the longest possible frame header
            if len(head) < 8:
                return False
            magic = int.from_bytes(head[:4], 'little')
            if magic & 0xFFFFFFF0 == 0x184D2A50:  # skippable frame: magic, 4-byte size, data
                pos += 8 + int.from_bytes(head[4:8], 'little')
                continue
            if magic != _ZSTD_MAGIC:
                return False
            try:
                header_size = zstandard.frame_header_size(head)
                has_checksum = zstandard.get_frame_parameters(head).has_checksum
            except zstandard.ZstdError:
                return False
            pos += header_size
            while True:
                f.seek(pos)
                raw = f.read(3)
                if len(raw) < 3:
                    return False
                header = int.from_bytes(raw, 'little')
                last, block_type, block_size = header & 1, (header >> 1) & 3, header >> 3
                if block_type == 3:  # reserved: not a valid block
                    return False
                pos += 3 + (1 if block_type == 1 else block_size)  # an RLE block stores 1 byte
                if last:
                    break
            if has_checksum:
                pos += 4
    return pos == size


class FileReader:
    def __init__(self, config: Config):
        self.config = config

    def read_and_decode(
            self,
            reader: zstandard.ZstdDecompressionReader,
            chunk_size: int,
            max_window_size: int,
            previous_chunk: Optional[bytes] = None,
            bytes_read: int = 0
    ) -> str:
        chunk = reader.read(chunk_size)
        bytes_read += chunk_size
        if previous_chunk is not None:
            chunk = previous_chunk + chunk
        try:
            return chunk.decode()
        except UnicodeDecodeError:
            if bytes_read > max_window_size:
                raise UnicodeError(f"Unable to decode frame after reading {bytes_read:,} bytes")
            return self.read_and_decode(reader, chunk_size, max_window_size, chunk, bytes_read)

    def yield_lines(self, file_path: str):
        with open(file_path, 'rb') as file_handle:
            buffer = ''
            reader = zstandard.ZstdDecompressor(
                max_window_size=self.config.get('file_reading', 'zst_max_window_size_bytes')
            ).stream_reader(file_handle)
            while True:
                chunk = self.read_and_decode(
                    reader,
                    self.config.get('file_reading', 'chunk_size_bytes'),
                    self.config.get('file_reading', 'max_window_size_bytes')
                )
                if not chunk:
                    break
                lines = (buffer + chunk).split("\n")
                for line in lines[:-1]:
                    yield line
                buffer = lines[-1]
            if buffer:
                # last line of a file that doesn't end with a newline
                yield buffer
            reader.close()

    def iter_blocks(self, file_path: str):
        """
        Yield (block, compressed_pos, compressed_size).

        `block` is raw bytes made of complete lines, each ending with b"\n".
        Works on bytes end to end: no utf-8 decode/encode, so a multi-byte
        character split between two reads is not a problem (b"\n" never
        occurs inside a utf-8 sequence). compressed_pos is how far into the
        .zst file we are, for progress/ETA.

        If the file ends in the middle of a zstd frame (e.g. an interrupted
        download), the complete lines are yielded, the cut-off last line is
        dropped and TruncatedFileError is raised. The stream reader itself
        stops quietly at a cut, so this is checked from the frame and block
        headers first (zst_ends_cleanly), which costs about a second for a
        30 GB file and keeps the reader's memory use as before.
        """
        chunk_size = self.config.get('file_reading', 'chunk_size_bytes')
        compressed_size = os.path.getsize(file_path)
        complete = zst_ends_cleanly(file_path)
        with open(file_path, 'rb') as file_handle:
            reader = zstandard.ZstdDecompressor(
                max_window_size=self.config.get('file_reading', 'zst_max_window_size_bytes')
            ).stream_reader(file_handle, read_across_frames=True)  # zstd -dc reads every frame too
            remainder = b''
            while True:
                chunk = reader.read(chunk_size)
                if not chunk:
                    break
                data = remainder + chunk
                del chunk
                last_nl = data.rfind(b'\n')
                if last_nl == -1:
                    remainder = data
                    continue
                remainder = data[last_nl + 1:]
                block = data[:last_nl + 1]
                del data  # don't hold a second copy of the block while the caller works on it
                yield block, file_handle.tell(), compressed_size
                del block
            reader.close()
        if not complete:
            raise TruncatedFileError("file ends in the middle of a zstd frame (truncated download?)")
        if remainder:
            yield remainder + b'\n', compressed_size, compressed_size  # last line without a newline


class MemoryMonitor:
    def __init__(self):
        self.process = psutil.Process()

    def get_current_usage_gb(self) -> float:
        return self.process.memory_info().rss / (1024 ** 3)

    def get_usage_stats(self) -> Dict[str, float]:
        mem_info = self.process.memory_info()
        return {
            'rss_gb': mem_info.rss / (1024 ** 3),
            'vms_gb': mem_info.vms / (1024 ** 3),
            'percent': self.process.memory_percent()
        }


def value_to_text(value: Any) -> Optional[str]:
    """Text form of a JSON value: None stays None, nested values become JSON."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, (dict, list)):
        return orjson.dumps(value).decode('utf-8')
    return str(value)


def field_matches(record: Dict[str, Any], field: str,
                  values: Union[Set[str], List[re.Pattern]], regex: bool) -> bool:
    """Check record[field] against the filter values, ignoring case.

    Numbers and booleans are compared as text. A missing or null field never matches.
    """
    text = value_to_text(record.get(field))
    if text is None:
        return False
    if regex:
        return any(reg.search(text) for reg in values)
    return text.lower() in values


class DataNormalizer:
    # Columns holding only these kinds of values (and nulls) keep a nullable typed dtype
    TYPED_COLUMNS = {
        'integer': 'Int64',
        'floating': 'Float64',
        'mixed-integer-float': 'Float64',
        'boolean': 'boolean',
    }

    @staticmethod
    def to_dataframe(records: List[Dict[str, Any]], config: Config,
                     columns: Optional[List[str]] = None) -> pd.DataFrame:
        # dtype=object keeps ints as ints: by default pandas turns an int column with nulls into floats
        df = pd.DataFrame(records, columns=columns, dtype=object)
        return DataNormalizer.normalize_dataframe(df, config)

    @staticmethod
    def normalize_dataframe(df: pd.DataFrame, config: Config) -> pd.DataFrame:
        """Give every column one type that CSV and Parquet can store.

        Numbers and booleans keep nullable types. Other columns and the fields listed in
        config become text, with nested values written as JSON. Nulls stay null.
        """
        text_fields = set(config.get('data_normalization', 'problematic_fields'))
        for col in df.columns:
            kind = pd.api.types.infer_dtype(df[col], skipna=True)
            dtype = DataNormalizer.TYPED_COLUMNS.get(kind)
            if dtype is not None and col not in text_fields:
                try:
                    df[col] = df[col].astype(dtype)
                    continue
                except (TypeError, ValueError, OverflowError):
                    pass  # e.g. an int too big for int64: store it as text
            if kind not in ('string', 'empty'):
                df[col] = df[col].map(value_to_text, na_action='ignore')
            df[col] = df[col].astype('string')
        return df


def write_dataframe(df: pd.DataFrame, output_path: str, output_format: str, config: Config) -> None:
    """Write df to output_path through a temporary file.

    The output gets its final name only once it is complete, so an interrupted
    or failed write never leaves a truncated file that looks finished.
    """
    tmp_path = output_path + '.tmp'
    try:
        if output_format == 'parquet':
            df.to_parquet(
                tmp_path,
                engine='pyarrow',
                compression=config.get('output', 'parquet_compression'),
                index=False
            )
        else:
            df.to_csv(
                tmp_path,
                compression=config.get('output', 'csv_compression'),
                index=False
            )
        os.replace(tmp_path, output_path)
    except BaseException:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def build_jq_filter(field: str, values: Union[Set[str], List[re.Pattern]], regex: bool) -> str:
    """Build a jq expression that keeps the records matching field and values.

    Same rules as field_matches: case is ignored (jq's ascii_downcase only covers
    ASCII letters), numbers and booleans are compared as text, and a missing or
    null field never matches. Values are written as JSON strings, which jq reads
    as string literals, so quotes and backslashes in them are safe.
    """
    path = f'.[{json.dumps(field)}]'
    text = f'({path} | tostring)'
    if regex:
        pattern = '|'.join(p.pattern for p in values)
        condition = f'{text} | test({json.dumps(pattern)}; "i")'
    else:
        literals = ', '.join(json.dumps(v) for v in sorted(values))
        condition = f'{text} | ascii_downcase | IN({literals})'
    return f'select({path} != null and ({condition}))'


def build_jq_program(jq_filter: str) -> str:
    """Build the jq program run on each chunk with `jq -c -n -R`.

    jq reads raw lines (-R) and parses each one with fromjson inside try, so a
    malformed line or a line that is not a JSON object is counted as an error
    and skipped, like in the Python method, instead of stopping jq and losing
    the rest of the chunk.

    It prints the matching records and then, as the last line, the array
    [lines read, error lines]. That line is never a record, so the caller can
    report lines scanned and errors and not only lines matched. Each line is
    wrapped in an object, so the final null can only mean "no more input".
    """
    return (
        'def bad: .bad or (.value | type) != "object";\n'
        'foreach ((inputs | try {value: fromjson} catch {bad: true}), null) as $item\n'
        '  ({lines: 0, errors: 0};\n'
        '   if $item == null then .\n'
        '   else .lines += 1 | if ($item | bad) then .errors += 1 else . end\n'
        '   end;\n'
        '   if $item == null then [.lines, .errors]\n'
        '   elif ($item | bad) then empty\n'
        f'   else ($item.value | {jq_filter})\n'
        '   end)\n'
    )


# Values that are safe for the byte-level prefilter: plain ASCII names
# (subreddits, usernames, ids). They never need JSON escaping, and
# re.IGNORECASE on bytes folds ASCII case exactly like str.lower() does.
_SAFE_VALUE_RE = re.compile(r'^[A-Za-z0-9_\-]+$')


def build_prefilter(field: str, values, regex: bool, log: logging.Logger):
    """
    Build a bytes regex that finds candidate lines before JSON parsing.

    It matches  "<field>" : "<one of values>"  anywhere in the raw line, and
    also the unquoted form  "<field>" : <value>  that numbers and booleans
    have (e.g. "score":5), since field_matches compares those as text.
    It is a superset check: every line the exact filter would accept
    contains this text, so results are identical; lines it lets through
    by accident (e.g. the value inside crosspost_parent_list) are still
    rejected by the exact check on the parsed object.

    Returns None (= check every line, original behaviour) when the filter
    can't be expressed safely: regex mode, or non-ASCII / unusual values.
    """
    if regex:
        log.info("Prefilter disabled: regex mode")
        return None
    if not _SAFE_VALUE_RE.match(field) or not all(_SAFE_VALUE_RE.match(v) for v in values):
        log.info("Prefilter disabled: field/values are not plain ASCII names")
        return None
    alternation = b'|'.join(re.escape(v.encode()) for v in sorted(values))
    pattern = (b'"' + re.escape(field.encode()) + rb'"\s*:\s*(?:"(?:' + alternation + rb')"'
               rb'|(?:' + alternation + rb')[\s,}])')
    log.info(f"Prefilter enabled on raw bytes: {pattern.decode()} (case-insensitive)")
    return re.compile(pattern, re.IGNORECASE)


def iter_candidate_lines(block: bytes, prefilter):
    """Yield each line of `block` that contains a prefilter match (once per line)."""
    pos = 0
    search = prefilter.search
    while True:
        m = search(block, pos)
        if m is None:
            return
        start = block.rfind(b'\n', 0, m.start()) + 1
        end = block.find(b'\n', m.end())
        yield block[start:end]
        pos = end + 1  # skip the rest of this line


def resolve_fields(fields_arg: Optional[str], config: 'Config') -> Optional[List[str]]:
    """--fields: comma-separated list, or the name of a preset from config.json."""
    if not fields_arg:
        return None
    presets = config._config.get('field_presets', {})
    if fields_arg in presets:
        return list(presets[fields_arg])
    return [f.strip() for f in fields_arg.split(',') if f.strip()]


def resolve_output_format(format_arg: Optional[str], config: Config) -> str:
    """--format if given, else output.default_format from config.json (csv if unset)."""
    output_format = format_arg or config._config.get('output', {}).get('default_format') or 'csv'
    if output_format not in ('parquet', 'csv'):
        sys.exit(f"Unknown output.default_format in config.json: {output_format!r} (use parquet or csv)")
    return output_format


def format_eta(seconds: float) -> str:
    seconds = int(max(seconds, 0))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}"


def build_parser(input_optional: bool = False) -> argparse.ArgumentParser:
    """Options shared by both methods. input_optional: the input folder may be left out."""
    parser = argparse.ArgumentParser(
        description="Filter Reddit dumps and output to Parquet/CSV format",
        formatter_class=argparse.RawDescriptionHelpFormatter
    )

    if input_optional:
        parser.add_argument("input", nargs="?", default=None,
                            help="Input folder to recursively read .zst files from")
    else:
        parser.add_argument("input", help="Input folder to recursively read .zst files from")

    parser.add_argument(
        "--output_dir",
        help="Output directory (default: output)",
        default="output"
    )

    parser.add_argument(
        "--format",
        help="Output format: parquet or csv (default: output.default_format in config.json, csv)",
        choices=['parquet', 'csv'],
        default=None
    )

    parser.add_argument(
        "--field",
        help="Field to filter on (default: subreddit)",
        default='subreddit'
    )

    parser.add_argument(
        "--value",
        help="Value(s) to match, comma separated (default: ukraine)",
        default='ukraine'
    )

    parser.add_argument(
        "--regex",
        help="Treat values as regex patterns",
        action='store_true',
        default=False
    )

    parser.add_argument(
        "--file_filter",
        help="Regex pattern filenames must match (default: ^RC_|^RS_)",
        default="^RC_|^RS_"
    )

    parser.add_argument(
        "--chunk_size",
        type=int,
        help="Lines per chunk, used only by the zstd_jq method (default: 1000000)",
        default=1000000
    )

    parser.add_argument(
        "--fields",
        help="Keep only these fields: comma-separated list or a preset name from "
             "config.json field_presets (e.g. submissions, comments). "
             "The output is then written in batches (CSV and Parquet), so RAM stays flat.",
        default=None
    )

    parser.add_argument(
        "--batch_size",
        type=int,
        help="Matched records per write when --fields is set (default: from config.json)",
        default=None
    )

    parser.add_argument(
        "--workers",
        type=int,
        help="Process this many .zst files in parallel (one process per file; default: 1). "
             "RAM grows with the number of workers, so combine with --fields on big files.",
        default=1
    )

    parser.add_argument(
        "--no_prefilter",
        help="Parse JSON of every line (original behaviour; slower). "
             "Use to compare results or to count malformed lines in the whole file.",
        action='store_true',
        default=False
    )

    parser.add_argument("--config", help="Path to config file (default: config.json)", default="config.json")

    return parser


def parse_arguments() -> argparse.Namespace:
    return build_parser().parse_args()


def collect_input_files(input_dir: str, file_filter: str, config: Config) -> List[str]:
    input_files = []
    file_pattern = re.compile(file_filter)
    file_extension = config.get('file_filtering', 'file_extension')

    for subdir, dirs, files in os.walk(input_dir):
        files.sort()
        for file_name in files:
            if file_name.endswith(file_extension) and file_pattern.search(file_name):
                input_path = os.path.join(subdir, file_name)
                input_files.append(input_path)

    return input_files


def load_filter_values(args: argparse.Namespace, log: logging.Logger) -> Union[Set[str], List[re.Pattern]]:
    values = set(v.strip() for v in args.value.split(",") if v.strip())

    if args.regex:
        regexes = []
        for reg in values:
            try:
                regexes.append(re.compile(reg, re.IGNORECASE))
            except re.error as e:
                log.error(f"Invalid regex pattern '{reg}': {e}")
                sys.exit(1)
        log.info(f"Compiled {len(regexes)} regex pattern(s) for field '{args.field}'")
        return regexes
    else:
        lower_values = {val.lower() for val in values}
        log.info(f"Loaded {len(lower_values)} value(s) for exact matching on field '{args.field}'")
        return lower_values


def generate_output_path(input_file: str, output_dir: str, output_format: str, config: Config) -> str:
    base_name = os.path.basename(input_file)
    file_extension = config.get('file_filtering', 'file_extension')
    name_without_ext = base_name.replace(file_extension, '')

    if output_format == 'csv':
        csv_compression = config.get('output', 'csv_compression')
        if csv_compression == 'gzip':
            output_name = f"{name_without_ext}.csv.gz"
        else:
            output_name = f"{name_without_ext}.csv"
    else:
        output_name = f"{name_without_ext}.parquet"

    return os.path.join(output_dir, output_name)