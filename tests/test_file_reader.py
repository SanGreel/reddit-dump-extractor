"""Unit tests of FileReader.iter_blocks."""
import os
import tracemalloc

import zstandard

from reddit_filter_utils import Config, FileReader


def test_reader_keeps_no_extra_copy_of_a_block(tmp_path, config_path):
    """While the caller holds a block, the reader holds no other copy of it, and the
    decompressed pieces are joined only once (memory peaks at about 3 blocks)."""
    config = Config(str(config_path))
    config._config["file_reading"]["chunk_size_bytes"] = 4 << 20  # several 1 MB reads per block
    text = os.urandom(12 << 20).hex()  # 24 MB of text that compresses about 2x
    lines = "\n".join(text[i:i + 200] for i in range(0, len(text), 200)) + "\n"
    path = tmp_path / "RC_2020-01.zst"
    path.write_bytes(zstandard.ZstdCompressor(level=1).compress(lines.encode()))
    del text, lines

    tracemalloc.start()
    try:
        largest = total = held = 0
        for block, _, _ in FileReader(config).iter_blocks(str(path)):
            held = max(held, tracemalloc.get_traced_memory()[0] - len(block))
            largest = max(largest, len(block))
            total += len(block)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()

    assert total == 24 * (1 << 20) + 24 * (1 << 20) // 200 + 1
    assert held < largest // 2, f"reader holds {held:,} bytes besides a block of up to {largest:,}"
    assert peak < 3.5 * largest, f"peak {peak:,} bytes for blocks of up to {largest:,} bytes"
