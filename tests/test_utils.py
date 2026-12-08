"""Unit tests of reddit_filter_utils.py."""
import pandas as pd
import pytest
import zstandard

from reddit_filter_utils import Config, FileReader


@pytest.fixture
def config(config_path):
    return Config(str(config_path))


def test_last_line_without_newline_is_read(tmp_path, config):
    path = tmp_path / "RC_2020-01.zst"
    path.write_bytes(zstandard.ZstdCompressor().compress(b'{"id":"a"}\n{"id":"b"}'))
    assert list(FileReader(config).yield_lines(str(path))) == ['{"id":"a"}', '{"id":"b"}']


def test_write_replaces_output_only_when_complete(tmp_path, config):
    from reddit_filter_utils import write_dataframe

    out = tmp_path / "out" / "RC_2020-01.parquet"
    out.parent.mkdir()
    write_dataframe(pd.DataFrame({"id": ["a", "b"]}), str(out), "parquet", config)

    assert pd.read_parquet(out)["id"].tolist() == ["a", "b"]
    assert [p.name for p in out.parent.iterdir()] == ["RC_2020-01.parquet"]


def test_interrupted_write_leaves_no_output_file(tmp_path, config):
    from reddit_filter_utils import write_dataframe

    class InterruptOnWrite:
        def __str__(self):
            raise KeyboardInterrupt

    out = tmp_path / "out" / "RC_2020-01.csv"
    out.parent.mkdir()
    df = pd.DataFrame({"id": ["a", "b"], "body": ["fine", InterruptOnWrite()]})

    with pytest.raises(KeyboardInterrupt):
        write_dataframe(df, str(out), "csv", config)

    assert list(out.parent.iterdir()) == []
