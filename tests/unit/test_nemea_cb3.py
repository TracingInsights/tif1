"""The stored polars telemetry row is written from a clone (Nemea CB3)."""

from __future__ import annotations

import pytest

pl = pytest.importorskip("polars")

from tif1 import cache as cache_module  # noqa: E402


def test_the_writer_never_locks_the_frame_of_the_script(monkeypatch):
    """polars locks a frame while it writes it: a script reading that frame then hung."""
    frame = pl.DataFrame({"Speed": [1, 2, 3], "Source": ["car", "pos", "car"]})
    written = []
    write = pl.DataFrame.write_ipc_stream

    def spy(self, *args, **kwargs):
        written.append(self)
        return write(self, *args, **kwargs)

    monkeypatch.setattr(pl.DataFrame, "write_ipc_stream", spy)
    blob = cache_module._write_polars_ipc(frame)
    assert len(written) == 1
    assert written[0] is not frame
    assert cache_module._read_polars_ipc(blob).equals(frame)


def test_a_cache_left_at_interpreter_exit_ends_without_an_error(tmp_path, monkeypatch):
    """Its finalizer ran after the module was cleared and printed an ``AttributeError``."""
    cache = cache_module.Cache(tmp_path)
    with monkeypatch.context() as cleared:
        cleared.setattr(cache_module, "os", None)
        cache.__del__()
    cache.set("key", {"a": 1})
    assert cache.get("key") == {"a": 1}
    cache.close()
