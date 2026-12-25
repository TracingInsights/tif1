"""Unified caching: SQLite tier, in-memory LRU tiers, backend lap caches, session memo.

This module owns every cache layer in tif1 so there is a single place that knows
what is cached where:

- :class:`LRUCache` — the one bounded-LRU implementation, shared by the
  in-memory tiers and the process-global backend lap caches.
- :class:`Cache` — persistent SQLite tier plus in-memory LRU tiers, fronted by
  a kind-based interface (:meth:`Cache.get_entry`, :meth:`Cache.set_entry`,
  :meth:`Cache.invalidate`). The long-standing ``get``/``set``/
  ``get_telemetry``/``set_telemetry``/``has_session_data`` methods are thin
  wrappers over it and remain the hot paths.
- :func:`get_backend_lap_cache` / :func:`clear_lap_cache` — the process-global
  pandas/polars lap-caching tier (``tif1.core.clear_lap_cache`` remains an
  alias for backward compatibility).
- :class:`SessionMemo` — the per-``Session`` memo tier: path-keyed JSON
  payloads, (driver, lap)-keyed telemetry payloads and materialized
  DataFrames, fastest-lap-reference state, the persistent-cache probe result,
  and per-driver telemetry failure tracking.
"""

from __future__ import annotations

import atexit
import contextlib
import importlib
import logging
import os
import pickle
import sqlite3
import struct
import sys
import threading
import time
import zlib
from collections import OrderedDict
from collections.abc import Iterable, Iterator
from itertools import repeat
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import quote, unquote

from .core_utils.constants import COLUMNAR_CHUNK_LAPS, MAX_CACHE_SIZE, columnar_chunk_first_lap
from .core_utils.gc_control import suspend_gc as _suspend_gc
from .core_utils.json_utils import (
    NATIVE_TELEMETRY_DECODER_AVAILABLE,
    decode_one_telemetry_payload,
    decode_telemetry_payload,
    json_dumps_bytes,
    json_loads,
)
from .core_utils.runtime import IS_EMSCRIPTEN, THREADS_AVAILABLE

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)


TelemetryCacheKey = tuple[int, str, str, str, int]
CacheKind = Literal["json", "telemetry"]
InvalidateScope = Literal["all", "memory", "json", "telemetry", "ergast"]
SessionMemoKind = Literal["json", "telemetry_payload", "telemetry_df"]
FastestLapRefKind = Literal["laps", "drivers"]

# SQLite-tier compression: telemetry payloads compress ~12x (numeric JSON),
# cutting insert/WAL volume on cold write-cache loads. Values below the
# threshold stay plain TEXT so small rows keep the legacy storage shape.
# zstd-1 compresses ~4.5x faster than zlib-3 at a slightly better ratio and
# decompresses ~2x faster (measured on the 1452-payload Monaco set), so it is
# the codec whenever a zstd binding is available; zlib remains the fallback and
# legacy zlib rows stay readable (zstd frames carry a 4-byte magic prefix).
#
# Python 3.14+ ships zstd in the standard library (PEP 784, ``compression.zstd``)
# and is preferred there; older interpreters use the third-party ``zstandard``
# wheel. Both bind the same libzstd and emit identical single-frame blobs with
# the content size in the header, so a cache written under one binding reads
# under the other (verified: package one-shot decompress of stdlib frames and
# vice versa; compress/decompress throughput within noise of each other).
_SQLITE_COMPRESS_MIN_BYTES = 4096
_SQLITE_COMPRESS_LEVEL = 3
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
_ZSTD_LEVEL = 1

_zstd_compress: Callable[[bytes], bytes] | None
_zstd_decompress: Callable[[bytes], bytes] | None
# Exception types a corrupt zstd frame raises; empty when no binding is present
# so ``except _ZSTD_ERRORS`` stays valid (an empty tuple catches nothing).
_ZSTD_ERRORS: tuple[type[Exception], ...]

if sys.version_info >= (3, 14):  # pragma: no cover - interpreter dependent
    try:
        from compression import zstd as _stdlib_zstd
    except ImportError:  # interpreter built without libzstd
        _stdlib_zstd = None
else:  # pragma: no cover - interpreter dependent
    _stdlib_zstd = None

if _stdlib_zstd is not None:  # pragma: no cover - interpreter dependent
    _STDLIB_ZSTD_COMPRESSOR = _stdlib_zstd.ZstdCompressor(level=_ZSTD_LEVEL)
    _STDLIB_ZSTD_FLUSH_FRAME = _stdlib_zstd.ZstdCompressor.FLUSH_FRAME

    def _zstd_compress(blob: bytes) -> bytes:
        # One long-lived compressor (context reuse, internally locked);
        # FLUSH_FRAME closes the frame so each call yields a standalone blob.
        return _STDLIB_ZSTD_COMPRESSOR.compress(blob, _STDLIB_ZSTD_FLUSH_FRAME)

    _zstd_decompress = _stdlib_zstd.decompress
    _ZSTD_ERRORS = (_stdlib_zstd.ZstdError,)
else:  # pragma: no cover - interpreter dependent
    try:
        # importlib keeps the static checker out of it: the wheel is only
        # declared for python_version < "3.14", so a plain import statement is
        # unresolvable on newer interpreters.
        _zstandard = importlib.import_module("zstandard")

        _zstd_compress = _zstandard.ZstdCompressor(level=_ZSTD_LEVEL).compress
        _zstd_decompress = _zstandard.ZstdDecompressor().decompress
        _ZSTD_ERRORS = (_zstandard.ZstdError,)
    except ImportError:  # defensive fallback only
        _zstd_compress = None
        _zstd_decompress = None
        _ZSTD_ERRORS = ()
        # Reached only on an interpreter built without libzstd (3.14+) or with
        # the zstandard wheel removed (3.11-3.13): payload rows fall back to
        # zlib-3, which is measurably slower. Surface it instead of hiding it.
        logger.info("No zstd binding available; SQLite cache falls back to zlib compression")

# Pergamon Q15: a ``zstandard.ZstdDecompressor`` must not be used by two
# threads at once, so worker threads decompress through a per-thread
# instance; the stdlib module-level ``decompress`` (3.14+) builds its own
# context per call and is safe as is. Both release the GIL while decoding.
_zstd_decompress_mt: Callable[[bytes], bytes] | None
if _stdlib_zstd is not None or _zstd_decompress is None:  # pragma: no cover - interpreter dependent
    _zstd_decompress_mt = _zstd_decompress
else:  # pragma: no cover - interpreter dependent
    _ZSTD_TLS = threading.local()

    def _zstd_decompress_mt(blob: bytes) -> bytes:
        dctx = getattr(_ZSTD_TLS, "dctx", None)
        if dctx is None:
            dctx = _ZSTD_TLS.dctx = _zstandard.ZstdDecompressor()
        return dctx.decompress(blob)


# Materialized-frame codec: lz4 (level 0) halves both compress and decompress
# time vs zstd-1 on the 1452-frame Monaco set (~2x faster, +26% stored bytes)
# — the frame tier is write-once/read-many, so read/write speed beats ratio.
# zstd remains the fallback (and legacy zstd rows stay readable via magic).
_lz4_frame: ModuleType | None
try:  # pragma: no cover - trivial import guard
    # importlib for the same reason as zstandard: no lz4 wheels on 3.15 yet.
    _lz4_frame = importlib.import_module("lz4.frame")
    _LZ4_MAGIC = b"\x04\x22\x4d\x18"
except ImportError:  # pragma: no cover - defensive fallback only
    _lz4_frame = None
    _LZ4_MAGIC = b""

# The frame tier needs at least one of its codecs; zlib is deliberately not a
# frame-tier fallback (the tier is a pure speed optimization over the payload
# tier, and zlib would make it slower than re-parsing the payload).
_FRAME_CODEC_AVAILABLE = _lz4_frame is not None or _zstd_compress is not None


def _compress_frame_blob(blob: bytes | bytearray | memoryview) -> bytes:
    """Compress a pickled frame for the frame tier (lz4 when available)."""
    if _lz4_frame is not None:
        return _lz4_frame.compress(blob, compression_level=0)
    if _zstd_compress is None:  # pragma: no cover - callers gate on the tier
        raise ValueError("No frame-tier codec available")
    # The zstd binding is typed for bytes; the driver encoder hands a view.
    return _zstd_compress(blob if isinstance(blob, bytes) else bytes(blob))


_FRAME_COMPRESS_WORKERS = 8


def _frame_compress_pool(n_blobs: int) -> Any:
    """Thread pool for the driver-blob compress of one write (None below two blobs).

    Only python-lz4 is known to release the GIL here; the zstd fallback
    compresses inline.
    """
    if n_blobs < 2 or _lz4_frame is None or not THREADS_AVAILABLE:
        return None
    from concurrent.futures import ThreadPoolExecutor

    return ThreadPoolExecutor(
        max_workers=min(_FRAME_COMPRESS_WORKERS, n_blobs), thread_name_prefix="tif1-frame-lz4"
    )


def _compress_driver_row(prefix: bytes | None, content: bytes | bytearray | memoryview) -> bytes:
    """Stored form of a driver row: the narrowing plan (if any) + the compressed content."""
    compressed = _compress_frame_blob(content)
    return compressed if prefix is None else prefix + compressed


# Olympia H1: a narrowed driver row starts with this magic, outside the
# compressed content (``frame_codec.encode_driver_row``; the bytes are
# ``frame_narrow.NARROW_MAGIC``, repeated so the check imports nothing).
_NARROW_ROW_MAGIC = b"TF1\x03"


def _expand_narrow_row(blob: Any, codec: Any) -> Any:
    """Decompress a narrowed driver row and widen it into a writable driver blob.

    The content is decompressed straight into a buffer of the expanded length
    (pyarrow fills the front and leaves the slack for the widened columns), so
    the untouched columns are written once, by the decompressor. Raises
    ``ValueError`` on a malformed row.
    """
    from .core_utils import frame_narrow

    plan, inner = frame_narrow.split_row(blob)
    size = plan[0]
    buffer: Any = None
    if codec is not None and bytes(inner[:4]) == _LZ4_MAGIC:
        try:
            buffer = codec.decompress(inner, decompressed_size=size, memory_pool=_PA_LZ4_POOL[0])
        except (OSError, RuntimeError, TypeError, ValueError, _arrow_error()):
            # A corrupt frame (pyarrow raises OSError), or a pyarrow that
            # insists on the exact size: the serial path below decides.
            buffer = None
    if buffer is None:
        try:
            raw = _decompress_frame_blob(inner)
        except (*_ZSTD_ERRORS, OSError, RuntimeError) as e:
            raise ValueError(f"corrupt narrowed driver row: {e}") from e
        if len(raw) > size:
            raise ValueError("narrowed driver row content exceeds its plan")
        buffer = bytearray(size)
        buffer[: len(raw)] = raw
    frame_narrow.expand(plan, buffer)
    return buffer


def _decompress_frame_blob(blob: Any) -> Any:
    """Decompress a frame-tier blob; both lz4 and legacy zstd rows read.

    lz4 rows come back as a writable ``bytearray`` so the typed-columnar
    decoder can view them in place instead of copying; a narrowed driver row
    (Olympia H1) comes back widened into its driver blob. Raises
    ``ValueError`` when no importable codec can read the row (for example a
    legacy zstd row on an interpreter with lz4 but no zstd binding), so the
    batch reader treats it as a corrupt-row miss instead of aborting.
    """
    if blob[:4] == _NARROW_ROW_MAGIC:
        return _expand_narrow_row(blob, None)
    if _lz4_frame is not None and blob[:4] == _LZ4_MAGIC:
        return _lz4_frame.decompress(blob, return_bytearray=True)
    if _zstd_decompress is None or _zstd_decompress_mt is None:
        raise ValueError("No codec available for frame-tier row")
    return _zstd_decompress_mt(blob)  # thread-safe: P2 calls this from workers


# Pergamon P2: python-lz4 holds the GIL, so decompressing 1400+ frame blobs
# is serial (~35 ms on the Monaco set) however many cores there are.
# pyarrow's lz4 codec reads the same lz4-frame blobs, releases the GIL and
# returns a mutable buffer (no bytearray copy): 8 worker threads measured
# 33 -> 10 ms, and the chunks are consumed as they complete so frame
# decoding overlaps the remaining decompression. The lz4 frame header
# carries the content size python-lz4 stored (FLG bit 3); blobs without it,
# legacy zstd rows and pyarrow builds without lz4 use the serial path.
_PA_LZ4_CODEC: Any = None
_PA_LZ4_PROBED = False
_PARALLEL_DECOMPRESS_MIN_BLOBS = 32
_PARALLEL_DECOMPRESS_MAX_WORKERS = 8
# Legacy per-frame hits below this count are not worth a background rewrite.
_LEGACY_UPGRADE_MIN_FRAMES = 32
_LEGACY_UPGRADE_DELAY_S = 0.25


#: pyarrow's system allocator for the decompressed rows and the IPC reads.
#: The default pool (mimalloc) warms up a heap per thread on first use (~40 ms
#: in a fresh process) and, on the multi-MB buffers of a frame-tier read,
#: stalls for hundreds of ms: the 20 polars IPC rows of a race took 0.5-4.6 s
#: serially (53 ms-1.2 s on 8 threads) against 66-142 ms (22-35 ms).
#: Nemea NM1: it asks for huge pages (``MADV_HUGEPAGE``), as tif1's own buffers
#: did from Elis E4 until NM1. Once memory is fragmented the kernel compacts it
#: inside every 2 MB page fault and falls back to small pages anyway: the 20
#: pandas rows of a race took 633 ms in tif1's huge-page buffers and 385 ms
#: from the default pool, against 83 ms from the system pool (laptop).
_PA_LZ4_POOL: list[Any] = [None]


def _pa_system_pool() -> Any:
    """pyarrow's system memory pool (see :data:`_PA_LZ4_POOL`), resolved once."""
    if _PA_LZ4_POOL[0] is None:
        _PA_LZ4_POOL[0] = importlib.import_module("pyarrow").system_memory_pool()
    return _PA_LZ4_POOL[0]


def _pa_lz4_codec() -> Any:
    global _PA_LZ4_CODEC, _PA_LZ4_PROBED
    if not _PA_LZ4_PROBED:
        try:
            pa = importlib.import_module("pyarrow")
            codec = pa.Codec("lz4")
            _pa_system_pool()
            _PA_LZ4_CODEC = codec
        except Exception:  # pragma: no cover - pyarrow without lz4 support
            _PA_LZ4_CODEC = None
        # Marked only once the codec and pool exist: a concurrent first caller
        # never sees "probed" with the codec still unset.
        _PA_LZ4_PROBED = True
    return _PA_LZ4_CODEC


def _lz4_frame_content_size(blob: bytes) -> int:
    """Content size stored in an lz4 frame header, or -1 when absent."""
    if len(blob) < 15 or blob[:4] != _LZ4_MAGIC or not (blob[4] & 0x08):
        return -1
    return int.from_bytes(blob[6:14], "little")


# Pergamon Q11: one process-wide decompression pool instead of an executor
# per batch (thread spin-up + join measured ~0.6 ms per warm load), and one
# task per row when the rows are driver-sized (22 x ~1 MB rows went into 3
# chunks of 8 before: 11.5 -> 6.2 ms on 8 threads). The driver-tier reader
# submits each row the moment SQLite hands it over, so the blob assembly of
# the next row overlaps the decompression of the previous ones.
_DECOMPRESS_POOL: Any = None
_DECOMPRESS_POOL_LOCK = threading.Lock()
_DECOMPRESS_THREAD_PREFIX = "tif1-frame-decompress"
# Rows at least this big are decompressed one per task; smaller rows (the
# legacy per-lap tier, ~16 KB each) are chunked so task overhead stays small.
_PER_ROW_TASK_MIN_BYTES = 256 * 1024


def _decompress_workers() -> int:
    if not THREADS_AVAILABLE:
        return 1
    return min(_PARALLEL_DECOMPRESS_MAX_WORKERS, os.cpu_count() or 1)


def _decompress_pool() -> Any:
    """The shared decompression executor (created on first use, idle costs nothing)."""
    global _DECOMPRESS_POOL
    pool = _DECOMPRESS_POOL
    if pool is None:
        with _DECOMPRESS_POOL_LOCK:
            pool = _DECOMPRESS_POOL
            if pool is None:
                from concurrent.futures import ThreadPoolExecutor

                pool = ThreadPoolExecutor(
                    max_workers=_decompress_workers(), thread_name_prefix=_DECOMPRESS_THREAD_PREFIX
                )
                _DECOMPRESS_POOL = pool
    return pool


def _reset_decompress_pool() -> None:
    """Forget the pool (a forked child must not submit to the parent's threads)."""
    global _DECOMPRESS_POOL, _DECOMPRESS_POOL_LOCK
    _DECOMPRESS_POOL = None
    _DECOMPRESS_POOL_LOCK = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_decompress_pool)


def _can_decompress_in_parallel(codec: Any) -> bool:
    # A pool task that waited on the pool would deadlock once every worker
    # did the same, so work submitted from a worker thread runs inline.
    return (
        codec is not None
        and _decompress_workers() >= 2
        and not threading.current_thread().name.startswith(_DECOMPRESS_THREAD_PREFIX)
    )


def _decompress_row(row: tuple[Any, ...], codec: Any) -> tuple[Any, ...] | None:
    """``(*key, buffer)`` for one frame-tier row, or None when no codec reads it."""
    blob = row[-1]
    try:
        if blob[:4] == _NARROW_ROW_MAGIC:
            # Olympia H1: the widening runs here, in the decompression worker,
            # once per row (numpy's casts and adds release the GIL).
            return (*row[:-1], _expand_narrow_row(blob, codec))
        size = _lz4_frame_content_size(blob) if codec is not None else -1
        if size >= 0:
            # pyarrow's decoder is ~2x python-lz4's even serially
            # (0.9 vs 1.9 ms on a 1.2 MB driver row) and copies nothing.
            return (
                *row[:-1],
                codec.decompress(blob, decompressed_size=size, memory_pool=_PA_LZ4_POOL[0]),
            )
        return (*row[:-1], _decompress_frame_blob(blob))
    except (
        *_ZSTD_ERRORS,
        OSError,
        OverflowError,
        RuntimeError,
        TypeError,
        ValueError,
        _arrow_error(),
    ):
        return None


def _decompress_frame_rows(
    rows: list[tuple[Any, ...]],
    workers: int | None = None,
    min_parallel: int = _PARALLEL_DECOMPRESS_MIN_BLOBS,
) -> Iterator[list[tuple[Any, ...]]]:
    """Yield ``rows`` with the trailing blob decompressed, in completion order chunks.

    Each yielded chunk is a list of ``(*key, buffer)`` tuples; ``buffer`` is
    writable (a ``bytearray`` or a mutable pyarrow buffer) for lz4 rows.
    Rows a codec cannot read are dropped (the caller logs the miss).
    """
    n_rows = len(rows)
    if not n_rows:
        # A tier miss (the polars legacy table on a warm session) must not
        # import pyarrow for the codec (~110 ms).
        return
    codec = _pa_lz4_codec()
    if workers is None:
        workers = _decompress_workers()

    def _decompress_chunk(part: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
        out: list[tuple[Any, ...]] = []
        for row in part:
            decoded = _decompress_row(row, codec)
            if decoded is not None:
                out.append(decoded)
        return out

    if workers < 2 or n_rows < min_parallel or not _can_decompress_in_parallel(codec):
        yield _decompress_chunk(rows)
        return

    from concurrent.futures import as_completed

    if sum(len(row[-1]) for row in rows) >= n_rows * _PER_ROW_TASK_MIN_BYTES:
        chunk_size = 1
    else:
        chunk_size = max(8, -(-n_rows // (workers * 2)))
    parts = [rows[i : i + chunk_size] for i in range(0, n_rows, chunk_size)]
    pool = _decompress_pool()
    futures = [pool.submit(_decompress_chunk, part) for part in parts]
    for future in as_completed(futures):
        yield future.result()


def _submit_frame_rows(rows: Iterable[tuple[Any, ...]], *, parallel: bool = True) -> list[Any]:
    """Start decompressing ``rows`` as they are produced (typically a cursor).

    Returns the pending futures, or the decompressed rows themselves when
    the work had to run inline; :func:`_completed_frame_rows` consumes
    either. Iterating a cursor here keeps SQLite's blob assembly for the
    next row concurrent with the decompression of the rows already read.
    ``parallel=False`` decodes inline: a single row gains nothing from a
    worker and waits for its wake-up (milliseconds on a loaded box).
    """
    codec = _pa_lz4_codec()
    if not parallel or not _can_decompress_in_parallel(codec):
        return [row for row in map(_decompress_row, rows, repeat(codec)) if row is not None]
    pool = _decompress_pool()
    return [pool.submit(_decompress_row, row, codec) for row in rows]


def _completed_frame_rows(pending: list[Any]) -> Iterator[tuple[Any, ...]]:
    """Yield the decompressed rows of :func:`_submit_frame_rows` as they complete."""
    if not pending:
        return
    if not hasattr(pending[0], "result"):
        yield from pending
        return
    from concurrent.futures import as_completed

    for future in as_completed(pending):
        row = future.result()
        if row is not None:
            yield row


def _completed_frame_rows_tracked(pending: list[Any]) -> Iterator[tuple[tuple[Any, ...], bool]]:
    """Like :func:`_completed_frame_rows`, with whether the pool is still busy on the rest.

    ``busy`` is True while at least one other row of the batch is still
    decompressing: the caller would block on it anyway, so main-thread work
    it would otherwise defer (Delphi D5: the decode of an arrived row) is
    free then. The check walks the batch's futures once per row, so this is
    for the per-driver rows (a few dozen per session), not the per-lap ones.
    """
    if not pending:
        return
    if not hasattr(pending[0], "result"):
        for row in pending:
            yield row, False
        return
    from concurrent.futures import as_completed

    outstanding = len(pending)
    for future in as_completed(pending):
        outstanding -= 1
        row = future.result()
        if row is not None:
            yield row, outstanding > 0 and not all(f.done() for f in pending)


# Delphi D9: the driver rows of a race (20 x ~3.5 MB lz4) took ~57 ms to
# read through one cursor on the caller's thread. The SQLite page walk is
# a minor part of it: each row lands in a fresh ``bytes`` (plus SQLite's
# own record buffer) that glibc's main arena maps and trims anew for every
# row, so the copies pay a zero-fill page fault per 4 KB, the ``bytes`` one
# under the GIL (22 700 minor faults, 44 ms of system time for 70 MB). The
# rows are read instead by the decompression workers, one row per task, on
# read-only connections of their own: ``Connection.blobopen`` copies the
# record straight into the ``bytes`` with the GIL released (no record
# buffer), the worker's arena reuses the buffer of its previous row, and
# the lz4 work of a row starts the moment its read ends. A few readers
# saturate the memory system; more only add faults and TLB shootdowns
# (fresh process, 20 race rows, raw read: 1 reader 25 ms, 2 readers 20 ms,
# 4 readers 17 ms, 8 readers 37 ms; the whole read + lz4 + decode of the
# rows 1 reader 67 ms, 2 readers 70-84 ms, 4 readers 54 ms). At most
# ``_decompress_workers()`` connections are opened.
_FRAME_READER_CONNECTIONS = 4
# A row the reader's snapshot does not hold as the main connection saw it
# (written in this process and not committed, or replaced between the
# index query and the read) is read on the main connection under the
# cache lock.
_FRAME_ROW_READ_ERRORS: tuple[type[BaseException], ...] = (sqlite3.Error, TypeError, ValueError)


def _reader_frame_blob(
    conn: sqlite3.Connection,
    table: str,
    session_key: tuple[Any, ...],
    driver: str,
    rowid: int,
    nbytes: int,
) -> Any:
    """The ``frame`` of ``driver``'s row as ``conn``'s snapshot holds it, or None.

    One read transaction covers the lookup and the blob read, so the row
    opened is the one the snapshot maps to the key. None when the snapshot
    disagrees with the main connection's index query (another rowid, or a
    frame of another length): a write to that row is pending or landed in
    between, and the caller reads the main connection's version instead.
    """
    conn.execute("BEGIN")
    try:
        row = conn.execute(
            f"SELECT rowid, length(frame) FROM {table} WHERE year = ? AND gp = ? "
            "AND session = ? AND driver = ?",
            (*session_key, driver),
        ).fetchone()
        if row is None or row[0] != rowid or row[1] != nbytes:
            return None
        handle = conn.blobopen(table, "frame", rowid, readonly=True)
        try:
            return handle.read()
        finally:
            handle.close()
    finally:
        conn.execute("COMMIT")


def _read_frame_row(
    cache: Cache,
    table: str,
    session_key: tuple[Any, ...],
    driver: str,
    rowid: int,
    nbytes: int,
    codec: Any,
) -> tuple[Any, ...] | None:
    """``(driver, buffer)`` for ``driver``'s row of ``table``, read and decompressed here.

    Runs in a decompression worker: the blob is read on one of the cache's
    reader connections (see :data:`_FRAME_READER_CONNECTIONS`) and falls
    back to the main connection when the reader cannot see the row as the
    main connection's index query (``rowid``, ``nbytes``) described it.
    """
    blob: Any = None
    with cache._reader_slots:
        conn = cache._open_reader()
        if conn is not None:
            try:
                blob = _reader_frame_blob(conn, table, session_key, driver, rowid, nbytes)
            except _FRAME_ROW_READ_ERRORS:
                blob = None
            finally:
                cache._release_reader(conn)
    if blob is None:
        blob = cache._read_frame_blob_locked(table, session_key, driver)
        if blob is None:
            return None
    return _decompress_row((driver, blob), codec)


def _submit_frame_row_reads(
    cache: Cache,
    table: str,
    session_key: tuple[Any, ...],
    rows: Iterable[tuple[Any, ...]],
) -> list[Any] | None:
    """Start reading and decompressing ``rows`` (``(driver, rowid, nbytes)``) in the pool.

    ``session_key`` is ``(year, gp, session)``. Returns the pending futures
    for :func:`_completed_frame_rows`, or None when the parallel path is
    unavailable (no codec, one worker, called from a pool worker): the
    caller then reads the rows itself.
    """
    codec = _pa_lz4_codec()
    if not _can_decompress_in_parallel(codec):
        return None
    pool = _decompress_pool()
    return [
        pool.submit(_read_frame_row, cache, table, session_key, driver, rowid, nbytes, codec)
        for driver, rowid, nbytes in rows
    ]


# Elis E5: the first two lazy rows a script touches after a warm ``load()``
# are read on their own; the rows of every other driver of the session are
# then read ahead in the pool, so the next drivers find their row read (or
# in flight) instead of the second driver paying the 19-row batch (D5). A
# queued read is cancelled at interpreter exit and when the cache closes, so
# the exit never waits for the rows nobody touched.
class _PrefetchedRow:
    """A driver row submitted to the decompression pool ahead of its first lap."""

    __slots__ = ("args", "future", "pid")

    def __init__(self, future: Any, args: tuple[Any, ...]) -> None:
        self.future = future
        self.args = args
        self.pid = os.getpid()

    def take(self) -> tuple[Any, ...] | None:
        """The ``(driver, buffer)`` row, or None when it cannot be read.

        A read no worker has started yet runs here instead (the caller would
        otherwise wait behind the reads queued before it); one already running
        is waited for. In a forked child the read runs here too: the lanes
        stayed in the parent, so a read running at the fork never completes
        (and the future's lock may have been held), so the future is left alone.
        """
        from concurrent.futures import CancelledError

        if self.pid != os.getpid():
            return _read_frame_row(*self.args)
        future = self.future
        if future.cancel():
            return _read_frame_row(*self.args)
        try:
            return future.result()
        except CancelledError:  # cancelled by close() or exit before it started
            return _read_frame_row(*self.args)

    def cancel(self) -> None:
        """Drop the read if no worker has started it."""
        self.future.cancel()


# The reads ahead run in this many pool tasks, each reading its share of
# the rows one after the other. The cost of a row is mostly the page faults
# of its fresh 6 MB output buffer, and faulting threads of one process
# contend with each other and with the main thread's own allocations: one
# task per row (8 at once) took 20-47 ms per row and slowed the lap builds
# beside them by ~2 ms per driver, while a lap loop only needs a row every
# ~3 ms (a row is ~5 ms alone: read ~1, lz4 ~3, widening ~1).
_PREFETCH_LANES = 2


def _prefetch_lane(handles: Any) -> None:
    """Pool task: read the rows of ``handles`` (a shared deque) in order until none is left.

    A row whose future was cancelled (by :meth:`_PrefetchedRow.take`, which
    then reads it on the caller's thread, by ``close()`` or at exit) is
    skipped.
    """
    while True:
        try:
            handle = handles.popleft()
        except IndexError:
            return
        future = handle.future
        if not future.set_running_or_notify_cancel():
            continue
        try:
            future.set_result(_read_frame_row(*handle.args))
        except BaseException as e:
            future.set_exception(e)


_PREFETCHING_CACHES: Any = None
_PREFETCH_EXIT_HOOK_REGISTERED = False


def _cancel_all_frame_prefetches() -> None:
    """Cancel every queued prefetch read (runs before the pool joins its workers at exit)."""
    caches = _PREFETCHING_CACHES
    if caches is None:
        return
    for cache in list(caches):
        cache._cancel_prefetches()


def _track_prefetching_cache(cache: Cache) -> None:
    """Remember ``cache`` for the exit hook, registering the hook once.

    ``concurrent.futures`` joins the pool's workers from a ``threading``
    exit hook, and a worker drains the whole queue before it exits, so the
    queued prefetch reads would delay the exit of a script that touched one
    driver. Hooks run in reverse registration order and this one is
    registered after the pool's (the pool exists by now), so it cancels the
    queued reads first; only the reads in flight (at most a few rows) finish.
    """
    global _PREFETCHING_CACHES, _PREFETCH_EXIT_HOOK_REGISTERED
    if _PREFETCHING_CACHES is None:
        import weakref

        _PREFETCHING_CACHES = weakref.WeakSet()
    _PREFETCHING_CACHES.add(cache)
    if not _PREFETCH_EXIT_HOOK_REGISTERED:
        register = getattr(threading, "_register_atexit", None)
        if register is None:  # pragma: no cover - CPython has it since 3.9
            atexit.register(_cancel_all_frame_prefetches)
        else:
            try:
                register(_cancel_all_frame_prefetches)
            except RuntimeError:  # interpreter already shutting down
                return
        _PREFETCH_EXIT_HOOK_REGISTERED = True


# Pergamon Q15: a warm load whose frame tiers are empty (pre-frame-tier
# caches, an interrupted background frame write, invalidated frame tables,
# a frame schema bump) reads the payload tier: 1452 rows of zstd JSON on the
# Monaco set, 130 ms of zstd and 370 ms of native parse serially. Both
# release the GIL, so worker threads decode chunks while the caller
# consumes finished ones. Without ``tif1-native`` the workers only
# decompress and the caller parses with orjson (which holds the GIL).
_PARALLEL_PAYLOAD_MIN_ROWS = 64
# Olympia H6: with the native parse in the workers a row is ~0.5 ms of
# GIL-free work on full-size laps (2025 Bahrain), so a driver's ~57 laps
# (``Laps.telemetry`` on a payload-tier load) already pays for the pool.
_PARALLEL_NATIVE_PAYLOAD_MIN_ROWS = 16
_PARALLEL_PAYLOAD_MAX_WORKERS = 6
_PARALLEL_PAYLOAD_CHUNKS_PER_WORKER = 4


def _usable_cpu_count() -> int:
    """CPUs this process may run on (affinity / cgroup aware where possible)."""
    if not THREADS_AVAILABLE:
        return 1
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):  # pragma: no cover - non-Linux
        return os.cpu_count() or 1


def _decode_payload_rows(
    rows: list[tuple[Any, Any, Any]],
    workers: int | None = None,
    min_parallel: int | None = None,
) -> Iterator[list[tuple[Any, Any, Any, Any]]]:
    """Yield payload-tier ``(driver, lap, data)`` rows as ``(driver, lap, raw, parsed)`` chunks.

    ``raw`` is the decompressed JSON blob, ``parsed`` the decoded payload.
    Chunks come in completion order. A row that fails to decompress or
    parse raises ``ValueError`` from the consuming iteration, like the
    serial reader. ``min_parallel`` defaults to the native or orjson
    threshold.
    """
    n_rows = len(rows)
    if min_parallel is None:
        min_parallel = (
            _PARALLEL_NATIVE_PAYLOAD_MIN_ROWS
            if NATIVE_TELEMETRY_DECODER_AVAILABLE
            else _PARALLEL_PAYLOAD_MIN_ROWS
        )
    if workers is None:
        workers = min(_PARALLEL_PAYLOAD_MAX_WORKERS, _usable_cpu_count())
    if workers < 2 or n_rows < min_parallel:
        yield [
            (driver, lap, raw, decode_telemetry_payload(raw))
            for driver, lap, data in rows
            for raw in (_decode_sqlite_value(data),)
        ]
        return

    parse_in_worker = NATIVE_TELEMETRY_DECODER_AVAILABLE
    if parse_in_worker:
        # The first native decode imports numpy: do it on this thread, not in
        # a pool worker while the others wait for the import lock.
        from .core_utils.json_utils import _native_decode_args

        _native_decode_args()

    def _decode_chunk(part: list[tuple[Any, Any, Any]]) -> list[tuple[Any, Any, Any, Any]]:
        out: list[tuple[Any, Any, Any, Any]] = []
        for driver, lap, data in part:
            raw = _decode_sqlite_value(data)
            out.append(
                (driver, lap, raw, decode_telemetry_payload(raw) if parse_in_worker else None)
            )
        return out

    from concurrent.futures import ThreadPoolExecutor, as_completed

    chunk_size = max(8, -(-n_rows // (workers * _PARALLEL_PAYLOAD_CHUNKS_PER_WORKER)))
    parts = [rows[i : i + chunk_size] for i in range(0, n_rows, chunk_size)]
    with ThreadPoolExecutor(max_workers=min(workers, len(parts))) as pool:
        futures = [pool.submit(_decode_chunk, part) for part in parts]
        try:
            for future in as_completed(futures):
                chunk = future.result()
                if not parse_in_worker:
                    chunk = [
                        (d, lap, raw, decode_telemetry_payload(raw)) for d, lap, raw, _ in chunk
                    ]
                yield chunk
        finally:
            for future in futures:
                future.cancel()


# Paros P3: a cold wave that read ``tel.v3`` files stores each file's body as
# downloaded (one row per file, ~90 KB) instead of its laps as JSON rows
# (~60 KB each after zstd: 68 MB and ~0.6 s of a race's wave). The table is a
# second source of the payload tier: a lap without a ``telemetry_cache`` row
# is decoded from the file that holds it. Releases before this tier ignore
# the table (their readers see a payload miss and fetch the lap).
_TELEMETRY_FILES_TABLE = "telemetry_files"
# Stored bodies decoded in threads from this many (the native decoder releases the GIL).
_PARALLEL_FILE_MIN_ROWS = 4


def _decode_telemetry_file(body: Any) -> dict[int, dict[str, Any]] | None:
    """The laps of a stored columnar file body; None when the row is damaged (a cache miss)."""
    from .core_utils.columnar_telemetry import decode_driver_file

    try:
        return decode_driver_file(body)
    except (TypeError, ValueError) as e:  # ColumnarFormatError is a ValueError
        logger.debug("Stored telemetry file unreadable: %s", e)
        return None


def _decode_file_rows(rows: list[tuple[Any, ...]]) -> Iterator[tuple[Any, Any, Any]]:
    """Yield ``(driver, first_lap, laps)`` of stored file rows ``(driver, first_lap, body)``."""
    workers = min(_PARALLEL_PAYLOAD_MAX_WORKERS, _usable_cpu_count(), len(rows))
    if workers < 2 or len(rows) < _PARALLEL_FILE_MIN_ROWS or not THREADS_AVAILABLE:
        for driver, first_lap, body in rows:
            yield driver, first_lap, _decode_telemetry_file(body)
        return
    from concurrent.futures import ThreadPoolExecutor

    # The decoder's first use imports numpy: on this thread, not in the workers.
    importlib.import_module("tif1.core_utils.columnar_telemetry")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_decode_telemetry_file, row[2]) for row in rows]
        try:
            for (driver, first_lap, _), future in zip(rows, futures, strict=True):
                yield driver, first_lap, future.result()
        finally:
            for future in futures:
                future.cancel()


# Parsed-object front tiers: bounded small because parsed payloads are far
# larger than blobs. Repeat hits skip orjson entirely (see RESULTS.md H4).
_PARSED_CACHE_MAX_ITEMS = 128
_PARSED_TELEMETRY_CACHE_MAX_ITEMS = 256

# Materialized-frame tables per backend: pandas frames live in
# ``telemetry_frames`` (pre-existing), polars frames in ``telemetry_frames_pl``
# so both backends can keep a warm frame tier without PK collisions and
# without migrating existing caches.
_FRAME_TABLES: dict[str, str] = {"pandas": "telemetry_frames", "polars": "telemetry_frames_pl"}
# Thebes TH8: polars frames are materialized per driver as one Arrow IPC
# blob (lz4 inside the IPC stream, decoded multi-threaded by polars) with
# the lap boundaries alongside; a lap is a zero-copy slice of the driver
# frame. The per-frame ``telemetry_frames_pl`` table stays readable (rows
# from earlier releases, and drivers whose laps do not share one schema).
_POLARS_IPC_TABLE = "telemetry_frames_pl_ipc"
# Pergamon P3: pandas frames are materialized per driver as one typed-columnar
# blob (``frame_codec.encode_driver_frames``): a session reads ~22 rows
# instead of ~1450, and every lap frame is a view into its driver's arrays.
# The per-frame ``telemetry_frames`` table stays readable (rows written by
# earlier releases, frames whose blocks the codec does not know); a session
# served from it is re-materialized into driver rows in the background.
# Olympia H1: rows are written narrowed (``frame_narrow``: small-integer
# clocks, channels and codes, widened once per row after decompression);
# plain lz4 driver rows from earlier releases read unchanged.
_PANDAS_DRIVER_TABLE = "telemetry_frames_drv"
_ALL_FRAME_TABLES: tuple[str, ...] = (
    *_FRAME_TABLES.values(),
    _POLARS_IPC_TABLE,
    _PANDAS_DRIVER_TABLE,
)

_ARROW_ERROR: type[Exception] | None = None


def _arrow_error() -> type[Exception]:
    """``pyarrow.ArrowException``, resolved on first use (only when an error is matched).

    A module-level ``from pyarrow import ...`` cost ~160 ms (pyarrow + numpy) on
    every ``import tif1.cache``, including processes that never read a frame
    (``tif1 cache-info``, schedule lookups).
    """
    global _ARROW_ERROR
    if _ARROW_ERROR is None:
        try:  # pragma: no cover - pyarrow is a declared dependency
            from pyarrow import ArrowException

            _ARROW_ERROR = ArrowException
        except ImportError:  # pragma: no cover
            _ARROW_ERROR = ValueError
    return _ARROW_ERROR


def _ipc_reader_prefers_arrow() -> bool:
    """Whether the polars tier reads its IPC rows with pyarrow (resident) or polars' reader.

    pyarrow's reader is the faster one in-process (zero-copy over the blob),
    polars' saves the pyarrow import on a process that has not loaded it
    (see ``Cache._get_polars_ipc_frames``). Tests monkeypatch this to pin a
    reader (a ``None`` entry, the "import blocked" marker, is not resident).
    """
    return sys.modules.get("pyarrow") is not None


# An Arrow IPC file is this 8-byte magic (``ARROW1`` and two padding bytes),
# the stream messages (schema, dictionaries, record batches, end-of-stream
# marker), the footer and ``ARROW1``; the bytes after the magic are a valid
# IPC stream that a stream reader consumes up to the end-of-stream marker.
_IPC_FILE_MAGIC = b"ARROW1"
_IPC_FILE_HEADER_BYTES = 8
_IPC_STREAM_READER: Any = None


def _ipc_stream_reader() -> Any:
    """polars' eager IPC stream reader (``PyDataFrame.read_ipc_stream``), ``False`` if absent."""
    global _IPC_STREAM_READER
    if _IPC_STREAM_READER is None:
        try:
            from polars._plr import PyDataFrame

            _IPC_STREAM_READER = PyDataFrame.read_ipc_stream
        except (ImportError, AttributeError):  # pragma: no cover - other polars builds
            _IPC_STREAM_READER = False
    return _IPC_STREAM_READER


def _polars_ipc_stream_frame(body: bytes) -> Any:
    """polars DataFrame from an IPC row's bytes past the file magic, or None.

    None when this polars has no eager stream reader, it rejects the bytes or
    finds no rows (a stream cut at a message boundary ends there without an
    error); the caller then hands the whole row to ``pl.read_ipc``.
    """
    import polars as pl
    from polars.exceptions import PolarsError

    reader = _ipc_stream_reader()
    if not reader:
        return None
    try:
        pydf = reader(body, None, None, None, None, False)
    except (TypeError, PolarsError):  # a changed private signature, another layout
        return None
    frame = pl.DataFrame._from_pydf(pydf)
    return frame if frame.height else None


def _read_polars_ipc_row(blob: bytes) -> Any:
    """polars DataFrame from one IPC file row without pyarrow (Elis E6).

    ``pl.read_ipc`` in polars 2 is ``scan_ipc(...).collect()`` (one query
    plan per row, the first of a process ~7 ms) and copies every buffer: a
    4 MB race row took 16 ms (31 ms the first of a process). The eager
    stream reader of the extension reads the same bytes past the file magic
    into the same frame (dtypes, categories, one chunk per column) in ~9 ms
    (15 the first). The tier's rows (:func:`_write_polars_ipc`, pyarrow's
    file writer before) hold that stream; anything the
    stream reader rejects (another writer's layout: polars' own file writer
    lays its messages out differently; a corrupt row), anything that is not
    an IPC file, and a polars build without that reader go through
    ``pl.read_ipc``, which decides.
    """
    import polars as pl

    if blob[: len(_IPC_FILE_MAGIC)] == _IPC_FILE_MAGIC:
        frame = _polars_ipc_stream_frame(blob[_IPC_FILE_HEADER_BYTES:])
        if frame is not None:
            return frame
    return pl.read_ipc(blob)


def _reader_polars_row(
    conn: sqlite3.Connection,
    session_key: tuple[Any, ...],
    driver: str,
    rowid: int,
    nbytes: int,
) -> tuple[Any, bytes, bytes] | None:
    """``(laps, file header, IPC stream)`` of ``driver``'s IPC row in ``conn``'s snapshot.

    The polars twin of :func:`_reader_frame_blob`: the lap spans and the blob
    come from one read transaction, and None means the snapshot disagrees with
    the main connection's index query. The blob is read in two parts so the
    stream reader gets the bytes past the file magic without copying the row.
    """
    conn.execute("BEGIN")
    try:
        row = conn.execute(
            f"SELECT rowid, length(frame), laps FROM {_POLARS_IPC_TABLE} WHERE year = ? "
            "AND gp = ? AND session = ? AND driver = ?",
            (*session_key, driver),
        ).fetchone()
        if row is None or row[0] != rowid or row[1] != nbytes:
            return None
        handle = conn.blobopen(_POLARS_IPC_TABLE, "frame", rowid, readonly=True)
        try:
            return row[2], handle.read(_IPC_FILE_HEADER_BYTES), handle.read()
        finally:
            handle.close()
    finally:
        conn.execute("COMMIT")


def _read_polars_tier_row(
    cache: Cache, session_key: tuple[Any, ...], row: tuple[Any, ...]
) -> tuple[Any, ...]:
    """``(driver, lap spans, frame, height, error)`` for one ``(driver, rowid, nbytes)``.

    Runs in a worker of the pooled polars tier read (Mycenae M11): the row is
    read on one of the cache's reader connections, or on the main connection
    when the reader cannot see it as the index query described it.
    """
    import polars as pl
    from polars.exceptions import PolarsError

    driver, rowid, nbytes = row
    parts: Any = None
    with cache._reader_slots:
        conn = cache._open_reader()
        if conn is not None:
            try:
                parts = _reader_polars_row(conn, session_key, driver, rowid, nbytes)
            except _FRAME_ROW_READ_ERRORS:
                parts = None
            finally:
                cache._release_reader(conn)
    try:
        if parts is None:
            laps_json, blob = cache._read_polars_row_locked(session_key, driver)
            frame = _read_polars_ipc_row(bytes(blob))
        else:
            laps_json, header, body = parts
            frame = None
            if header[: len(_IPC_FILE_MAGIC)] == _IPC_FILE_MAGIC:
                frame = _polars_ipc_stream_frame(body)
            if frame is None:
                frame = pl.read_ipc(header + body)
        return driver, json_loads(laps_json), frame, frame.height, None
    except (TypeError, ValueError, OSError, RuntimeError, sqlite3.Error, PolarsError) as e:
        return driver, None, None, 0, e


def _cut_polars_laps(row: tuple[Any, ...], wanted: dict[str, set[int]]) -> tuple[Any, ...]:
    """A read tier row with its lap spans replaced by the frames of its ``wanted`` laps.

    ``row`` is ``(driver, lap spans, frame, height, error)``; the laps are
    ``{(driver, lap): zero-copy slice}``. Spans that do not cover the frame
    turn into the row's error.
    """
    from polars.exceptions import PolarsError

    driver, lap_spans, frame, height, error = row
    if error is not None:
        return row
    laps: dict[tuple[str, int], Any] = {}
    offset = 0
    try:
        for raw_lap, raw_rows in lap_spans:
            lap, n_rows = int(raw_lap), int(raw_rows)
            if lap in wanted[driver]:
                laps[(driver, lap)] = frame.slice(offset, n_rows)
            offset += n_rows
        if offset != height:
            raise ValueError("lap spans do not cover the driver frame")
    except (PolarsError, TypeError, ValueError, OSError) as e:
        return driver, None, None, 0, e
    return driver, laps, frame, height, None


class PolarsRowSource:
    """A polars driver's whole tier row, held by the session memo for its laps (Nemea FL2).

    ``spans`` are the stored ``(lap, rows)`` pairs in row order and ``whole``
    the frame they cover. :meth:`frame` cuts one lap without a copy; a caller
    that wants every lap joined reads ``whole`` and needs no lap frames.
    """

    __slots__ = ("_offsets", "driver", "laps", "spans", "whole")

    def __init__(self, driver: str, spans: list[tuple[int, int]], whole: Any) -> None:
        self.driver = driver
        self.spans = spans
        self.whole = whole
        self.laps = [lap for lap, _ in spans]
        self._offsets: dict[int, tuple[int, int]] = {}
        offset = 0
        for lap, rows in spans:
            self._offsets[lap] = (offset, rows)
            offset += rows
        if offset != whole.height or len(self._offsets) != len(spans):
            raise ValueError("lap spans do not cover the driver frame")

    def frame(self, lap: int) -> Any:
        """The frame of ``lap`` (``KeyError`` when the row does not hold it)."""
        offset, rows = self._offsets[lap]
        return self.whole.slice(offset, rows)


_IPC_CONTINUATION = 0xFFFFFFFF
_IPC_SCHEMA, _IPC_DICTIONARY, _IPC_RECORD_BATCH = 1, 2, 3  # flatbuffer ``MessageHeader`` tags
# LZ4 frame headers (64 KB linked blocks, no content size): polars' encoder adds
# a checksum per block and one for the content, pyarrow's adds none.
_LZ4_CHECKSUM_HEADER = b"\x04\x22\x4d\x18\x54\x40"
_LZ4_PLAIN_HEADER = b"\x04\x22\x4d\x18\x40\x40\xc0"


def _fb_field(data: Any, table: int, index: int) -> int:
    """Position of field ``index`` of the flatbuffer table at ``table`` (0: absent)."""
    vtable = table - struct.unpack_from("<i", data, table)[0]
    slot = 4 + 2 * index
    if slot >= struct.unpack_from("<H", data, vtable)[0]:
        return 0
    offset = struct.unpack_from("<H", data, vtable + slot)[0]
    return table + offset if offset else 0


def _fb_target(data: Any, field: int) -> int:
    """Position the flatbuffer offset stored at ``field`` points to."""
    return field + struct.unpack_from("<I", data, field)[0]


def _lz4_without_checksums(buffer: bytes) -> bytes:
    """An IPC body buffer (length prefix, LZ4 frame) without the frame's optional checksums.

    Verifying them costs a warm read ~3 ms per driver row (6 -> 9 ms), for a
    row SQLite hands back as it was stored. A frame with another header is
    returned as it is.
    """
    if buffer[8:14] != _LZ4_CHECKSUM_HEADER:
        return buffer
    view = memoryview(buffer)
    parts: list[Any] = [view[:8], _LZ4_PLAIN_HEADER]
    pos = 15
    while size := struct.unpack_from("<I", buffer, pos)[0]:
        end = pos + 4 + (size & 0x7FFFFFFF)  # the high bit marks a stored block
        parts.append(view[pos:end])
        pos = end + 4
    if not 0 <= len(buffer) - pos - 8 < 64:  # end mark, content checksum, any padding
        raise ValueError("unexpected LZ4 frame in an Arrow IPC buffer")
    parts.append(bytes(4))
    return b"".join(parts)


def _plain_lz4_body(meta: bytearray, batch: int, body: bytes) -> bytes:
    """``body`` without LZ4 checksums; updates the buffer table of the RecordBatch in ``meta``."""
    vector = _fb_target(meta, _fb_field(meta, batch, 2))
    parts: list[bytes] = []
    at = 0
    for entry in range(vector + 4, vector + 4 + 16 * struct.unpack_from("<I", meta, vector)[0], 16):
        offset, length = struct.unpack_from("<qq", meta, entry)
        buffer = _lz4_without_checksums(body[offset : offset + length])
        struct.pack_into("<qq", meta, entry, at, len(buffer))
        padding = -len(buffer) % 64
        parts += (buffer, bytes(padding))
        at += len(buffer) + padding
    return b"".join(parts)


def _ipc_file_from_stream(stream: bytes) -> bytes:
    """An Arrow IPC file with the messages of an IPC stream polars wrote.

    A file is the magic, the stream's messages and a footer: the schema again
    plus one ``Block`` (offset, metadata length, body length) per dictionary
    and record batch. The footer is a flatbuffer whose offsets are relative,
    so the stream's own schema message is embedded as it is and the footer's
    schema field points at the ``Schema`` table inside it. The body buffers
    lose their LZ4 checksums (:func:`_lz4_without_checksums`).

    Raises:
        ValueError: The bytes are not a complete stream of the known messages.
    """
    blocks: dict[int, list[bytes]] = {_IPC_DICTIONARY: [], _IPC_RECORD_BATCH: []}
    parts: list[bytes] = [_IPC_FILE_MAGIC, b"\0\0"]
    schema = b""
    schema_table = version = pos = 0
    at = _IPC_FILE_HEADER_BYTES
    try:
        while True:
            marker, size = struct.unpack_from("<Ii", stream, pos)
            if marker != _IPC_CONTINUATION or size < 0:
                raise ValueError("not an Arrow IPC stream")
            if size == 0:  # the end-of-stream marker
                break
            meta = bytearray(stream[pos + 8 : pos + 8 + size])
            message = _fb_target(meta, 0)
            # Message fields: version, header type, header, body length.
            kind = meta[_fb_field(meta, message, 1)]
            header = _fb_target(meta, _fb_field(meta, message, 2))
            length_at = _fb_field(meta, message, 3)
            length = struct.unpack_from("<q", meta, length_at)[0] if length_at else 0
            body = stream[pos + 8 + size : pos + 8 + size + length]
            if len(meta) != size or len(body) != length:
                raise ValueError("truncated Arrow IPC stream")
            if kind == _IPC_SCHEMA and not schema:
                version_at = _fb_field(meta, message, 0)
                version = struct.unpack_from("<h", meta, version_at)[0] if version_at else 0
                schema, schema_table = bytes(meta), header
            elif kind in blocks and schema:
                if length:
                    if kind == _IPC_DICTIONARY:  # its data field is a RecordBatch
                        header = _fb_target(meta, _fb_field(meta, header, 1))
                    body = _plain_lz4_body(meta, header, body)
                    struct.pack_into("<q", meta, length_at, len(body))
                blocks[kind].append(struct.pack("<qi4xq", at, 8 + size, len(body)))
            else:
                raise ValueError("unexpected Arrow IPC message")
            parts += (stream[pos : pos + 8], bytes(meta), body)
            at += 8 + size + len(body)
            pos += 8 + size + length
    except (IndexError, struct.error) as e:
        raise ValueError(f"truncated Arrow IPC stream: {e}") from e
    if not schema or pos + 8 != len(stream):
        raise ValueError("incomplete Arrow IPC stream")
    dictionaries, batches = blocks[_IPC_DICTIONARY], blocks[_IPC_RECORD_BATCH]
    # Root offset (0), vtable (4), Footer table (16), the two Block vectors
    # (their 24-byte items 8-aligned), the schema message (8-aligned).
    batches_at = 44 + 24 * len(dictionaries)
    schema_at = batches_at + 4 + 24 * len(batches)
    footer = b"".join(
        (
            struct.pack("<I6H", 16, 12, 20, 16, 4, 8, 12),
            struct.pack("<iIII", 12, schema_at + schema_table - 20, 36 - 24, batches_at - 28),
            struct.pack("<h2xI", version, len(dictionaries)),
            *dictionaries,
            struct.pack("<4xI", len(batches)),
            *batches,
            schema,
        )
    )
    parts += (stream[pos:], footer, struct.pack("<i", len(footer)), _IPC_FILE_MAGIC)
    return b"".join(parts)


def _write_polars_ipc(frame: Any) -> bytes:
    """Arrow IPC file bytes (lz4 frames) for a polars DataFrame.

    Mycenae M12: polars' eager stream writer (``DataFrame.write_ipc_stream``,
    no query plan) plus the file footer (:func:`_ipc_file_from_stream`), so
    a process whose first telemetry comes from the network does not import
    pyarrow (and numpy) for the row it leaves behind. The bytes are an IPC
    file every reader of the tier takes, earlier releases included.
    pyarrow's writer stays the fallback for a stream laid out differently.
    """
    import polars as pl

    # Pergamon Q6: strings are stored as Arrow ``string_view`` (polars' own
    # String layout) so the read converts them zero-copy instead of
    # rebuilding views from ``large_string`` offsets (~5 ms per session).
    # Rows written with ``large_string`` read back to the same frame.
    level = pl.CompatLevel.newest()
    # Nemea CB3: polars locks the frame object for the whole write. The script
    # may read this same frame meanwhile (``pl.concat`` of one frame returns
    # it), and then both threads wait for ever. A clone shares only the data.
    frame = frame.clone()
    try:
        stream = frame.write_ipc_stream(None, compression="lz4", compat_level=level)
        return _ipc_file_from_stream(stream.getvalue())
    except (TypeError, ValueError) as e:
        logger.debug("polars IPC stream not usable, writing with pyarrow: %s", e)
    return _write_polars_ipc_arrow(frame)


def _write_polars_ipc_arrow(frame: Any) -> bytes:
    """:func:`_write_polars_ipc` through pyarrow's file writer."""
    import polars as pl
    import pyarrow as pa
    import pyarrow.ipc as pa_ipc

    table = frame.to_arrow(compat_level=pl.CompatLevel.newest())
    sink = pa.BufferOutputStream()
    options = pa_ipc.IpcWriteOptions(compression="lz4")
    with pa_ipc.new_file(sink, table.schema, options=options) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _read_polars_ipc(blob: bytes) -> Any:
    """polars DataFrame from Arrow IPC file bytes written by :func:`_write_polars_ipc`."""
    import polars as pl
    import pyarrow as pa
    import pyarrow.ipc as pa_ipc

    table = pa_ipc.open_file(pa.BufferReader(blob), memory_pool=_pa_system_pool()).read_all()
    return pl.from_arrow(table, rechunk=True)


# Schema version of the materialized-frame tier, stored in SQLite's
# ``user_version``. Frame rows carry no per-row version, so when the stored
# version is older the frame tables are dropped once and rebuild from the
# payload tier (which is untouched). History:
#   1 — telemetry "None" sentinels re-typed (DistanceToDriverAhead float, not
#       str); frames written before that hold the stringified column.
#   2 — fastf1 parity (0.11.0): telemetry in fastf1's column order with
#       Source/Status, polars Duration/Datetime/Boolean channels; the laps
#       frame tables are dropped too.
#   3, 4 — 0.11.0 development steps (a 0.10 cache goes straight to 4):
#       polars laps flags (IsPersonalBest, FreshTyre, ...) Boolean with a
#       missing flag read as False, and all-null polars laps columns typed
#       (String/Int64/Float64) instead of Null, as on pandas.
#   5 — 0.11.0 development: pandas rows written while ``SessionTime`` and
#       ``Time`` shared one block stored only the first of the two columns.
_FRAME_TIER_SCHEMA_VERSION = 5

# SQLite maps at most this much of the file (its compile-time ceiling,
# SQLITE_MAX_MMAP_SIZE, caps a larger request anyway).
_SQLITE_MMAP_BYTES = 2**31 - 2**16

# Laps frame tier (Kroton KR-1/KR-10): one processed laps DataFrame per
# (year, gp, session) per backend, mirroring the telemetry frame tier's
# blob format.
_LAPS_FRAME_TABLES: dict[str, str] = {
    "pandas": "laps_frames",
    "polars": "laps_frames_pl",
}


def _encode_sqlite_value(blob: bytes) -> bytes | str:
    """Serialize a JSON blob for the SQLite tier (compress large payloads)."""
    if len(blob) >= _SQLITE_COMPRESS_MIN_BYTES:
        if _zstd_compress is not None:
            return _zstd_compress(blob)
        return zlib.compress(blob, _SQLITE_COMPRESS_LEVEL)
    return blob.decode("utf-8")


def _decode_sqlite_value(stored: Any) -> Any:
    """Invert :func:`_encode_sqlite_value`.

    ``bytes`` marks a compressed row (zstd frames start with a 4-byte magic;
    anything else is a legacy zlib row); ``str`` is plain legacy JSON. A
    corrupt compressed row raises ``ValueError`` so callers' existing error
    handling turns it into a cache miss.
    """
    if isinstance(stored, bytes):
        if (
            _zstd_decompress is not None
            and _zstd_decompress_mt is not None
            and len(stored) >= 4
            and stored[:4] == _ZSTD_MAGIC
        ):
            try:
                return _zstd_decompress_mt(stored)
            except _ZSTD_ERRORS as e:
                raise ValueError(f"Corrupt compressed cache entry: {e}") from e
        try:
            return zlib.decompress(stored)
        except zlib.error as e:
            raise ValueError(f"Corrupt compressed cache entry: {e}") from e
    return stored


# Sentinel returned by SessionMemo.get_fastest_lap_ref_if_current on a source-id miss.
FASTEST_LAP_REF_MISS: Any = object()

# JSON payload paths the session memo retains (plus any nested "DRIVER/..." path).
_MEMO_KNOWN_JSON_PATHS = frozenset(
    {
        "drivers.json",
        "rcm.json",
        "weather.json",
        "position.json",
        "car_data.json",
        "session_info.json",
        "session_laptimes.json",
    }
)


class LRUCache:
    """Thread-safe bounded LRU cache.

    The single LRU implementation backing both the :class:`Cache` in-memory
    tiers and the process-global backend lap caches.

    Reads support a lock-free fast path (``ordered=False``): ``OrderedDict.get``
    is atomic in CPython thanks to the GIL, so hot-path reads skip the lock
    entirely and LRU ordering is maintained through writes only.
    """

    def __init__(self, maxsize: int = MAX_CACHE_SIZE, *, lock: threading.Lock | None = None):
        """Initialize the cache.

        Args:
            maxsize: Maximum number of entries before oldest-first eviction.
            lock: Optional externally-owned lock (lets a container serialize its
                own operations against the same lock it exposes publicly).
        """
        self.cache: OrderedDict[Any, Any] = OrderedDict()
        self.maxsize = maxsize
        self.lock = lock if lock is not None else threading.Lock()

    def get(self, key: Any, *, ordered: bool = True) -> Any | None:
        """Get a value by key.

        Args:
            key: Cache key.
            ordered: When True (default), refresh the LRU position under the
                lock. When False, perform a lock-free read without touching
                LRU ordering (fast path for hot readers).
        """
        if not ordered:
            return self.cache.get(key)
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key]
            return None

    def set(self, key: Any, value: Any) -> None:
        """Store a value, evicting the oldest entry when over capacity."""
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = value
            if len(self.cache) > self.maxsize:
                self.cache.popitem(last=False)

    def clear(self) -> None:
        """Clear all cached items."""
        with self.lock:
            self.cache.clear()

    def pop(self, key: Any, default: Any = None) -> Any:
        """Remove key and return its value, or default when absent."""
        with self.lock:
            return self.cache.pop(key, default)

    def __contains__(self, key: Any) -> bool:
        return key in self.cache

    def __len__(self) -> int:
        return len(self.cache)

    def __iter__(self):
        """Lock-free key iteration.

        Concurrent mutation may raise ``RuntimeError``; callers that iterate
        without the lock must handle that (this matches the previous bare
        ``OrderedDict`` iteration semantics).
        """
        return iter(self.cache)


# Process-global backend lap caches (keyed by "{year}_{gp}_{session}_laps").
_global_lap_cache = LRUCache(maxsize=MAX_CACHE_SIZE)
_global_lap_cache_polars = LRUCache(maxsize=MAX_CACHE_SIZE)


def get_backend_lap_cache(lib: Literal["pandas", "polars"]) -> LRUCache:
    """Get the global lap cache instance for a specific DataFrame library."""
    return _global_lap_cache_polars if lib == "polars" else _global_lap_cache


def clear_lap_cache() -> None:
    """Clear both global backend lap caches (pandas and polars)."""
    _global_lap_cache.clear()
    _global_lap_cache_polars.clear()


class LazyDriverFrameSource:
    """A driver's pandas frame-tier row, read and decoded on the first lap access.

    Delphi D5: a warm ``Session.load()`` used to read and decode every
    driver's row (57 ms of SQLite plus the decode for a race) only to learn
    which laps the tier holds. The ``laps`` column of the row answers that
    without the blob; this stand-in carries the lap list and reads the row
    when a lap is first built. Reading has two halves: the SQLite fetch and
    lz4 decompress (GIL-free; :func:`hydrate_lazy_sources` batches them for
    many drivers through :meth:`Cache.get_telemetry_frame_rows`) and the
    decode into a :class:`~tif1.core_utils.frame_codec.DriverFrameSource`
    (~1.5 ms of main-thread work per race driver), which waits for the first
    lap of that driver, so a batch never decodes a driver nobody touches. A
    row that is gone or corrupt by then raises ``KeyError`` from
    :meth:`frame`. Elis E5: a row can also be read ahead in the pool
    (:meth:`prefetch`, started by the first driver a script touches); its
    first lap then takes the read's result.
    """

    __slots__ = (
        "_failed",
        "_frame_class",
        "_held_cache",
        "_key",
        "_lap_set",
        "_prefetched",
        "_raw",
        "_real",
        "driver",
        "laps",
    )

    def __init__(
        self,
        cache: Any,
        year: int,
        gp: str,
        session: str,
        driver: str,
        laps: list[int],
        frame_class: Any = None,
    ) -> None:
        self._held_cache = cache
        self._key = (year, gp, session)
        self._frame_class = frame_class
        self.driver = driver
        self.laps: list[int] = list(laps)
        self._lap_set = set(self.laps)
        self._raw: Any = None
        self._real: Any = None
        self._prefetched: _PrefetchedRow | None = None
        self._failed = False

    @property
    def _cache(self) -> Any:
        """The cache to read from: in a forked child its own, not the parent's."""
        held = self._held_cache
        if any(held is inherited for inherited in _inherited_caches):
            own = get_cache()
            if own.cache_dir == held.cache_dir:
                self._held_cache = held = own
        return held

    @property
    def hydrated(self) -> bool:
        """Whether the row has been read or is being read ahead (or was found corrupt)."""
        return (
            self._real is not None
            or self._raw is not None
            or self._prefetched is not None
            or self._failed
        )

    def hydrate(self, real: Any) -> None:
        """Adopt an already decoded row."""
        self._real = real
        self._raw = None

    def hydrate_raw(self, raw: Any) -> None:
        """Adopt the decompressed row; it is decoded when a lap is first built."""
        if self._real is None:
            self._raw = raw

    def prefetch(self, prefetched: _PrefetchedRow) -> None:
        """Take the read started ahead in the pool; its result is used at the first lap."""
        if self._real is None and self._raw is None:
            self._prefetched = prefetched

    def cancel_prefetch(self) -> None:
        """Drop a read ahead that no worker has started (the row is read on demand)."""
        prefetched = self._prefetched
        if prefetched is not None and (prefetched.pid != os.getpid() or prefetched.future.cancel()):
            self._prefetched = None

    def fetch(self) -> None:
        """Read (fetch and decompress) the row now; the decode waits for the first lap."""
        if self.hydrated:
            return
        raw = self._cache.get_telemetry_frame_rows(*self._key, [self.driver]).get(self.driver)
        if raw is None:
            self._failed = True
        else:
            self._raw = raw

    def __contains__(self, lap: object) -> bool:
        return lap in self._lap_set

    def _load(self) -> Any:
        real = self._real
        if real is not None:
            return real
        if self._failed:
            raise KeyError(self.driver)
        raw = self._raw
        if raw is None:
            prefetched, self._prefetched = self._prefetched, None
            if prefetched is not None and prefetched.pid == os.getpid():
                row = prefetched.take()
                raw = None if row is None else row[-1]
            else:
                rows = self._cache.get_telemetry_frame_rows(*self._key, [self.driver])
                raw = rows.get(self.driver)
            if raw is None:
                self._failed = True
                raise KeyError(self.driver)
        self._raw = None
        from .core_utils.frame_codec import DriverFrameSource

        try:
            with _suspend_gc(promote=True):
                real = DriverFrameSource(raw, self._frame_class)
        except (AttributeError, TypeError, ValueError) as e:
            logger.debug("Corrupt driver frame row skipped: %s: %s", self.driver, e)
            self._failed = True
            raise KeyError(self.driver) from e
        self._real = real
        return real

    @property
    def decodable(self) -> bool:
        """Whether the row is at hand (decoded, decompressed, read ahead): a gather beats a re-read."""
        return self._real is not None or self._raw is not None or self._prefetched is not None

    def merged(self, laps: list[int], *, drop_repeats: bool = False) -> Any | None:
        """The merged frame of ``laps`` from the held row (Delphi D8), copying its rows.

        The memo keeps the row's arrays intact (every lap frame of the driver
        is a view of them), so the gather never moves in place. ``KeyError``
        when the row cannot be read.
        """
        return self._load().merged(laps, drop_repeats=drop_repeats)

    def frame(self, lap: int) -> Any:
        """Build the frame of ``lap`` (``KeyError`` when the row cannot serve it)."""
        return self._load().frame(lap)

    def frames(self, wanted: set[int] | None = None) -> dict[int, Any]:
        return self._load().frames(wanted)


def hydrate_lazy_sources(
    sources: list[LazyDriverFrameSource], decode: LazyDriverFrameSource | None = None
) -> None:
    """Read (fetch and decompress) the rows of ``sources`` in one tier batch per session.

    The decode of each row waits for its first lap (see
    :class:`LazyDriverFrameSource`): a race's 20 rows fetch in ~55 ms of
    GIL-free SQLite with the pool decompressing under it, and only the
    drivers the script then touches pay the ~1.5 ms decode. ``decode`` names
    the source whose lap is being built right now: its row is decoded the
    moment it arrives, under the pool's remaining decompressions.
    """
    groups: dict[tuple[int, tuple[int, str, str]], list[LazyDriverFrameSource]] = {}
    for source in sources:
        if source.hydrated:
            continue
        key = (id(source._cache), source._key)
        groups.setdefault(key, []).append(source)
    for group in groups.values():
        first = group[0]
        by_driver = {source.driver: source for source in group}
        rows = first._cache.stream_telemetry_frame_rows(
            *first._key, list(by_driver), track_wait=True
        )
        if rows is None:
            continue
        for (driver, raw), pool_busy in rows:
            source = by_driver.get(driver)
            if source is None:
                continue
            source.hydrate_raw(raw)
            # The requested row is decoded now; any other row only while the
            # pool is still decompressing the rest (the wait is paid anyway).
            if source is decode or pool_busy:
                with contextlib.suppress(KeyError):
                    source._load()


class SessionMemo:
    """Per-session in-memory memo tier (one instance per ``tif1.core.Session``).

    Consolidates the session-scoped caches previously held as ~11 loose
    ``Session`` attributes behind one kind-based interface:

    - ``"json"``: path-keyed JSON payloads fetched during the session (only
      known payload paths or nested ``"DRIVER/..."`` paths are retained).
    - ``"telemetry_payload"``: ``(driver, lap)``-keyed raw telemetry payloads
      (non-empty dicts only).
    - ``"telemetry_df"``: ``(driver, lap)``-keyed materialized telemetry
      DataFrames.

    It also owns the fastest-lap-reference memo (tagged by laps/drivers source
    ids), the persistent-cache probe result (``has_session_data``), and
    per-driver telemetry failure tracking (counts, unavailable drivers, and
    suppressed-warning drivers).

    Not internally synchronized: the owning session's access patterns are
    effectively single-threaded per event loop.
    """

    def __init__(self) -> None:
        """Initialize empty memo state."""
        self._json_payloads: dict[str, dict[str, Any]] = {}
        self._telemetry_payloads: dict[tuple[str, int], dict[str, Any]] = {}
        self._telemetry_dfs: dict[tuple[str, int], Any] = {}
        # Pergamon Q1: ``(driver, lap)`` -> DriverFrameSource for frames a warm
        # load holds decoded but not yet built; a get() materializes the frame
        # (through ``frame_adopter`` when the owner set one) into
        # ``_telemetry_dfs`` and drops the pending entry.
        self._telemetry_sources: dict[tuple[str, int], Any] = {}
        # Delphi D8: driver -> its decoded row (the latest DriverFrameSource
        # added), kept after every lap frame of the driver is built so
        # ``Laps.telemetry`` gathers the merged frame from it instead of
        # reading, decompressing and decoding the row again.
        self._driver_sources: dict[str, Any] = {}
        # Delphi D5: drivers whose lazy row was read on its own (the first);
        # a second driver's lap reads every remaining lazy row in one batch.
        self._lazy_hydrated_drivers: set[str] = set()
        # Elis E5: whether the second driver started the reads ahead of the
        # remaining lazy rows (once per session; later rows batch as in D5).
        self._lazy_prefetch_started = False
        self._lazy_first_driver: str | None = None
        # Drivers that had one lap built on its own from the payload tier; their
        # next single lap decodes the whole driver row instead.
        self.single_lap_drivers: set[str] = set()
        # polars drivers whose tier row was asked once for all their loaded
        # laps; a lap that row did not hold is asked for on its own after.
        self.whole_row_drivers: set[str] = set()
        # Nemea FL2: polars drivers whose joined laps (all or some) were asked
        # for, in the order of the first request (``Session._polars_rows_to_read``).
        self.row_walk: list[str] = []
        self.frame_adopter: Callable[[Any, str], Any] | None = None
        # Nemea NM4: ``(driver, lap)`` -> the lap's ``(LapStartTime, LapStartDate)``
        # in ns; without it the adopter inserts the clock into a built lone lap.
        self.lap_clock: Callable[[str, int], tuple[int, int] | None] | None = None
        self.fastest_lap_ref: tuple[str, int] | None = None
        self.fastest_lap_ref_laps_source_id: int | None = None
        self.fastest_lap_ref_driver_source_id: int | None = None
        self.has_session_data: bool | None = None
        self._telemetry_failure_counts: dict[str, int] = {}
        self._telemetry_unavailable_drivers: set[str] = set()
        self._telemetry_failure_suppressed_drivers: set[str] = set()

    def _store(self, kind: SessionMemoKind) -> dict:
        if kind == "json":
            return self._json_payloads
        if kind == "telemetry_payload":
            return self._telemetry_payloads
        if kind == "telemetry_df":
            return self._telemetry_dfs
        raise ValueError(f"Unknown session memo kind: {kind!r}")

    def get(self, kind: SessionMemoKind, key: Any) -> Any | None:
        """Get a memoized value by kind and key (None when absent).

        A ``"telemetry_df"`` frame still held as a pending source is built
        on this first access and memoized like an eagerly built one.
        """
        if kind == "telemetry_df":
            frame = self._telemetry_dfs.get(key)
            if frame is None and self._telemetry_sources:
                return self._materialize_telemetry(key)
            return frame
        return self._store(kind).get(key)

    def contains(self, kind: SessionMemoKind, key: Any) -> bool:
        """Return True when kind/key is memoized (pending frames count)."""
        if kind == "telemetry_df" and key in self._telemetry_sources:
            return True
        return key in self._store(kind)

    def items(self, kind: SessionMemoKind):
        """Return the (key, value) items view for a kind."""
        if kind == "telemetry_df":
            self.materialize_telemetry()
        return self._store(kind).items()

    def kind_size(self, kind: SessionMemoKind) -> int:
        """Return the number of memoized entries for a kind (pending frames count)."""
        if kind == "telemetry_df":
            return len(self._telemetry_dfs) + len(self._telemetry_sources)
        return len(self._store(kind))

    def add_telemetry_source(self, driver: str, source: Any) -> list[tuple[str, int]]:
        """Hold ``source`` (a decoded driver blob) for every lap it stores.

        Laps already memoized as frames keep their frame. Returns the refs
        now served by the source. The source is also held per driver
        (:meth:`driver_source`) for the merged-frame build.
        """
        self._driver_sources[driver] = source
        frames = self._telemetry_dfs
        pending = self._telemetry_sources
        added: list[tuple[str, int]] = []
        for lap in source.laps:
            ref = (driver, lap)
            if ref not in frames:
                pending[ref] = source
                added.append(ref)
        return added

    def driver_source(self, driver: str) -> Any | None:
        """The decoded driver row held for ``driver`` (None when none was added).

        Held independently of the pending per-lap entries: a driver whose
        every lap frame was built keeps its source, so a merged frame of
        its laps is a gather over the held arrays.
        """
        return self._driver_sources.get(driver)

    def untouched_source(self, driver: str) -> Any | None:
        """:meth:`driver_source` while none of its laps was handed out as a frame."""
        source = self._driver_sources.get(driver)
        pending = self._telemetry_sources
        if source is None or any(pending.get((driver, lap)) is not source for lap in source.laps):
            return None
        return source

    def _materialize_telemetry(self, key: Any) -> Any | None:
        source = self._telemetry_sources.pop(key, None)
        if source is None:
            return None
        if isinstance(source, LazyDriverFrameSource) and not source.hydrated:
            frame = self._lone_lap_frame(source, key)
            if frame is not None:
                self._telemetry_dfs[key] = frame
                return frame
            self._hydrate_for(source)
        # Corinth C5: a loop over the laps builds one memoized frame per lap
        # (~50 containers each); the young collections those builds trigger
        # (~30 over a race, two of them gen-1 passes: 8-9 ms of the notebook's
        # iterlaps loop) free nothing. The build runs with GC paused and hands
        # its survivors to the oldest generation once the young generation has
        # crossed its threshold, as the batch build in materialize_telemetry.
        missing = False
        frame = None
        with _suspend_gc(promote=True):
            try:
                frame = source.frame(key[1])
            except KeyError:
                missing = True
            else:
                adopt = self.frame_adopter
                if adopt is not None:
                    adopted = adopt(frame, key[0])
                    if adopted is not None:
                        frame = adopted
        if missing:
            # Delphi D5: a lazy source whose row is gone or corrupt serves
            # nothing; its other laps are forgotten too and every one of them
            # takes the ordinary tier/payload path as a plain memo miss.
            self._drop_telemetry_source(source)
            return None
        self._telemetry_dfs[key] = frame
        return frame

    def _lone_lap_frame(self, source: LazyDriverFrameSource, key: tuple[str, int]) -> Any | None:
        """The first lap a script reads of a driver, built from its cached payload, or None.

        Nemea NM4: a loop over the drivers that reads one lap of each (their
        fastest) read, decompressed and decoded all 20 rows of a race
        (~170 ms, ~250 MB) for ~2 MB of laps; a lap's payload takes ~2 ms.
        None (the caller reads the row) for the driver's second lap, once any
        row of the session was read, and for the first lap the row stores:
        both are how a loop over the laps looks, which needs the rows. Also
        None when the payload is not cached or incomplete, or when its frame
        lacks the clock the stored frames have.
        """
        driver, lap = key
        if (
            self._lazy_hydrated_drivers
            or driver in self.single_lap_drivers
            or lap == min(source.laps)
        ):
            return None
        self.single_lap_drivers.add(driver)
        payload = source._cache.get_telemetry(*source._key, driver, lap)
        if not isinstance(payload, dict) or "time" not in payload or "speed" not in payload:
            return None
        sizes = {len(v) for v in payload.values() if hasattr(v, "__len__") and type(v) is not str}
        if len(sizes) != 1:
            return None  # a damaged payload: the row may be whole
        import numpy as np

        from .core_utils.helpers import _create_telemetry_df

        # The integer channels of a native-decoded payload are wrapped, not
        # copied: an edit of the frame must not reach the cached payload.
        payload = {
            name: values.copy() if isinstance(values, np.ndarray) else values
            for name, values in payload.items()
        }
        clock = None if self.lap_clock is None else self.lap_clock(driver, lap)
        if clock is None and self.lap_clock is not None:
            return None  # not the clock the stored rows have: the adopter must not add one
        with _suspend_gc(promote=True):
            frame = _create_telemetry_df(payload, driver, lap, "pandas", clock=clock)
            if frame is None:
                return None
            if source._frame_class is not None and not isinstance(frame, source._frame_class):
                frame = source._frame_class(frame, copy=False)
            adopt = self.frame_adopter
            adopted = None if adopt is None else adopt(frame, driver)
        return adopted if adopted is not None and "SessionTime" in adopted.columns else None

    def _hydrate_for(self, source: LazyDriverFrameSource) -> None:
        """Read the row of ``source``: the first two drivers alone, then the rest ahead.

        One driver's row read on its own costs ~10-20 ms (SQLite, a serial
        lz4 decompress, the decode); the batch read of a race's 19 other rows
        ~45-60 ms with the pool decompressing in parallel, all of it paid by
        the second driver's first lap (Delphi D5). Elis E5: the second
        driver's row is read alone too, then every other lazy row of the
        session is read ahead in the pool, in the order the laps list the
        drivers (:meth:`Cache.prefetch_telemetry_frame_rows`), so the next
        drivers find their row read while the script works on the first
        ones. A script touching one driver reads one row at most (its first
        lone lap can come from the payload: :meth:`_lone_lap_frame`); queued
        reads ahead are cancelled at exit. When the second driver is the one
        after the first in the laps' order (a loop over the laps or the
        drivers, see :meth:`_walks_lazy_order`), or without the parallel path
        (no codec, one worker), the second driver's lap reads every remaining
        lazy row in one batch, as in D5.
        """
        hydrated = self._lazy_hydrated_drivers
        if not hydrated:
            hydrated.add(source.driver)
            self._lazy_first_driver = source.driver
            return
        if not self._lazy_prefetch_started:
            self._lazy_prefetch_started = True
            if not self._walks_lazy_order(source.driver) and self._prefetch_others(source):
                return
        lazy = {
            id(held): held
            for held in list(self._telemetry_sources.values())
            if isinstance(held, LazyDriverFrameSource) and not held.hydrated
        }
        lazy.setdefault(id(source), source)
        hydrate_lazy_sources(list(lazy.values()), decode=source)
        hydrated.update(held.driver for held in lazy.values())

    def _walks_lazy_order(self, second: str) -> bool:
        """Whether ``second`` follows the first lazy driver in the order the laps list them.

        A loop over the laps (or over ``session.drivers``) touches the drivers
        in that order and will touch all of them: the batch, read while the
        caller waits, beats reading ahead beside its lap builds (Elis E5:
        loop over every lap 142 ms with the batch, 156-162 ms reading ahead,
        the faulting readers slow the builds beside them).
        """
        order = [
            driver
            for driver, held in self._driver_sources.items()
            if isinstance(held, LazyDriverFrameSource)
        ]
        first = self._lazy_first_driver
        if first not in order or second not in order:
            return False
        return order.index(second) == order.index(first) + 1

    def _prefetch_others(self, source: LazyDriverFrameSource) -> bool:
        """Read ``source``'s row alone, then start reading every other lazy row ahead.

        Returns False when the reads ahead cannot run (no parallel path, a
        cache without the seam, a closed cache): the caller batches instead.
        """
        cache = source._cache
        prefetch = getattr(cache, "prefetch_telemetry_frame_rows", None)
        if not callable(prefetch) or not _can_decompress_in_parallel(_pa_lz4_codec()):
            return False
        pending = list(
            {
                id(held): held
                for held in list(self._telemetry_sources.values())
                if isinstance(held, LazyDriverFrameSource)
                and held is not source
                and not held.hydrated
                and held._cache is cache
                and held._key == source._key
            }.values()
        )
        # The touched row first, alone: the reads ahead would share the
        # memory bandwidth (page faults of the fresh buffers) with it.
        source.fetch()
        if not pending:
            return True
        handles = prefetch(*source._key, [held.driver for held in pending])
        if not handles:
            return False
        for held in pending:
            handle = handles.get(held.driver)
            if handle is not None:
                held.prefetch(handle)
        self._lazy_hydrated_drivers.update(handles)
        return True

    def _drop_telemetry_source(self, source: Any) -> None:
        pending = self._telemetry_sources
        for ref in [ref for ref, held in list(pending.items()) if held is source]:
            pending.pop(ref, None)

    def materialize_telemetry(self) -> None:
        """Build every pending frame (``fetch_all_laps_telemetry`` and bulk readers)."""
        pending = self._telemetry_sources
        if not pending:
            return
        # Delphi D5: rows a lazy load() has not read yet are fetched in one
        # batch (the pool decompresses them in parallel) instead of one row
        # per driver as the laps come up below; each row is decoded at its
        # first lap, and the whole burst runs without cyclic GC (the frame
        # builds allocate ~100 MB of short-lived containers, Rhodes R3).
        lazy = {
            id(source): source
            for source in list(pending.values())
            if isinstance(source, LazyDriverFrameSource) and not source.hydrated
        }
        if lazy:
            hydrate_lazy_sources(list(lazy.values()))
            self._lazy_hydrated_drivers.update(source.driver for source in lazy.values())
        frames = self._telemetry_dfs
        adopt = self.frame_adopter
        with _suspend_gc(promote=True):
            for (driver, lap), source in list(pending.items()):
                try:
                    frame = source.frame(lap)
                except KeyError:
                    continue
                if adopt is not None:
                    adopted = adopt(frame, driver)
                    if adopted is not None:
                        frame = adopted
                frames[(driver, lap)] = frame
        pending.clear()

    def set(self, kind: SessionMemoKind, key: Any, value: Any) -> bool:
        """Store a value under kind/key.

        Kind policies may reject values: ``"json"`` retains dicts at known
        payload paths or nested paths only, and ``"telemetry_payload"``
        retains non-empty dicts only. ``"telemetry_df"`` accepts any value.

        Returns:
            True when the value was stored, False when a kind policy rejected it.
        """
        if kind == "json":
            if not isinstance(value, dict):
                return False
            if key in _MEMO_KNOWN_JSON_PATHS or "/" in key:
                self._json_payloads[key] = value
                return True
            return False
        if kind == "telemetry_payload":
            if isinstance(value, dict) and value:
                self._telemetry_payloads[key] = value
                return True
            return False
        if kind == "telemetry_df":
            self._telemetry_dfs[key] = value
            if self._telemetry_sources:
                self._telemetry_sources.pop(key, None)
            return True
        raise ValueError(f"Unknown session memo kind: {kind!r}")

    def get_fastest_lap_ref_if_current(
        self, source_kind: FastestLapRefKind, source_id: int
    ) -> Any | tuple[str, int] | None:
        """Return the memoized fastest-lap ref when its source tag matches.

        Args:
            source_kind: "laps" to match against the loaded-laps source id,
                "drivers" to match against the drivers-payload source id.
            source_id: ``id()`` of the current source object.

        Returns:
            The memoized ``(driver, lap)`` ref (which is never None for a
            matching tag), or :data:`FASTEST_LAP_REF_MISS` on a source-id miss.
        """
        if source_kind == "laps":
            if self.fastest_lap_ref_laps_source_id == source_id:
                return self.fastest_lap_ref
        elif self.fastest_lap_ref_driver_source_id == source_id:
            return self.fastest_lap_ref
        return FASTEST_LAP_REF_MISS

    def set_fastest_lap_ref(
        self,
        ref: tuple[str, int] | None,
        *,
        source_kind: FastestLapRefKind,
        source_id: int | None,
    ) -> None:
        """Memoize the fastest-lap ref, tagged by the source it was derived from.

        Stores the source tag only when the ref is not None, and clears the
        other source kind's tag so a stale source can never match.
        """
        self.fastest_lap_ref = ref
        if source_kind == "laps":
            self.fastest_lap_ref_laps_source_id = source_id if ref is not None else None
            self.fastest_lap_ref_driver_source_id = None
        else:
            self.fastest_lap_ref_driver_source_id = source_id if ref is not None else None
            self.fastest_lap_ref_laps_source_id = None

    def record_telemetry_failure(self, driver: str) -> int:
        """Increment and return the per-driver telemetry failure count.

        Drivers reaching 3 failures are marked telemetry-unavailable so
        subsequent fetches for them can be short-circuited.
        """
        count = self._telemetry_failure_counts.get(driver, 0) + 1
        self._telemetry_failure_counts[driver] = count
        if count >= 3:
            self._telemetry_unavailable_drivers.add(driver)
        return count

    def telemetry_failure_count(self, driver: str) -> int:
        """Return the number of recorded telemetry failures for a driver."""
        return self._telemetry_failure_counts.get(driver, 0)

    def is_telemetry_unavailable(self, driver: str) -> bool:
        """Return True when telemetry fetches should be short-circuited for a driver."""
        return driver in self._telemetry_unavailable_drivers

    def is_failure_suppressed(self, driver: str) -> bool:
        """Return True when further failure warnings for a driver were already suppressed."""
        return driver in self._telemetry_failure_suppressed_drivers

    def suppress_failure_warnings(self, driver: str) -> None:
        """Mark a driver's further telemetry failure warnings as suppressed."""
        self._telemetry_failure_suppressed_drivers.add(driver)

    def clear(self) -> None:
        """Drop all memoized state (payloads, fastest-lap ref, probe result, failures)."""
        self._json_payloads.clear()
        self._telemetry_payloads.clear()
        self._telemetry_dfs.clear()
        for source in self._driver_sources.values():
            if isinstance(source, LazyDriverFrameSource):
                source.cancel_prefetch()
        self._telemetry_sources.clear()
        self._driver_sources.clear()
        self._lazy_hydrated_drivers.clear()
        self.row_walk.clear()
        self._lazy_prefetch_started = False
        self._lazy_first_driver = None
        self.fastest_lap_ref = None
        self.fastest_lap_ref_laps_source_id = None
        self.fastest_lap_ref_driver_source_id = None
        self.has_session_data = None
        self._telemetry_failure_counts.clear()
        self._telemetry_unavailable_drivers.clear()
        self._telemetry_failure_suppressed_drivers.clear()


# Mycenae M17: the first batched write opens a transaction, and that transaction
# holds SQLite's only write lock until ``cache_commit_interval`` writes or
# close(). A notebook that stored a few files and then sat idle blocked every
# write of the other processes on the cache for ``sqlite_timeout`` (30 s each)
# and lost its own rows when it was killed. A daemon thread now commits this
# many seconds after the first pending write.
_COMMIT_DELAY_S = 0.5


def _commit_later(cache_ref: Any) -> None:
    """Thread body: commit the pending writes of the cache once the delay is over."""
    time.sleep(_COMMIT_DELAY_S)
    cache = cache_ref()
    if cache is None:
        return
    with cache._sqlite_lock:
        cache._commit_scheduled = False
        try:
            cache._commit_if_needed(force=True)
        except (RuntimeError, sqlite3.Error) as e:
            logger.debug("Delayed cache commit failed: %s", e)


# Mycenae M17: SQLite refuses to switch a new file to WAL while another
# connection has a write open, at once and whatever the connection's timeout.
# Processes that created one cache together then ran uncached.
_WAL_SWITCH_TIMEOUT_S = 2.0


def _enable_wal(conn: sqlite3.Connection, timeout: float) -> None:
    """Switch ``conn``'s database to WAL, retrying for ``timeout`` seconds while it is busy."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as e:
            busy = getattr(e, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_BUSY
            if not busy or time.monotonic() >= deadline:
                raise
        time.sleep(0.005)


class Cache:
    """Cache with SQLite backend, in-memory LRU tiers, and async support.

    Both in-memory tiers are :class:`LRUCache` instances. Reads are lock-free
    on the hot path (``LRUCache.get(..., ordered=False)``); the SQLite tier is
    consulted only on memory misses.

    The unified interface is :meth:`get_entry` / :meth:`set_entry` /
    :meth:`invalidate`; ``get``/``set``/``get_telemetry``/``set_telemetry``
    are thin wrappers over it.
    """

    # A delayed-commit thread is running (guarded by ``_sqlite_lock``).
    _commit_scheduled = False
    # The process that opened ``conn`` (``_prefetch_pid`` is rewritten in a fork).
    _connection_pid: int | None = None

    def __init__(self, cache_dir: Path | None = None):
        """Initialize cache with optional custom directory.

        Args:
            cache_dir: Cache directory path
        """
        if cache_dir is None:
            from .config import _default_cache_dir, get_config

            config = get_config()
            configured_path = config.get("cache_dir")
            # Never stringify a missing value: Path(str(None)) is a literal
            # "./None" cache directory (stub configs in tests returned None).
            cache_dir = (
                Path(str(configured_path)).expanduser() if configured_path else _default_cache_dir()
            )

        self.cache_dir = cache_dir
        # mode=0o700 matters on Windows too: chmod only toggles the read-only
        # attribute there, while a new directory created with this mode gets
        # a current-user-only ACL (CPython 3.12.4+); the frame tiers are
        # unpickled from this directory. An unusable path (invalid characters,
        # reserved names, no permission) degrades to an uncached session.
        cache_dir_usable = True
        try:
            self.cache_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        except OSError as exc:
            cache_dir_usable = False
            logger.warning(
                f"Cache directory {self.cache_dir} is unusable ({exc}); running uncached"
            )
        if cache_dir_usable:
            try:
                # Harden permissions to 0o700 (user read/write/execute only)
                self.cache_dir.chmod(0o700)
            except OSError:
                logger.debug(f"Failed to set restricted permissions on {self.cache_dir}")

        self.conn = None
        self.read_only = False
        self._pending_writes = 0
        # Paros P3: bumped when telemetry rows are dropped (``clear``,
        # ``invalidate``): a columnar file queued before must be stored again.
        self._telemetry_epoch = 0
        self._memory_cache_lock = threading.Lock()  # Lock for memory cache operations
        self._sqlite_lock = threading.Lock()  # Lock for SQLite operations
        # Delphi D9: read-only connections lent to the decompression workers
        # for the driver-row reads (opened on first use, closed with the
        # cache); the semaphore caps how many read at once.
        self._reader_lock = threading.Lock()
        self._idle_readers: list[sqlite3.Connection] = []
        self._readers_closed = False
        self._reader_cap = max(1, min(_FRAME_READER_CONNECTIONS, _decompress_workers()))
        self._reader_slots = threading.BoundedSemaphore(self._reader_cap)
        # Elis E5: the driver-row reads submitted ahead of their first lap
        # (guarded by ``_reader_lock``); queued ones are cancelled by close()
        # and at interpreter exit.
        self._prefetches: list[Any] = []
        self._prefetch_pid = os.getpid()

        # Load config values for cache constants
        from .config import get_config

        config = get_config()
        self._commit_interval = config.get("cache_commit_interval", 100)
        self._sqlite_timeout = config.get("sqlite_timeout", 30.0)
        self._memory_cache_max_items = config.get("memory_cache_max_items", 1024)
        self._memory_telemetry_cache_max_items = config.get(
            "memory_telemetry_cache_max_items", 2048
        )
        self._parsed_cache_max_items = _PARSED_CACHE_MAX_ITEMS
        self._parsed_telemetry_cache_max_items = _PARSED_TELEMETRY_CACHE_MAX_ITEMS
        self._missing_payloads_ttl_days = config.get("missing_payloads_ttl_days", 7.0)

        # Negative-result tier: payloads that returned 4xx on every CDN source
        # (all-missing verdicts). Lazily loaded from SQLite; key -> recorded_at.
        self._missing_payloads: dict[str, float] | None = None

        # Shared write lock for both memory tiers (serializes updates exactly
        # like the previous single OrderedDict lock). Kept separate from the
        # public _memory_cache_lock so compound operations can hold the latter
        # while mutating tiers without deadlocking on the non-reentrant locks.
        self._lru_lock = threading.Lock()
        self._memory_cache: LRUCache = LRUCache(
            maxsize=self._memory_cache_max_items, lock=self._lru_lock
        )
        self._memory_telemetry_cache: LRUCache = LRUCache(
            maxsize=self._memory_telemetry_cache_max_items, lock=self._lru_lock
        )
        self._parsed_cache: LRUCache = LRUCache(
            maxsize=self._parsed_cache_max_items, lock=self._lru_lock
        )
        self._parsed_telemetry_cache: LRUCache = LRUCache(
            maxsize=self._parsed_telemetry_cache_max_items, lock=self._lru_lock
        )

        self._init_sqlite()

    def _init_sqlite(self):
        """Initialize SQLite backend with WAL mode for better concurrency."""
        self.db_path = self.cache_dir / "cache.sqlite"
        conn = None
        try:
            conn = sqlite3.connect(
                str(self.db_path), check_same_thread=False, timeout=self._sqlite_timeout
            )

            # Enable WAL mode for better concurrency. Emscripten's in-memory
            # file system has no shared-memory mmap for the WAL index, so the
            # browser build keeps the rollback journal in memory instead.
            if IS_EMSCRIPTEN:
                conn.execute("PRAGMA journal_mode=MEMORY")
            else:
                _enable_wal(conn, min(self._sqlite_timeout, _WAL_SWITCH_TIMEOUT_S))
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA cache_size=-64000")  # 64MB cache
            if not IS_EMSCRIPTEN and sys.maxsize > 2**32:
                # Frame rows are multi-MB blobs over 4 KB overflow pages: reading
                # them through the memory map instead of one read() per page
                # takes ~25% off a warm session read (33 -> 25 ms for 83 MB).
                conn.execute(f"PRAGMA mmap_size={_SQLITE_MMAP_BYTES}")

            cursor = conn.execute("PRAGMA user_version")
            version_row = cursor.fetchone() if cursor is not None else None
            stored_version = int(version_row[0]) if version_row else 0
            if stored_version < _FRAME_TIER_SCHEMA_VERSION:
                # Derived tier only: dropping it costs one rebuild, never a fetch.
                conn.execute("DROP TABLE IF EXISTS telemetry_frames")
                conn.execute("DROP TABLE IF EXISTS telemetry_frames_pl")
                conn.execute(f"DROP TABLE IF EXISTS {_POLARS_IPC_TABLE}")
                conn.execute(f"DROP TABLE IF EXISTS {_PANDAS_DRIVER_TABLE}")
                for laps_table in _LAPS_FRAME_TABLES.values():
                    conn.execute(f"DROP TABLE IF EXISTS {laps_table}")
                conn.execute(f"PRAGMA user_version = {_FRAME_TIER_SCHEMA_VERSION}")

            conn.execute("CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, data TEXT)")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS missing_payloads ("
                "key TEXT PRIMARY KEY, recorded_at REAL)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS telemetry_frames (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    driver TEXT,
                    lap INTEGER,
                    frame BLOB,
                    PRIMARY KEY (year, gp, session, driver, lap)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS telemetry_frames_pl (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    driver TEXT,
                    lap INTEGER,
                    frame BLOB,
                    PRIMARY KEY (year, gp, session, driver, lap)
                )
                """
            )
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {_POLARS_IPC_TABLE} (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    driver TEXT,
                    laps TEXT,
                    frame BLOB,
                    PRIMARY KEY (year, gp, session, driver)
                )
                """
            )
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {_PANDAS_DRIVER_TABLE} (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    driver TEXT,
                    laps TEXT,
                    frame BLOB,
                    PRIMARY KEY (year, gp, session, driver)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS laps_frames (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    frame BLOB,
                    PRIMARY KEY (year, gp, session)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS laps_frames_pl (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    frame BLOB,
                    PRIMARY KEY (year, gp, session)
                )
                """
            )
            conn.execute("""
                CREATE TABLE IF NOT EXISTS telemetry_cache (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    driver TEXT,
                    lap INTEGER,
                    data TEXT,
                    PRIMARY KEY (year, gp, session, driver, lap)
                )
            """)
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {_TELEMETRY_FILES_TABLE} (
                    year INTEGER,
                    gp TEXT,
                    session TEXT,
                    driver TEXT,
                    first_lap INTEGER,
                    body BLOB,
                    PRIMARY KEY (year, gp, session, driver, first_lap)
                )
                """
            )
            conn.commit()

            # Only assign to self.conn after full success
            self.conn = conn
            self._connection_pid = os.getpid()
            self._pending_writes = 0
            logger.debug(f"SQLite cache initialized at {self.db_path} with WAL mode")
        except (OSError, sqlite3.Error, TypeError, ValueError) as e:
            # Cleanup on failure
            if conn is not None:
                try:
                    conn.close()
                except (OSError, sqlite3.Error):
                    pass
            self.conn = None
            logger.warning(f"SQLite cache unavailable: {e}")

    def _commit_if_needed(self, force: bool = False) -> None:
        """Commit batched writes periodically to reduce fsync overhead.

        Called with ``_sqlite_lock`` held. Writes left pending are committed
        by a thread after ``_COMMIT_DELAY_S`` (see there), except in a forked
        child: it must not commit a transaction its parent has open.
        """
        if self.conn is None:
            return
        if force or self._pending_writes >= self._commit_interval:
            self.conn.commit()
            self._pending_writes = 0
        elif (
            THREADS_AVAILABLE and not self._commit_scheduled and self._connection_pid == os.getpid()
        ):
            import weakref

            try:
                threading.Thread(
                    target=_commit_later,
                    args=(weakref.ref(self),),
                    name="tif1-cache-commit",
                    daemon=True,
                ).start()
            except RuntimeError:  # interpreter shutting down: close() commits
                return
            self._commit_scheduled = True

    def _abandon_failed_write(self) -> None:
        """Roll back the transaction a failed write opened, unless it holds other writes.

        A write refused with "database is locked" leaves its transaction open.
        The next read would then pin this connection to one snapshot: later
        reads would miss the rows of other processes and every later write
        would fail at once (``SQLITE_BUSY_SNAPSHOT``).
        """
        with self._sqlite_lock:
            conn = self.conn
            if conn is None or self._pending_writes or not conn.in_transaction:
                return
            try:
                conn.rollback()
            except sqlite3.Error as e:  # pragma: no cover - nothing left to undo
                logger.debug("Cache rollback failed: %s", e)

    def flush(self) -> None:
        """Commit every pending write now (batched writes commit every ``cache_commit_interval``).

        ``close()`` commits too; ``flush()`` keeps the connection open, for
        callers that copy the cache file elsewhere (``tif1.browser.persist_cache``).
        """
        _join_frame_writers()
        with self._sqlite_lock:
            self._commit_if_needed(force=True)

    # -- reader connections for the worker-thread row reads (Delphi D9) -------

    def _open_reader(self) -> sqlite3.Connection | None:
        """Lend a read-only connection to a worker (an idle one, else a new one).

        None once the cache is closed or when the connection cannot be
        opened; the caller then reads on the main connection.
        """
        with self._reader_lock:
            if self._readers_closed or self.conn is None:
                return None
            if self._idle_readers:
                return self._idle_readers.pop()
        try:
            # Autocommit mode: the worker brackets its lookup and blob read
            # in an explicit read transaction (``_reader_frame_blob``).
            conn = sqlite3.connect(
                str(self.db_path),
                check_same_thread=False,
                timeout=self._sqlite_timeout,
                isolation_level=None,
            )
            conn.execute("PRAGMA query_only=1")
            if not IS_EMSCRIPTEN and sys.maxsize > 2**32:
                conn.execute(f"PRAGMA mmap_size={_SQLITE_MMAP_BYTES}")
        except (OSError, sqlite3.Error) as e:
            logger.debug("Frame reader connection unavailable: %s", e)
            return None
        return conn

    def _release_reader(self, conn: sqlite3.Connection) -> None:
        """Take a lent connection back (closed when the cache closed meanwhile)."""
        with self._reader_lock:
            if not self._readers_closed and len(self._idle_readers) < self._reader_cap:
                self._idle_readers.append(conn)
                return
        try:
            conn.close()
        except sqlite3.Error as e:  # pragma: no cover - close never fails on a reader
            logger.debug("Frame reader connection close failed: %s", e)

    def _cancel_prefetches(self) -> None:
        """Cancel the queued row reads ahead (Elis E5); the ones running finish.

        A forked child drops the parent's futures without touching them (their
        lanes stayed in the parent; see :meth:`_PrefetchedRow.take`).
        """
        if self._prefetch_pid != os.getpid():
            self._prefetches = []
            return
        with self._reader_lock:
            futures, self._prefetches = self._prefetches, []
        for future in futures:
            future.cancel()

    def _close_readers(self) -> None:
        """Close the idle readers; lent ones close on return."""
        self._cancel_prefetches()
        with self._reader_lock:
            self._readers_closed = True
            idle, self._idle_readers = self._idle_readers, []
        for conn in idle:
            try:
                conn.close()
            except sqlite3.Error as e:  # pragma: no cover - close never fails on a reader
                logger.debug("Frame reader connection close failed: %s", e)

    def _read_frame_blob_locked(self, table: str, session_key: tuple[Any, ...], driver: str) -> Any:
        """The ``frame`` of ``driver``'s row read on the main connection, or None.

        ``session_key`` is ``(year, gp, session)``; the row is looked up by
        key, so a row replaced since the index query is read in its current
        version (as the single-cursor read did).
        """
        conn = self.conn
        if conn is None:
            return None
        try:
            with self._sqlite_lock:
                row = conn.execute(
                    f"SELECT frame FROM {table} WHERE year = ? AND gp = ? AND session = ? "
                    "AND driver = ?",
                    (*session_key, driver),
                ).fetchone()
        except (RuntimeError, sqlite3.Error) as e:
            logger.debug("Frame row of %s in %s unreadable: %s", driver, table, e)
            return None
        return row[0] if row is not None else None

    def _read_polars_row_locked(self, session_key: tuple[Any, ...], driver: str) -> tuple[Any, Any]:
        """``(laps, frame)`` of ``driver``'s IPC row read on the main connection."""
        conn = self.conn
        row = None
        if conn is not None:
            with self._sqlite_lock:
                row = conn.execute(
                    f"SELECT laps, frame FROM {_POLARS_IPC_TABLE} WHERE year = ? AND gp = ? "
                    "AND session = ? AND driver = ?",
                    (*session_key, driver),
                ).fetchone()
        if row is None:
            raise ValueError("the row is gone")
        return row

    def _get_from_memory(self, key: str) -> Any | None:
        """Get cache entry from in-memory LRU only (no SQLite access).

        Uses truly lock-free reads for maximum concurrency. OrderedDict.get() is
        atomic in CPython due to the GIL. No LRU updates on reads to avoid lock
        contention. LRU ordering is maintained only through writes.

        Args:
            key: Cache key to lookup

        Returns:
            Cached data or None if not found
        """
        if self.conn is None:
            return None
        try:
            # Parsed-object front tier: a repeat hit skips orjson entirely.
            parsed = self._parsed_cache.get(key, ordered=False)
            if parsed is not None:
                return parsed

            # Completely lock-free read - no LRU update
            json_data = self._memory_cache.get(key, ordered=False)

            if json_data is not None:
                parsed = json_loads(json_data)
                self._parsed_cache.set(key, parsed)
                return parsed

            return None
        except (RuntimeError, TypeError, ValueError) as e:
            logger.debug("Memory cache read error for %s: %s", key, e)
            return None

    def get_entry(self, kind: CacheKind, key: Any) -> Any | None:
        """Unified kind-based cache read (thread-safe).

        Args:
            kind: "json" for path-keyed session JSON payloads, "telemetry" for
                per-lap telemetry payloads.
            key: Cache key — a ``str`` for "json" or a
                ``(year, gp, session, driver, lap)`` tuple for "telemetry".

        Returns:
            Cached data or None if not found
        """
        if kind == "json":
            return self._get_json(key)
        if kind == "telemetry":
            year, gp, session, driver, lap = key
            return self._get_telemetry(year, gp, session, driver, lap)
        raise ValueError(f"Unknown cache kind: {kind!r}")

    def set_entry(self, kind: CacheKind, key: Any, value: Any) -> None:
        """Unified kind-based cache write (thread-safe).

        Args:
            kind: "json" or "telemetry" (see :meth:`get_entry`).
            key: Cache key (see :meth:`get_entry`).
            value: Value to cache (must be JSON-serializable).
        """
        if kind == "json":
            self._set_json(key, value)
            return
        if kind == "telemetry":
            year, gp, session, driver, lap = key
            self._set_telemetry(year, gp, session, driver, lap, value)
            return
        raise ValueError(f"Unknown cache kind: {kind!r}")

    # -- negative-result tier -----------------------------------------------

    def _load_missing_payloads(self) -> dict[str, float]:
        """Load the all-4xx verdicts once per process (TTL-filtered)."""
        if self._missing_payloads is not None:
            return self._missing_payloads
        missing: dict[str, float] = {}
        if self.conn is not None:
            try:
                cutoff = time.time() - self._missing_payloads_ttl_days * 86400.0
                with self._sqlite_lock:
                    rows = self.conn.execute(
                        "SELECT key, recorded_at FROM missing_payloads WHERE recorded_at > ?",
                        (cutoff,),
                    ).fetchall()
                missing = dict(rows)
            except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
                logger.debug("Missing-payloads load failed: %s", e)
        self._missing_payloads = missing
        return missing

    def is_known_missing(self, key: str) -> bool:
        """Return True when ``key`` was refused with 4xx by every CDN recently.

        The verdict is TTL-scoped (``missing_payloads_ttl_days``, default 7
        days): after that the payload is re-probed on the next request.
        """
        if self.conn is None:
            return False
        recorded = self._load_missing_payloads().get(key)
        if recorded is None:
            return False
        if time.time() - recorded > self._missing_payloads_ttl_days * 86400.0:
            # Expired verdict: drop it so the next request re-probes.
            self.discard_missing(key)
            return False
        return True

    def known_missing_keys(self, prefix: str) -> list[str]:
        """The keys with a missing-verdict that start with ``prefix``."""
        if self.conn is None:
            return []
        return [key for key in tuple(self._load_missing_payloads()) if key.startswith(prefix)]

    def record_missing(self, key: str) -> None:
        """Persist an everywhere-missing (all-CDN 4xx) verdict for ``key``."""
        if self.conn is None or self.read_only:
            return
        now = time.time()
        try:
            missing = self._load_missing_payloads()
            missing[key] = now
            with self._sqlite_lock:
                self.conn.execute(
                    "INSERT OR REPLACE INTO missing_payloads VALUES (?, ?)", (key, now)
                )
                self._pending_writes += 1
                self._commit_if_needed()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Missing-payload record skipped: %s", e)
            self._abandon_failed_write()

    def discard_missing(self, key: str) -> None:
        """Drop a missing-verdict (the payload exists again or was invalidated)."""
        missing = self._missing_payloads
        if missing is None:
            # Not loaded yet: load once so the membership guard below can
            # skip the DELETE for the overwhelmingly common no-verdict case
            # (every successful fetch calls this; the SQL write must not run).
            missing = self._load_missing_payloads()
        if key not in missing:
            return
        missing.pop(key, None)
        if self.conn is None or self.read_only:
            return
        try:
            with self._sqlite_lock:
                self.conn.execute("DELETE FROM missing_payloads WHERE key = ?", (key,))
                self._pending_writes += 1
                self._commit_if_needed()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Missing-payload discard skipped: %s", e)
            self._abandon_failed_write()

    def invalidate(self, scope: InvalidateScope = "all") -> None:
        """Invalidate cached data by scope.

        Args:
            scope: "all" clears every tier (memory + SQLite, JSON and
                telemetry, equivalent to :meth:`clear`); "memory" clears only
                the in-memory LRU tiers (SQLite persists); "json" clears the
                JSON payload tier (memory + SQLite); "telemetry" clears the
                telemetry tier (memory + SQLite).
        """
        # Ithome U5: a pending background frame write must land (or be
        # dropped) before rows are wiped, otherwise it would re-insert
        # cleared rows afterwards.
        _join_frame_writers()
        if scope == "all":
            self.clear()
            return
        if scope == "memory":
            with self._memory_cache_lock:
                self._memory_cache.clear()
                self._memory_telemetry_cache.clear()
                self._parsed_cache.clear()
                self._parsed_telemetry_cache.clear()
                # The missing-verdict map mirrors SQLite; drop the mirror so
                # the next probe reloads it (the rows themselves persist).
                self._missing_payloads = None
            logger.info("Memory cache tiers invalidated")
            return
        if scope == "ergast":
            self._invalidate_ergast()
            return
        if scope not in ("json", "telemetry"):
            raise ValueError(f"Unknown invalidate scope: {scope!r}")
        if self.conn is None or self.read_only:
            logger.warning("Cannot invalidate cache (no connection or read-only mode)")
            return

        table = "cache" if scope == "json" else "telemetry_cache"
        memory_tier = self._memory_cache if scope == "json" else self._memory_telemetry_cache
        parsed_tier = self._parsed_cache if scope == "json" else self._parsed_telemetry_cache
        with self._sqlite_lock:
            self.conn.execute(f"DELETE FROM {table}")
            # Missing-verdict keys are JSON-tier-shaped even for telemetry
            # paths, so dropping either tier must also drop its verdicts.
            self.conn.execute("DELETE FROM missing_payloads")
            # Laps frames are derived from the laps payloads of either tier.
            for laps_table in _LAPS_FRAME_TABLES.values():
                self.conn.execute(f"DELETE FROM {laps_table}")
            if scope == "telemetry":
                self.conn.execute(f"DELETE FROM {_TELEMETRY_FILES_TABLE}")
                self._telemetry_epoch += 1
                # Frames are derived from telemetry payloads (both backends).
                for frame_table in _ALL_FRAME_TABLES:
                    self.conn.execute(f"DELETE FROM {frame_table}")
            self.conn.commit()
            self._pending_writes = 0
        with self._memory_cache_lock:
            memory_tier.clear()
            parsed_tier.clear()
            if self._missing_payloads is not None:
                self._missing_payloads.clear()
        logger.info("Cache tier invalidated: %s", scope)

    def _invalidate_ergast(self) -> None:
        """Drop the Ergast tier: Stats repository files and Jolpica answers (memory + SQLite)."""
        from .ergast.payloads import JOLPICA_CACHE_PREFIX, STATS_CACHE_PREFIX, clear_memo

        clear_memo()
        if self.conn is not None and not self.read_only:
            with self._sqlite_lock:
                self.conn.execute(
                    "DELETE FROM cache WHERE key LIKE ? OR key LIKE ?",
                    (f"{STATS_CACHE_PREFIX}%", f"{JOLPICA_CACHE_PREFIX}%"),
                )
                self.conn.commit()
                self._pending_writes = 0
        with self._memory_cache_lock:
            for tier in (self._memory_cache, self._parsed_cache):
                ergast_keys = [
                    key
                    for key in list(tier)
                    if isinstance(key, str)
                    and key.startswith((STATS_CACHE_PREFIX, JOLPICA_CACHE_PREFIX))
                ]
                for key in ergast_keys:
                    tier.pop(key, None)
        logger.info("Cache tier invalidated: ergast")

    def _get_json(self, key: str) -> Any | None:
        """Get cached JSON payload (thread-safe); core of ``get``."""
        if self.conn is None:
            return None
        try:
            # Try lock-free memory read first
            result = self._get_from_memory(key)
            if result is not None:
                logger.debug("Cache hit (memory): %s", key)
                return result

            # Memory cache miss - check SQLite with lock
            json_data = None
            with self._sqlite_lock:
                result = self.conn.execute(
                    "SELECT data FROM cache WHERE key = ?", (key,)
                ).fetchone()
                if result:
                    json_data = _decode_sqlite_value(result[0])

            # Update memory cache outside SQLite lock
            if json_data is not None:
                self._memory_cache.set(key, json_data)
                parsed = json_loads(json_data)
                self._parsed_cache.set(key, parsed)
                logger.debug("Cache hit (SQLite): %s", key)
                return parsed

            logger.debug("Cache miss: %s", key)
            return None
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Cache read error for %s: %s", key, e)
            return None

    def get(self, key: str) -> Any | None:
        """Get cached data (thread-safe).

        Uses lock-free memory cache reads for performance. Only acquires lock
        for SQLite access and LRU updates.
        Thin wrapper over ``get_entry("json", key)``.

        Args:
            key: Cache key to lookup

        Returns:
            Cached data or None if not found
        """
        return self.get_entry("json", key)

    async def get_async(self, key: str) -> Any | None:
        """Get cached data asynchronously."""
        import asyncio  # lazy: only async/network paths need it

        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self.get, key)

    def _store_json_blob(self, key: str, blob: bytes) -> None:
        """Write a serialized JSON blob to both tiers (thread-safe); core of ``set``.

        The memory tier keeps the plain blob; the SQLite tier stores it
        compressed when large (see :func:`_encode_sqlite_value`).
        """
        if self.conn is None or self.read_only:
            return
        try:
            # Update memory cache first (fast operation, <1ms)
            self._memory_cache.set(key, blob)
            # The payload exists: drop any stale everywhere-missing verdict.
            # The verdict map loads once per process (one SELECT) and the
            # SQLite row is deleted only when a verdict was present, so the
            # hot path pays a dict pop and nothing more.
            stale_verdict = self._load_missing_payloads().pop(key, None) is not None

            # Then update SQLite (slower operation)
            with self._sqlite_lock:
                self.conn.execute(
                    "INSERT OR REPLACE INTO cache VALUES (?, ?)", (key, _encode_sqlite_value(blob))
                )
                if stale_verdict:
                    self.conn.execute("DELETE FROM missing_payloads WHERE key = ?", (key,))
                self._pending_writes += 1
                self._commit_if_needed()

            logger.debug("Cached: %s", key)
        except (RuntimeError, TypeError, ValueError, sqlite3.Error):
            logger.debug("Cache write skipped: %s", key)
            self._abandon_failed_write()

    def _set_json(self, key: str, data: Any) -> None:
        """Set cached JSON payload (thread-safe); core of ``set``.

        The parsed-object tier is read-through: writes drop any parsed entry
        instead of populating it, so stale parsed objects can never survive.
        """
        self._store_json_blob(key, json_dumps_bytes(data))
        self._parsed_cache.pop(key, None)

    def set(self, key: str, data: Any) -> None:
        """Set cached data (thread-safe).

        Optimized to update memory cache first (fast operation, <1ms) before SQLite (slower).
        This ensures minimal lock duration for memory operations.
        Thin wrapper over ``set_entry("json", key, data)``.
        """
        self.set_entry("json", key, data)

    def set_raw(self, key: str, blob: bytes | bytearray | memoryview) -> None:
        """Set cached data from an already-serialized JSON blob (thread-safe).

        Skips re-serialization when the caller still holds the original payload
        bytes (e.g. the async fetch pipeline with validation disabled). The
        SQLite tier compresses large blobs exactly like :meth:`set`. The
        parsed-object entry (if any) is dropped; reads repopulate it.
        """
        self._store_json_blob(key, bytes(blob))
        self._parsed_cache.pop(key, None)

    async def set_async(self, key: str, data: Any) -> None:
        """Set cached data asynchronously."""
        import asyncio  # lazy: only async/network paths need it

        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self.set, key, data)

    def _get_telemetry(
        self, year: int, gp: str, session: str, driver: str, lap: int, *, files: bool = True
    ) -> Any | None:
        """Get cached telemetry data (thread-safe); core of ``get_telemetry``.

        ``files`` False leaves out the laps only a stored columnar file holds.
        """
        if self.conn is None:
            return None
        try:
            cache_key = (year, gp, session, driver, lap)

            # Parsed-object front tier: a repeat hit skips orjson entirely.
            parsed = self._parsed_telemetry_cache.get(cache_key, ordered=False)
            if parsed is not None:
                logger.debug("Telemetry cache hit: %s/%s/%s/%s/%s", year, gp, session, driver, lap)
                return parsed

            # Completely lock-free memory cache read - no LRU update
            json_data = self._memory_telemetry_cache.get(cache_key, ordered=False)

            if json_data is not None:
                logger.debug("Telemetry cache hit: %s/%s/%s/%s/%s", year, gp, session, driver, lap)
                parsed = decode_one_telemetry_payload(json_data)
                self._parsed_telemetry_cache.set(cache_key, parsed)
                return parsed

            # Memory cache miss - check SQLite with lock
            with self._sqlite_lock:
                result = self.conn.execute(
                    "SELECT data FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ? AND driver = ? AND lap = ?",
                    cache_key,
                ).fetchone()
                if result:
                    json_data = _decode_sqlite_value(result[0])

            # Update memory cache outside SQLite lock
            if json_data is not None:
                self._memory_telemetry_cache.set(cache_key, json_data)
                parsed = decode_one_telemetry_payload(json_data)
                self._parsed_telemetry_cache.set(cache_key, parsed)
                logger.debug("Telemetry cache hit: %s/%s/%s/%s/%s", year, gp, session, driver, lap)
                return parsed

            return self._telemetry_from_file(year, gp, session, driver, lap) if files else None
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Telemetry cache read error: %s", e)
            return None

    def get_telemetry_row(
        self, year: int, gp: str, session: str, driver: str, lap: int
    ) -> Any | None:
        """:meth:`get_telemetry` from the lap's own payload row only (no columnar file decode).

        Paros P3: decoding a stored ``tel.v3`` file imports numpy, which a
        polars process reading one lap avoids (Elis E6).
        """
        return self._get_telemetry(year, gp, session, driver, lap, files=False)

    def _telemetry_from_file(
        self, year: int, gp: str, session: str, driver: str, lap: int
    ) -> Any | None:
        """A lap without a payload row, decoded from its stored columnar file (Paros P3).

        The file's other laps go to the parsed tier: a script that reads one
        lap of a driver often reads a neighbour next. A lap with a row of its
        own is left out, so its row answers whatever is read first. None without the row,
        when the row is damaged or when the file lacks the lap.
        """
        if self.conn is None:
            return None
        first_lap = columnar_chunk_first_lap(lap)
        with self._sqlite_lock:
            row = self.conn.execute(
                f"SELECT body FROM {_TELEMETRY_FILES_TABLE} WHERE year = ? AND gp = ? "
                "AND session = ? AND driver = ? AND first_lap = ?",
                (year, gp, session, driver, first_lap),
            ).fetchone()
            own = (
                self.conn.execute(
                    "SELECT lap FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ? "
                    "AND driver = ? AND lap BETWEEN ? AND ?",
                    (year, gp, session, driver, first_lap, first_lap + COLUMNAR_CHUNK_LAPS - 1),
                ).fetchall()
                if row
                else ()
            )
        laps = _decode_telemetry_file(row[0]) if row else None
        if not laps:
            return None
        with_row = {number for (number,) in own}
        for number, tel in laps.items():
            if number not in with_row:
                self._parsed_telemetry_cache.set((year, gp, session, driver, number), tel)
        logger.debug("Telemetry file hit: %s/%s/%s/%s/%s", year, gp, session, driver, lap)
        return laps.get(lap) or None

    def _iter_file_laps(
        self, year: int, gp: str, session: str, driver_laps: list[tuple[str, int]]
    ) -> Iterator[tuple[str, int, Any]]:
        """Yield ``(driver, lap, parsed)`` of ``driver_laps`` from the stored columnar files."""
        if self.conn is None:
            return
        wanted: dict[tuple[str, int], list[int]] = {}
        for driver, lap in driver_laps:
            wanted.setdefault((driver, columnar_chunk_first_lap(lap)), []).append(lap)
        params: list[Any] = [year, gp, session]
        for key in wanted:
            params.extend(key)
        placeholders = ", ".join(["(?, ?)"] * len(wanted))
        with self._sqlite_lock:
            rows = self.conn.execute(
                f"SELECT driver, first_lap, body FROM {_TELEMETRY_FILES_TABLE} WHERE year = ? "
                f"AND gp = ? AND session = ? AND (driver, first_lap) IN ({placeholders})",
                params,
            ).fetchall()
        for driver, first_lap, laps in _decode_file_rows(rows) if rows else ():
            if not laps:
                continue
            for lap in wanted[driver, first_lap]:
                parsed = laps.get(lap)
                if parsed:
                    self._parsed_telemetry_cache.set((year, gp, session, driver, lap), parsed)
                    yield driver, lap, parsed

    def get_telemetry(self, year: int, gp: str, session: str, driver: str, lap: int) -> Any | None:
        """Get cached telemetry data (thread-safe).

        Uses lock-free memory cache reads for performance. Only acquires lock
        for SQLite access and LRU updates.
        Thin wrapper over ``get_entry("telemetry", (year, gp, session, driver, lap))``.

        Args:
            year: Season year
            gp: Grand Prix identifier
            session: Session type
            driver: Driver code
            lap: Lap number

        Returns:
            Cached telemetry data or None if not found
        """
        return self.get_entry("telemetry", (year, gp, session, driver, lap))

    async def get_telemetry_async(
        self, year: int, gp: str, session: str, driver: str, lap: int
    ) -> Any | None:
        """Get cached telemetry data asynchronously."""
        import asyncio  # lazy: only async/network paths need it

        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self.get_telemetry, year, gp, session, driver, lap)

    def get_telemetry_batch(
        self, year: int, gp: str, session: str, driver_laps: list[tuple[str, int]]
    ) -> dict[tuple[str, int], Any]:
        """Get multiple cached telemetry entries in a single batch (thread-safe)."""
        with _suspend_gc():
            return {
                (driver, lap): parsed
                for driver, lap, parsed in self.iter_telemetry_batch(year, gp, session, driver_laps)
            }

    def iter_telemetry_batch(
        self, year: int, gp: str, session: str, driver_laps: list[tuple[str, int]]
    ) -> Iterator[tuple[str, int, Any]]:
        """Yield cached telemetry payloads as ``(driver, lap, parsed)`` (thread-safe).

        Memory-tier hits come first, then the SQLite rows of the remaining
        refs in decode-completion order: the rows are decompressed and parsed
        by worker threads (Pergamon Q15), so a caller that builds frames while
        iterating overlaps its (GIL-bound) work with the decoding. Refs
        without a cached payload are simply not yielded; a read error ends
        the iteration early (logged), like a partial batch.
        """
        if self.conn is None or not driver_laps:
            return

        misses = []

        # 1. Try memory cache first (lock-free), parsed tier before blob tier
        for driver, lap in driver_laps:
            key = (year, gp, session, driver, lap)
            parsed = self._parsed_telemetry_cache.get(key, ordered=False)
            if parsed is not None:
                yield driver, lap, parsed
                continue
            json_data = self._memory_telemetry_cache.get(key, ordered=False)
            if json_data:
                parsed = decode_telemetry_payload(json_data)
                self._parsed_telemetry_cache.set(key, parsed)
                yield driver, lap, parsed
            else:
                misses.append((driver, lap))

        if not misses:
            return

        # 2. Check SQLite for misses using IN clause for batch lookup
        try:
            with self._sqlite_lock:
                placeholders = ", ".join(["(?, ?)" for _ in misses])
                params = [year, gp, session]
                for driver_code, lap_num in misses:
                    params.extend([driver_code, lap_num])
                query = f"SELECT driver, lap, data FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ? AND (driver, lap) IN ({placeholders})"
                rows = self.conn.execute(query, params).fetchall()

            for chunk in _decode_payload_rows(rows) if rows else ():
                for driver_code, lap_num, decoded, parsed in chunk:
                    key = (year, gp, session, driver_code, lap_num)
                    self._memory_telemetry_cache.set(key, decoded)
                    self._parsed_telemetry_cache.set(key, parsed)
                    yield driver_code, lap_num, parsed

            # 3. Laps without a payload row: the stored columnar files (Paros P3).
            if len(rows) < len(misses):
                stored = {(row[0], row[1]) for row in rows}
                yield from self._iter_file_laps(
                    year, gp, session, [ref for ref in misses if ref not in stored]
                )
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Telemetry batch cache read error: %s", e)

    async def get_telemetry_batch_async(
        self, year: int, gp: str, session: str, driver_laps: list[tuple[str, int]]
    ) -> dict[tuple[str, int], Any]:
        """Get multiple cached telemetry entries asynchronously in a single batch."""
        import asyncio  # lazy: only async/network paths need it

        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None, self.get_telemetry_batch, year, gp, session, driver_laps
        )

    # -- materialized telemetry-frame tier ------------------------------------
    #
    # Warm-load fast path: assembled per-(driver, lap) pandas DataFrames,
    # pickled and zstd-compressed. The payload tier stays the source of
    # truth; frames are derived data written on warm loads only, so cold
    # starts pay nothing for this tier. Unpickling trusts the same 0o700
    # user-local cache directory every other tier already trusts (a
    # corrupted or foreign blob degrades to a tier miss, never a crash).

    def get_telemetry_frames_batch(
        self,
        year: int,
        gp: str,
        session: str,
        driver_laps: list[tuple[str, int]],
        lib: Literal["pandas", "polars"] = "pandas",
        whole_driver: bool = False,
        frame_class: Any = None,
        held_rows: frozenset[str] = frozenset(),
    ) -> dict[tuple[str, int], Any]:
        """Batch-read materialized telemetry frames.

        Args:
            lib: Backend whose frame table to read (``pandas`` or ``polars``);
                rows from the other backend are never returned because a
                foreign frame object would surface in caller maps.
            whole_driver: pandas only — also return every other lap stored
                in a driver row the batch touches (the row is decoded anyway;
                callers memoize the extras so later laps of that driver are
                free).
            frame_class: pandas only — DataFrame subclass to build (e.g.
                ``Telemetry``) instead of wrapping afterwards.
            held_rows: polars only — drivers whose row the caller holds: it
                lacks their laps asked for here, so it is not read again.

        Returns:
            Mapping of ``(driver, lap)`` to the unpickled DataFrame; refs with
            no (or corrupt) frame rows are absent and fall through to the
            payload tier.
        """
        if self.conn is None or not driver_laps or not _FRAME_CODEC_AVAILABLE:
            return {}
        table = _FRAME_TABLES.get(lib, "telemetry_frames")
        results: dict[tuple[str, int], Any] = {}
        if lib == "polars":
            in_rows = [ref for ref in driver_laps if ref[0] not in held_rows]
            if in_rows:
                results = self._get_polars_ipc_frames(year, gp, session, in_rows)
            driver_laps = [ref for ref in driver_laps if ref not in results]
            if not driver_laps:
                return results
        else:
            results = self._get_driver_frames(
                year, gp, session, driver_laps, whole_driver=whole_driver, frame_class=frame_class
            )
            driver_laps = [ref for ref in driver_laps if ref not in results]
            if not driver_laps:
                return results
        legacy_refs = set(driver_laps)
        try:
            with self._sqlite_lock:
                # Whole-session batches (fetch_all_laps_telemetry) read far
                # more cheaply as one range scan with a Python-side membership
                # filter: the (driver, lap) IN (...) row-value list costs
                # SQLite a transient b-tree per execute (measured 46 vs 19 ms
                # interleaved on the Monaco 1452-frame batch). Partial
                # batches keep the tight IN query so they never drag the
                # whole session partition's blobs through the scan.
                if len(driver_laps) >= 128:
                    count = self.conn.execute(
                        f"SELECT COUNT(*) FROM {table} WHERE year = ? AND gp = ? AND session = ?",
                        (year, gp, session),
                    ).fetchone()
                    session_frames = count[0] if count else 0
                else:
                    session_frames = 0
                if session_frames and len(driver_laps) * 2 >= session_frames:
                    ref_set = set(driver_laps)
                    rows = [
                        r
                        for r in self.conn.execute(
                            f"SELECT driver, lap, frame FROM {table} "
                            "WHERE year = ? AND gp = ? AND session = ?",
                            (year, gp, session),
                        ).fetchall()
                        if (r[0], r[1]) in ref_set
                    ]
                else:
                    placeholders = ", ".join(["(?, ?)"] * len(driver_laps))
                    params: list[Any] = [year, gp, session]
                    for driver_code, lap_num in driver_laps:
                        params.extend([driver_code, lap_num])
                    query = (
                        f"SELECT driver, lap, frame FROM {table} WHERE year = ? AND gp = ? "
                        f"AND session = ? AND (driver, lap) IN ({placeholders})"
                    )
                    rows = self.conn.execute(query, params).fetchall()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Telemetry frames batch read error: %s", e)
            return results
        # ~100 MB of short-lived allocations; GC suspension halves this loop
        # (Rhodes R3) and pickle data holds no reference cycles.
        _foreign_marker = "_df" if lib == "polars" else "_mgr"
        frame_errors: tuple[type[BaseException], ...] = (
            AttributeError,
            EOFError,
            ImportError,
            IndexError,
            TypeError,
            ValueError,
            pickle.UnpicklingError,
            *_ZSTD_ERRORS,
        )
        if lib == "polars":
            # polars raises its own ComputeError (a PolarsError, not a
            # ValueError) for a frame state it cannot deserialize, e.g. one
            # written by a polars release with an incompatible format.
            from polars.exceptions import PolarsError

            frame_errors = (*frame_errors, PolarsError)
        if lib == "pandas":
            from .core_utils.frame_codec import FRAME_CODEC_MAGIC, decode_frame
        else:
            FRAME_CODEC_MAGIC, decode_frame = b"", None
        with _suspend_gc(promote=True):
            for chunk in _decompress_frame_rows(rows):
                for driver_code, lap_num, raw in chunk:
                    try:
                        # Thebes TH1: typed-columnar rows rebuild through
                        # direct block assembly; rows written by earlier
                        # releases are still pickles.
                        if decode_frame is not None and bytes(raw[:4]) == FRAME_CODEC_MAGIC:
                            frame = decode_frame(raw, frame_class)
                        else:
                            frame = pickle.loads(raw)
                        # A foreign-backend blob (hand-migrated cache) degrades
                        # to a tier miss instead of surfacing in caller maps.
                        if not hasattr(frame, _foreign_marker):
                            raise TypeError("foreign frame object")
                        results[(driver_code, lap_num)] = frame
                    except frame_errors:
                        logger.debug(
                            "Corrupt telemetry frame row skipped: %s/%s", driver_code, lap_num
                        )
        if lib == "pandas" and not self.read_only:
            legacy_hits = [
                (driver_code, lap_num, frame)
                for (driver_code, lap_num), frame in results.items()
                if (driver_code, lap_num) in legacy_refs
            ]
            if len(legacy_hits) >= _LEGACY_UPGRADE_MIN_FRAMES:
                # Re-materialize per driver in the background so the next
                # load reads driver rows; the legacy rows are deleted once
                # the driver rows are in (see _set_driver_frames).
                def _upgrade_legacy_rows() -> None:
                    # Let the caller finish its critical path first: the
                    # encode is GIL-bound and would otherwise interleave with
                    # the remaining frame work of the load that found the
                    # legacy rows (measured +60 ms on the 1452-frame batch).
                    if THREADS_AVAILABLE:  # inline (no threads): nothing to yield to
                        time.sleep(_LEGACY_UPGRADE_DELAY_S)
                    self.set_telemetry_frames_batch(year, gp, session, legacy_hits, lib="pandas")

                register_frame_writer(_upgrade_legacy_rows)
        return results

    def set_telemetry_frames_batch(
        self,
        year: int,
        gp: str,
        session: str,
        frames: list[tuple[str, int, Any]],
        lib: Literal["pandas", "polars"] = "pandas",
    ) -> int:
        """Materialize assembled telemetry frames in one bulk write.

        Args:
            frames: ``(driver, lap, DataFrame)`` tuples to persist.
            lib: Backend whose frame table to write (``pandas`` or ``polars``).

        Returns:
            Number of frames written (0 when the tier is unavailable).
        """
        if self.conn is None or self.read_only or not _FRAME_CODEC_AVAILABLE or not frames:
            return 0
        table = _FRAME_TABLES.get(lib, "telemetry_frames")
        written = 0
        if lib == "polars":
            frames, written = self._set_polars_ipc_frames(year, gp, session, frames)
            if not frames:
                return written
        else:
            frames, written = self._set_driver_frames(year, gp, session, frames)
            if not frames:
                return written
        if lib == "pandas":
            from .core_utils.frame_codec import encode_frame
        else:
            encode_frame = None

        def _serialize(frame: Any) -> bytes:
            # Thebes TH1: typed-columnar encoding when every block is a known
            # kind (the telemetry contract's dtypes); pickle otherwise.
            if encode_frame is not None:
                encoded = encode_frame(frame)
                if encoded is not None:
                    return encoded
            return pickle.dumps(frame, protocol=5)

        try:
            with self._sqlite_lock:
                # executemany batches the 1400+ per-session frame rows into
                # one C-level loop (measured ~0.2 s vs ~0.36 s per-row execute
                # on the Monaco 1452-frame set). Serialization inside
                # _suspend_gc: the pickle+zstd burst allocates heavily and GC
                # pauses cost ~25% of this pass (Rhodes R3).
                with _suspend_gc():
                    self.conn.executemany(
                        f"INSERT OR REPLACE INTO {table} VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            (
                                year,
                                gp,
                                session,
                                driver,
                                lap,
                                _compress_frame_blob(_serialize(frame)),
                            )
                            for driver, lap, frame in frames
                        ),
                    )
                # Per-frame rows add to the per-driver (or IPC) rows written above.
                written += len(frames)
                self._pending_writes += len(frames)
                self._commit_if_needed()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Telemetry frames write skipped: %s", e)
            self._abandon_failed_write()
            return 0
        return written

    # -- pandas per-driver typed-columnar tier (Pergamon P3) -----------------

    def _get_driver_frames(
        self,
        year: int,
        gp: str,
        session: str,
        driver_laps: list[tuple[str, int]],
        whole_driver: bool = False,
        frame_class: Any = None,
    ) -> dict[tuple[str, int], Any]:
        """Serve pandas frames from the per-driver rows (missing refs are absent)."""
        wanted: dict[str, set[int]] = {}
        for driver, lap in driver_laps:
            wanted.setdefault(driver, set()).add(int(lap))
        results: dict[tuple[str, int], Any] = {}
        conn = self.conn
        if conn is None or not wanted:
            return results
        try:
            placeholders = ", ".join("?" for _ in wanted)
            with self._sqlite_lock:
                # The lap list is read first (no blob): a driver row that
                # holds none of the wanted laps is not transferred or
                # decompressed (~1 MB and ~1.5 ms per row).
                # ``length(frame)`` reads the record header, not the blob.
                stored = conn.execute(
                    f"SELECT driver, laps, rowid, length(frame) FROM {_PANDAS_DRIVER_TABLE} "
                    f"WHERE year = ? AND gp = ? AND session = ? AND driver IN ({placeholders})",
                    (year, gp, session, *wanted),
                ).fetchall()
                useful = [
                    (driver, rowid, nbytes)
                    for driver, laps_json, rowid, nbytes in stored
                    if whole_driver or wanted[driver].intersection(json_loads(laps_json))
                ]
                if not useful:
                    return results
                # Delphi D9: the rows are read by the workers (see
                # :func:`_read_frame_row`); the serial path keeps Pergamon
                # Q11's streamed cursor.
                pending = _submit_frame_row_reads(
                    self, _PANDAS_DRIVER_TABLE, (year, gp, session), useful
                )
                if pending is None:
                    placeholders = ", ".join("?" for _ in useful)
                    pending = _submit_frame_rows(
                        conn.execute(
                            f"SELECT driver, frame FROM {_PANDAS_DRIVER_TABLE} WHERE year = ? "
                            f"AND gp = ? AND session = ? AND driver IN ({placeholders})",
                            (year, gp, session, *(driver for driver, _, _ in useful)),
                        )
                    )
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Driver frame tier read error: %s", e)
            return results
        if not pending:
            return results
        from .core_utils.frame_codec import decode_driver_frames

        with _suspend_gc(promote=True):
            for driver, raw in _completed_frame_rows(pending):
                try:
                    frames = decode_driver_frames(
                        raw, None if whole_driver else wanted[driver], frame_class
                    )
                except (AttributeError, TypeError, ValueError) as e:
                    logger.debug("Corrupt driver frame row skipped: %s: %s", driver, e)
                    continue
                for lap, frame in frames.items():
                    results[(driver, lap)] = frame
        return results

    def get_telemetry_frame_sources(
        self,
        year: int,
        gp: str,
        session: str,
        drivers: list[str],
        frame_class: Any = None,
    ) -> dict[str, Any]:
        """Decoded driver rows that build their lap frames on demand (pandas only).

        Pergamon Q1: the rows are read and decompressed through the same
        streamed path as :meth:`_get_driver_frames` (Q11), but the per-lap
        frame construction is deferred to the returned
        :class:`~tif1.core_utils.frame_codec.DriverFrameSource` objects
        (keyed by driver; drivers with no or a corrupt row are absent).
        """
        rows = self.stream_telemetry_frame_rows(year, gp, session, drivers)
        if rows is None:
            return {}
        from .core_utils.frame_codec import DriverFrameSource

        sources: dict[str, Any] = {}
        with _suspend_gc(promote=True):
            for driver, raw in rows:
                try:
                    sources[driver] = DriverFrameSource(raw, frame_class)
                except (AttributeError, TypeError, ValueError) as e:
                    logger.debug("Corrupt driver frame row skipped: %s: %s", driver, e)
        return sources

    def stream_telemetry_frame_rows(
        self, year: int, gp: str, session: str, drivers: list[str], *, track_wait: bool = False
    ) -> Iterator[Any] | None:
        """``(driver, decompressed row)`` of the drivers' pandas frame-tier rows, as they complete.

        Delphi D5: the fetch-and-decompress half of
        :meth:`get_telemetry_frame_sources` (streamed as in Q11: each row
        starts decompressing in the pool as SQLite hands it over). Drivers
        with no row, or one no codec reads, are absent; None when the tier
        cannot be read at all. The buffers are writable and owned by the
        consumer (a ``DriverFrameSource`` takes views of them). With
        ``track_wait`` each item is ``((driver, row), pool_busy)`` (see
        :func:`_completed_frame_rows_tracked`).
        """
        conn = self.conn
        if conn is None or not drivers or not _FRAME_CODEC_AVAILABLE:
            return None
        wanted = list(dict.fromkeys(drivers))
        try:
            placeholders = ", ".join("?" for _ in wanted)
            with self._sqlite_lock:
                # Delphi D9: one index query (``length(frame)`` reads the
                # record header, not the blob), then the workers read the rows.
                stored = conn.execute(
                    f"SELECT driver, rowid, length(frame) FROM {_PANDAS_DRIVER_TABLE} "
                    f"WHERE year = ? AND gp = ? AND session = ? AND driver IN ({placeholders})",
                    (year, gp, session, *wanted),
                ).fetchall()
                pending = _submit_frame_row_reads(
                    self, _PANDAS_DRIVER_TABLE, (year, gp, session), stored
                )
                if pending is None and stored:
                    placeholders = ", ".join("?" for _ in stored)
                    pending = _submit_frame_rows(
                        conn.execute(
                            f"SELECT driver, frame FROM {_PANDAS_DRIVER_TABLE} WHERE year = ? "
                            f"AND gp = ? AND session = ? AND driver IN ({placeholders})",
                            (year, gp, session, *(driver for driver, _, _ in stored)),
                        )
                    )
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Driver frame tier read error: %s", e)
            return None
        if not pending:
            return None
        if track_wait:
            return _completed_frame_rows_tracked(pending)
        return _completed_frame_rows(pending)

    def get_telemetry_frame_rows(
        self, year: int, gp: str, session: str, drivers: list[str]
    ) -> dict[str, Any]:
        """The drivers' pandas frame-tier rows, decompressed but not decoded, by driver."""
        rows = self.stream_telemetry_frame_rows(year, gp, session, drivers)
        return {} if rows is None else dict(rows)

    def prefetch_telemetry_frame_rows(
        self, year: int, gp: str, session: str, drivers: list[str]
    ) -> dict[str, _PrefetchedRow] | None:
        """Start reading the drivers' pandas frame-tier rows in the pool, in ``drivers`` order.

        Elis E5: the reads ahead of :meth:`SessionMemo._hydrate_for`. Each
        row is read and decompressed by a worker as in
        :meth:`stream_telemetry_frame_rows` (at most ``_reader_cap`` rows in
        flight); :meth:`_PrefetchedRow.take` gives its ``(driver, buffer)``.
        Drivers without a row are absent. None when the parallel path is
        unavailable (no codec, one worker, a pool thread), the cache is
        closed or the tier cannot be read: the caller reads on demand.
        """
        conn = self.conn
        if conn is None or not drivers or not _FRAME_CODEC_AVAILABLE:
            return None
        codec = _pa_lz4_codec()
        if not _can_decompress_in_parallel(codec):
            return None
        wanted = list(dict.fromkeys(drivers))
        try:
            placeholders = ", ".join("?" for _ in wanted)
            with self._sqlite_lock:
                stored = conn.execute(
                    f"SELECT driver, rowid, length(frame) FROM {_PANDAS_DRIVER_TABLE} "
                    f"WHERE year = ? AND gp = ? AND session = ? AND driver IN ({placeholders})",
                    (year, gp, session, *wanted),
                ).fetchall()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Driver frame tier read error: %s", e)
            return None
        from collections import deque
        from concurrent.futures import Future

        located = {driver: (rowid, nbytes) for driver, rowid, nbytes in stored}
        session_key = (year, gp, session)
        handles: dict[str, _PrefetchedRow] = {}
        for driver in wanted:
            location = located.get(driver)
            if location is not None:
                args = (self, _PANDAS_DRIVER_TABLE, session_key, driver, *location, codec)
                handles[driver] = _PrefetchedRow(Future(), args)
        if not handles:
            return None
        futures = [handle.future for handle in handles.values()]
        queue = deque(handles.values())
        pool = _decompress_pool()
        try:
            for _ in range(min(_PREFETCH_LANES, len(queue))):
                pool.submit(_prefetch_lane, queue)
        except RuntimeError:  # the pool refuses work once the interpreter shuts down
            for future in futures:
                future.cancel()
            return None
        with self._reader_lock:
            closed = self._readers_closed
            if not closed:
                pid = os.getpid()
                if self._prefetch_pid != pid:  # a forked child: the parent's are not ours
                    self._prefetches, self._prefetch_pid = [], pid
                self._prefetches = [f for f in self._prefetches if not f.done()] + futures
        if closed:
            for future in futures:
                future.cancel()
            return None
        _track_prefetching_cache(self)
        return handles

    def get_telemetry_frame_laps(
        self,
        year: int,
        gp: str,
        session: str,
        drivers: list[str],
        lib: Literal["pandas", "polars"] = "pandas",
    ) -> dict[str, list[int]]:
        """The laps each driver's frame-tier row stores, without reading the blobs.

        Delphi D5: the ``laps`` column of the row (written with it since
        Pergamon P3): lap numbers in a pandas row, ``[lap, rows]`` spans in a
        polars IPC row (Naxos N2). Drivers without a row, or whose lap list is
        unreadable, are absent.
        """
        conn = self.conn
        if conn is None or not drivers or not _FRAME_CODEC_AVAILABLE:
            return {}
        table = _POLARS_IPC_TABLE if lib == "polars" else _PANDAS_DRIVER_TABLE
        wanted = list(dict.fromkeys(drivers))
        try:
            placeholders = ", ".join("?" for _ in wanted)
            with self._sqlite_lock:
                rows = conn.execute(
                    f"SELECT driver, laps FROM {table} WHERE year = ? "
                    f"AND gp = ? AND session = ? AND driver IN ({placeholders})",
                    (year, gp, session, *wanted),
                ).fetchall()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Driver frame tier laps read error: %s", e)
            return {}
        out: dict[str, list[int]] = {}
        for driver, laps_json in rows:
            if not laps_json:
                continue
            try:
                laps = json_loads(laps_json)
                if lib == "polars":
                    out[driver] = [int(lap) for lap, _rows in laps]
                else:
                    out[driver] = [int(lap) for lap in laps]
            except (TypeError, ValueError):
                logger.debug("Driver frame tier lap list unreadable: %s", driver)
        return out

    def lazy_telemetry_frame_sources(
        self,
        year: int,
        gp: str,
        session: str,
        drivers: list[str],
        frame_class: Any = None,
    ) -> dict[str, LazyDriverFrameSource]:
        """Lazy stand-ins for the drivers' rows (see :class:`LazyDriverFrameSource`).

        Keyed in ``drivers`` order (the order the laps list them): the reads
        ahead of the first lazy access follow it (Elis E5).
        """
        stored = self.get_telemetry_frame_laps(year, gp, session, drivers)
        return {
            driver: LazyDriverFrameSource(
                self, year, gp, session, driver, stored[driver], frame_class
            )
            for driver in dict.fromkeys(drivers)
            if driver in stored
        }

    def get_driver_merged_frame(
        self,
        year: int,
        gp: str,
        session: str,
        driver: str,
        laps: list[int],
        frame_class: Any = None,
        *,
        drop_repeats: bool = False,
    ) -> Any | None:
        """One frame of ``laps`` back to back from the driver's row, or None.

        ``drop_repeats``: leave out the sample each lap repeats at its boundary
        (see :func:`~tif1.core_utils.frame_codec.decode_driver_merged`).

        Pergamon P10: serves ``Laps.telemetry`` for a driver without building
        and concatenating per-lap frames. None when the tier has no row for
        the driver, the row cannot be read, or a lap is not stored in it
        (the caller falls back to per-lap frames + concat).
        """
        conn = self.conn
        if conn is None or not laps or not _FRAME_CODEC_AVAILABLE:
            return None
        try:
            with self._sqlite_lock:
                # One row stays on the main connection (Delphi D9 measured a
                # worker-thread read of a single row as no faster: the pool
                # hand-off and the first reader connection cost what the
                # main-arena page faults of one ~3.5 MB row do).
                row = conn.execute(
                    f"SELECT frame FROM {_PANDAS_DRIVER_TABLE} WHERE year = ? AND gp = ? "
                    "AND session = ? AND driver = ?",
                    (year, gp, session, driver),
                ).fetchone()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Driver frame tier read error: %s", e)
            return None
        if row is None:
            return None
        from .core_utils.frame_codec import decode_driver_merged

        try:
            for chunk in _decompress_frame_rows([(driver, row[0])], min_parallel=2):
                for _driver, raw in chunk:
                    return decode_driver_merged(
                        raw, [int(lap) for lap in laps], frame_class, drop_repeats=drop_repeats
                    )
        except (AttributeError, TypeError, ValueError) as e:
            logger.debug("Corrupt driver frame row skipped: %s: %s", driver, e)
        return None

    def _set_driver_frames(
        self, year: int, gp: str, session: str, frames: list[tuple[str, int, Any]]
    ) -> tuple[list[tuple[str, int, Any]], int]:
        """Write per-driver rows; returns ``(leftover frames, frames written)``.

        A driver's laps are merged with the laps already stored for it, so a
        partial batch never drops frames. Frames the codec cannot encode are
        handed back for the per-frame table. Per-frame rows of the laps now
        covered by a driver row are deleted (they were either the legacy
        copy of the same frame or superseded by this batch).
        """
        from .core_utils.frame_codec import decode_driver_frames, encode_driver_row

        by_driver: dict[str, dict[int, Any]] = {}
        for driver, lap, frame in frames:
            by_driver.setdefault(driver, {})[int(lap)] = frame
        leftovers: list[tuple[str, int, Any]] = []
        conn = self.conn
        if conn is None:
            return frames, 0
        existing: dict[str, bytes] = {}
        try:
            placeholders = ", ".join("?" for _ in by_driver)
            with self._sqlite_lock:
                for driver, blob in conn.execute(
                    f"SELECT driver, frame FROM {_PANDAS_DRIVER_TABLE} WHERE year = ? "
                    f"AND gp = ? AND session = ? AND driver IN ({placeholders})",
                    (year, gp, session, *by_driver),
                ).fetchall():
                    existing[driver] = bytes(blob)
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Driver frame tier merge read skipped: %s", e)
            existing = {}
        rows: list[list[Any]] = []
        covered: list[tuple[str, int]] = []
        written = 0
        # Pergamon Q13: python-lz4 releases the GIL while compressing, so each
        # driver blob is compressed on a small pool as soon as it is encoded and
        # overlaps the (GIL-bound) encode of the next driver; the serial
        # compress was ~36 ms of the 1452-frame write.
        pool = _frame_compress_pool(len(by_driver))
        try:
            with _suspend_gc():
                for driver, lap_frames in by_driver.items():
                    merged = dict(lap_frames)
                    if driver in existing:
                        try:
                            stored = decode_driver_frames(_decompress_frame_blob(existing[driver]))
                        except (*_ZSTD_ERRORS, AttributeError, RuntimeError, TypeError, ValueError):
                            stored = {}  # unreadable row: rewrite it from this batch
                        for lap, frame in stored.items():
                            merged.setdefault(int(lap), frame)
                    prefix, blob, unsupported = encode_driver_row(list(merged.items()))
                    unsupported_laps = {lap for lap, _ in unsupported}
                    if unsupported:
                        leftovers.extend(
                            (driver, lap, frame)
                            for lap, frame in lap_frames.items()
                            if lap in unsupported_laps
                        )
                    if blob is None:
                        continue
                    stored_laps = [lap for lap in merged if lap not in unsupported_laps]
                    compressed: Any = None
                    if pool is not None:
                        try:
                            compressed = pool.submit(_compress_driver_row, prefix, blob)
                        except RuntimeError:
                            # Interpreter shutdown: concurrent.futures refuses new
                            # work before the exit hook joins this writer, so a
                            # script that ends right after a load would lose its
                            # frames. Compressing inline still completes the write.
                            compressed = None
                    if compressed is None:
                        compressed = _compress_driver_row(prefix, blob)
                    rows.append(
                        [
                            year,
                            gp,
                            session,
                            driver,
                            json_dumps_bytes(sorted(stored_laps)).decode("utf-8"),
                            compressed,
                        ]
                    )
                    covered.extend((driver, lap) for lap in stored_laps)
                    written += sum(1 for lap in lap_frames if lap in stored_laps)
            if pool is not None:
                for row in rows:
                    if not isinstance(row[5], bytes | bytearray):  # a pending Future
                        row[5] = row[5].result()
        finally:
            if pool is not None:
                pool.shutdown(wait=True, cancel_futures=True)
        if rows:
            try:
                with self._sqlite_lock:
                    conn.executemany(
                        f"INSERT OR REPLACE INTO {_PANDAS_DRIVER_TABLE} VALUES (?, ?, ?, ?, ?, ?)",
                        rows,
                    )
                    if covered:
                        conn.executemany(
                            "DELETE FROM telemetry_frames WHERE year = ? AND gp = ? "
                            "AND session = ? AND driver = ? AND lap = ?",
                            [(year, gp, session, driver, lap) for driver, lap in covered],
                        )
                    self._pending_writes += len(rows)
                    self._commit_if_needed()
            except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
                logger.debug("Driver frame tier write skipped: %s", e)
                self._abandon_failed_write()
                return frames, 0
        return leftovers, written

    # -- polars per-driver Arrow IPC frame tier (Thebes TH8) ----------------

    def _get_polars_ipc_frames(
        self, year: int, gp: str, session: str, driver_laps: list[tuple[str, int]]
    ) -> dict[tuple[str, int], Any]:
        """Serve polars frames from the per-driver IPC rows (missing refs are absent)."""
        wanted: dict[str, set[int]] = {}
        for driver, lap in driver_laps:
            wanted.setdefault(driver, set()).add(lap)
        results: dict[tuple[str, int], Any] = {}
        conn = self.conn
        if conn is None:
            return results
        import polars as pl
        from polars.exceptions import PolarsError

        # Pergamon P4: the IPC blobs are read in worker threads (the readers
        # release the GIL: 15.5 -> 9.6 ms for 22 driver blobs with pyarrow)
        # and converted to polars ONCE from the concatenated table (10 ms)
        # instead of once per driver (25 ms); a driver's laps are then slices
        # at a global offset. This is pyarrow's path only: polars' reader gives
        # each driver's own frame, and its laps are cut from that (Nemea NF4,
        # _cut_polars_laps). A blob that fails to read or whose schema
        # differs from the others is converted on its own (its laps are still
        # served).
        # Pergamon Q6: each row is handed to the pool as soon as the cursor
        # yields it (the IPC reads overlap the rest of the SQL fetch), and a
        # worker reads its blob single-threaded: the pool already spreads the
        # drivers over the cores, pyarrow's own per-column pool on top only
        # oversubscribes (and is spun up cold on the first warm read).
        # Delphi D3: polars' own reader when pyarrow is not already imported.
        # pyarrow reads a 4 MB driver row in ~6 ms where polars needs ~13
        # (it copies the buffers), but its import costs ~27 ms on a fresh
        # process: one driver's row is 13 ms instead of 34, and the 20 rows of
        # a race 42 ms instead of 49 pooled. Once pyarrow is resident (a
        # pandas session) its reader is the faster one.
        # Elis E6: polars' reader is the extension's eager stream reader
        # (``_read_polars_ipc_row``): ~9 ms for that row, no query plan.
        # Mycenae M11: so does the pooled read, whose workers fetch their row
        # themselves (``_read_polars_tier_row``; a race's 20 rows: 118 -> 77
        # ms, fresh process). With rows handed over by this thread's cursor
        # the stream reader loses to ``pl.read_ipc`` (E6), which starts
        # polars' async engine: 64 more threads on 32 CPUs.
        parallel = THREADS_AVAILABLE and len(wanted) >= 4 and (os.cpu_count() or 1) > 1
        use_arrow = _ipc_reader_prefers_arrow()
        if use_arrow:
            import pyarrow as pa
            import pyarrow.ipc as pa_ipc

            read_options = pa_ipc.IpcReadOptions(use_threads=not parallel)
            arrow_pool = _pa_system_pool()

            def _read(row: tuple[Any, ...]) -> tuple[Any, ...]:
                driver, laps_json, blob = row
                try:
                    reader = pa_ipc.open_file(
                        pa.BufferReader(bytes(blob)), options=read_options, memory_pool=arrow_pool
                    )
                    table = reader.read_all()
                    return driver, json_loads(laps_json), table, table.num_rows, None
                except (TypeError, ValueError, OSError, _arrow_error()) as e:
                    return driver, None, None, 0, e

        else:

            def _read(row: tuple[Any, ...]) -> tuple[Any, ...]:
                driver, laps_json, blob = row
                try:
                    frame = _read_polars_ipc_row(bytes(blob))
                    return driver, json_loads(laps_json), frame, frame.height, None
                except (TypeError, ValueError, OSError, PolarsError) as e:
                    return driver, None, None, 0, e

        where = (
            f"FROM {_POLARS_IPC_TABLE} WHERE year = ? AND gp = ? AND session = ? "
            f"AND driver IN ({', '.join('?' for _ in wanted)})"
        )
        query = f"SELECT driver, laps, frame {where}"
        params = (year, gp, session, *wanted)
        read_rows: list[tuple[Any, ...]]
        try:
            if parallel:
                from concurrent.futures import ThreadPoolExecutor

                # Nemea NF4: more stream readers than CPUs only add page faults
                # (4 CPUs, 8 -> 4 workers: 65 -> 53 ms).
                workers = _PARALLEL_DECOMPRESS_MAX_WORKERS if use_arrow else _decompress_workers()
                with ThreadPoolExecutor(max_workers=min(workers, len(wanted))) as pool:
                    if use_arrow:
                        with self._sqlite_lock:
                            futures = [
                                pool.submit(_read, row) for row in conn.execute(query, params)
                            ]
                    else:
                        with self._sqlite_lock:
                            stored = conn.execute(
                                f"SELECT driver, rowid, length(frame) {where}", params
                            ).fetchall()
                        futures = [
                            pool.submit(_read_polars_tier_row, self, params[:3], row)
                            for row in stored
                        ]
                    # Nemea NF4: this thread cuts a driver's laps from its own
                    # frame while the workers decode the next rows. Slices of
                    # the concatenated frame had to wait for the last row, and
                    # ``pl.concat`` started polars' thread pool (one thread
                    # per CPU). Arrow tables are converted together below (P4).
                    resolved = (future.result() for future in futures)
                    read_rows = [
                        row if use_arrow else _cut_polars_laps(row, wanted) for row in resolved
                    ]
            else:
                with self._sqlite_lock:
                    rows = conn.execute(query, params).fetchall()
                read_rows = [_read(row) for row in rows]
                if not use_arrow:
                    read_rows = [_cut_polars_laps(row, wanted) for row in read_rows]
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.warning("Polars frame tier read error: %s", e)
            return results
        if not read_rows:
            return results

        groups: dict[Any, list[tuple[Any, ...]]] = {}
        unread: list[Any] = []
        for driver, lap_spans, table, height, error in read_rows:
            if error is not None:
                if isinstance(error, sqlite3.Error):
                    unread.append(driver)
                    read_error = error
                else:
                    logger.debug("Corrupt polars frame row skipped: %s: %s", driver, error)
                continue
            key = table.schema if use_arrow else tuple(table.schema.items())
            groups.setdefault(key, []).append((driver, lap_spans, table, height))
        if unread:
            logger.warning("Polars frame tier read error: %s: %s", ", ".join(unread), read_error)
        for schema_rows in groups.values():
            if not use_arrow:  # cut already
                for _driver, laps, _frame, _height in schema_rows:
                    results.update(laps)
                continue
            try:
                tables = [table for _, _, table, _ in schema_rows]
                # Q6: no rechunk. Every driver blob is one record batch, so a
                # lap slice never crosses a chunk boundary and each lap frame
                # is still single-chunk; rechunking only copied ~100 MB.
                combined = pl.from_arrow(
                    pa.concat_tables(tables) if len(tables) > 1 else tables[0], rechunk=False
                )
                offset = 0
                for driver, lap_spans, _table, height in schema_rows:
                    base = offset
                    for raw_lap, raw_rows in lap_spans:
                        lap, n_rows = int(raw_lap), int(raw_rows)
                        if lap in wanted[driver]:
                            results[(driver, lap)] = combined.slice(offset, n_rows)
                        offset += n_rows
                    if offset - base != height:
                        raise ValueError("lap spans do not cover the driver frame")
            except (PolarsError, TypeError, ValueError, OSError, _arrow_error()) as e:
                for driver, _spans, _table, _height in schema_rows:
                    logger.debug("Corrupt polars frame row skipped: %s: %s", driver, e)
                    for lap in wanted[driver]:
                        results.pop((driver, lap), None)
        return results

    def get_polars_rows(
        self, year: int, gp: str, session: str, drivers: list[str]
    ) -> dict[str, PolarsRowSource]:
        """The whole IPC rows of ``drivers`` (Nemea FL2); two or more are read in worker threads.

        A driver without a row, or with a damaged one, is absent: the caller
        goes through :meth:`get_telemetry_frames_batch`, which decides and
        logs. Empty as well where that method reads another way: pyarrow is
        imported, no threads, a forked child (the reader connections are the
        parent's).
        """
        conn = self.conn
        if (
            conn is None
            or not _FRAME_CODEC_AVAILABLE
            or not THREADS_AVAILABLE
            or self._connection_pid != os.getpid()
            or _ipc_reader_prefers_arrow()
        ):
            return {}
        key = (year, gp, session)
        try:
            with self._sqlite_lock:
                stored = conn.execute(
                    f"SELECT driver, rowid, length(frame) FROM {_POLARS_IPC_TABLE} WHERE year = ? "
                    f"AND gp = ? AND session = ? AND driver IN ({', '.join('?' for _ in drivers)})",
                    (*key, *drivers),
                ).fetchall()
            workers = min(_decompress_workers(), len(stored))
            if workers > 1:
                from concurrent.futures import ThreadPoolExecutor

                with ThreadPoolExecutor(max_workers=workers) as pool:
                    rows = list(pool.map(lambda row: _read_polars_tier_row(self, key, row), stored))
            else:
                rows = [_read_polars_tier_row(self, key, row) for row in stored]
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Polars driver rows unreadable: %s", e)
            return {}
        sources: dict[str, PolarsRowSource] = {}
        for driver, spans, frame, _height, error in rows:
            if error is None:
                with contextlib.suppress(TypeError, ValueError):
                    sources[driver] = PolarsRowSource(
                        driver, [(int(lap), int(count)) for lap, count in spans], frame
                    )
        return sources

    def _set_polars_ipc_frames(
        self, year: int, gp: str, session: str, frames: list[tuple[str, int, Any]]
    ) -> tuple[list[tuple[str, int, Any]], int]:
        """Write per-driver IPC rows; returns ``(leftover frames, frames written)``.

        A driver's laps are merged with the laps already stored for it, so a
        partial batch never drops frames. Drivers whose laps do not share one
        schema are handed back to the per-frame pickle path.
        """
        import polars as pl
        from polars.exceptions import PolarsError

        by_driver: dict[str, dict[int, Any]] = {}
        for driver, lap, frame in frames:
            by_driver.setdefault(driver, {})[int(lap)] = frame
        leftovers: list[tuple[str, int, Any]] = []
        existing: dict[str, tuple[list, bytes]] = {}
        conn = self.conn
        if conn is None:
            return frames, 0
        try:
            placeholders = ", ".join("?" for _ in by_driver)
            with self._sqlite_lock:
                for driver, laps_json, blob in conn.execute(
                    f"SELECT driver, laps, frame FROM {_POLARS_IPC_TABLE} WHERE year = ? "
                    f"AND gp = ? AND session = ? AND driver IN ({placeholders})",
                    (year, gp, session, *by_driver),
                ).fetchall():
                    existing[driver] = (json_loads(laps_json), bytes(blob))
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Polars frame tier merge read skipped: %s", e)
            existing = {}
        rows: list[tuple[Any, ...]] = []
        written = 0
        for driver, lap_frames in by_driver.items():
            merged = dict(lap_frames)
            if driver in existing:
                try:
                    spans, blob = existing[driver]
                    # pyarrow only where it is resident (Mycenae M12).
                    prefers_arrow = _ipc_reader_prefers_arrow()
                    stored = (_read_polars_ipc if prefers_arrow else _read_polars_ipc_row)(blob)
                    offset = 0
                    for lap, n_rows in spans:
                        if int(lap) not in merged:
                            merged[int(lap)] = stored.slice(offset, int(n_rows))
                        offset += int(n_rows)
                except (PolarsError, TypeError, ValueError, OSError, _arrow_error()):
                    pass  # unreadable row: rewrite it from this batch
            ordered = [merged[lap] for lap in sorted(merged)]
            schema = ordered[0].schema
            if any(f.schema != schema for f in ordered[1:]):
                leftovers.extend((driver, lap, frame) for lap, frame in lap_frames.items())
                continue
            try:
                driver_frame = pl.concat(ordered, how="vertical", rechunk=True)
                blob = _write_polars_ipc(driver_frame)
            except (PolarsError, TypeError, ValueError, _arrow_error()) as e:
                logger.debug("Polars IPC encode failed for %s: %s", driver, e)
                leftovers.extend((driver, lap, frame) for lap, frame in lap_frames.items())
                continue
            spans_json = json_dumps_bytes([[lap, len(merged[lap])] for lap in sorted(merged)])
            rows.append((year, gp, session, driver, spans_json.decode("utf-8"), blob))
            written += len(lap_frames)
        if rows:
            try:
                with self._sqlite_lock:
                    conn.executemany(
                        f"INSERT OR REPLACE INTO {_POLARS_IPC_TABLE} VALUES (?, ?, ?, ?, ?, ?)",
                        rows,
                    )
                    self._pending_writes += len(rows)
                    self._commit_if_needed()
            except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
                logger.debug("Polars frame tier write skipped: %s", e)
                self._abandon_failed_write()
                return frames, 0
        return leftovers, written

    def get_laps_frame(
        self,
        year: int,
        gp: str,
        session: str,
        lib: Literal["pandas", "polars"] = "pandas",
    ) -> Any:
        """Read the materialized processed-laps DataFrame (KR-1 tier).

        Returns:
            The unpickled pandas DataFrame, or None on a miss / corrupt row /
            foreign-backend row (the caller falls back to the payload path).
        """
        if self.conn is None or not _FRAME_CODEC_AVAILABLE:
            return None
        table = _LAPS_FRAME_TABLES.get(lib, "laps_frames")
        try:
            with self._sqlite_lock:
                row = self.conn.execute(
                    f"SELECT frame FROM {table} WHERE year = ? AND gp = ? AND session = ?",
                    (year, gp, session),
                ).fetchone()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Laps frame read error: %s", e)
            return None
        if row is None:
            return None
        try:
            # Same blob format and trust model as the telemetry frame tier:
            # unpickling trusts the 0o700 user-local cache dir; a corrupt or
            # foreign blob degrades to a tier miss, never a crash.
            with _suspend_gc():
                frame = pickle.loads(_decompress_frame_blob(row[0]))
            if not hasattr(frame, "_df" if lib == "polars" else "_mgr"):
                raise TypeError("foreign frame object")
            return frame
        except (
            AttributeError,
            EOFError,
            ImportError,
            IndexError,
            OSError,
            OverflowError,
            RuntimeError,
            TypeError,
            ValueError,
            pickle.UnpicklingError,
            *_ZSTD_ERRORS,
        ):
            logger.debug("Corrupt laps frame row skipped: %s/%s/%s", year, gp, session)
            return None

    def set_laps_frame(
        self,
        year: int,
        gp: str,
        session: str,
        frame: Any,
        lib: Literal["pandas", "polars"] = "pandas",
    ) -> int:
        """Materialize the processed laps DataFrame in the KR-1 tier.

        Returns:
            Number of rows written (0 when the tier is unavailable).
        """
        if self.conn is None or self.read_only or not _FRAME_CODEC_AVAILABLE:
            return 0
        table = _LAPS_FRAME_TABLES.get(lib, "laps_frames")
        try:
            with self._sqlite_lock:
                with _suspend_gc():
                    blob = _compress_frame_blob(pickle.dumps(frame, protocol=5))
                    self.conn.execute(
                        f"INSERT OR REPLACE INTO {table} VALUES (?, ?, ?, ?)",
                        (year, gp, session, blob),
                    )
                self._pending_writes += 1
                self._commit_if_needed()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Laps frame write skipped: %s", e)
            self._abandon_failed_write()
            return 0
        return 1

    def _set_telemetry(
        self, year: int, gp: str, session: str, driver: str, lap: int, data: Any
    ) -> None:
        """Set cached telemetry data (thread-safe); core of ``set_telemetry``."""
        if self.conn is None or self.read_only:
            return
        try:
            blob = json_dumps_bytes(data)
            cache_key = (year, gp, session, driver, lap)

            # Update memory cache first (fast operation, <1ms); plain blob.
            # Parsed tier is read-through: drop any parsed entry on write.
            self._memory_telemetry_cache.set(cache_key, blob)
            self._parsed_telemetry_cache.pop(cache_key, None)

            # Then update SQLite (slower operation); compressed when large.
            with self._sqlite_lock:
                self.conn.execute(
                    "INSERT OR REPLACE INTO telemetry_cache VALUES (?, ?, ?, ?, ?, ?)",
                    (*cache_key, _encode_sqlite_value(blob)),
                )
                self._pending_writes += 1
                self._commit_if_needed()

            logger.debug("Telemetry cached: %s/%s/%s/%s/%s", year, gp, session, driver, lap)
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Telemetry cache write skipped: %s", e)
            self._abandon_failed_write()

    def set_telemetry(
        self, year: int, gp: str, session: str, driver: str, lap: int, data: Any
    ) -> None:
        """Set cached telemetry data (thread-safe).

        Optimized to update memory cache first (fast, <1ms) before SQLite (slower).
        This ensures minimal lock duration for memory operations.
        Thin wrapper over ``set_entry("telemetry", (year, gp, session, driver, lap), data)``.
        """
        self.set_entry("telemetry", (year, gp, session, driver, lap), data)

    async def set_telemetry_async(
        self, year: int, gp: str, session: str, driver: str, lap: int, data: Any
    ) -> None:
        """Set cached telemetry data asynchronously."""
        import asyncio  # lazy: only async/network paths need it

        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None, self.set_telemetry, year, gp, session, driver, lap, data
        )

    def set_telemetry_file(
        self, year: int, gp: str, session: str, driver: str, first_lap: int, body: bytes
    ) -> None:
        """Store a columnar telemetry file as downloaded (thread-safe; Paros P3).

        The row answers the payload tier's readers for every lap of the file
        that has no row of its own (:meth:`get_telemetry`,
        :meth:`iter_telemetry_batch`).

        Args:
            year: Season year
            gp: Grand Prix identifier
            session: Session type
            driver: Driver code
            first_lap: First lap number of the file (1, 11, 21, ...)
            body: The file's bytes
        """
        if self.conn is None or self.read_only:
            return
        try:
            with self._sqlite_lock:
                self.conn.execute(
                    f"INSERT OR REPLACE INTO {_TELEMETRY_FILES_TABLE} VALUES (?, ?, ?, ?, ?, ?)",
                    (year, gp, session, driver, int(first_lap), bytes(body)),
                )
                self._pending_writes += 1
                self._commit_if_needed()
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Telemetry file cache write skipped: %s", e)
            self._abandon_failed_write()

    def keep_lap_rows(
        self, year: int, gp: str, session: str, driver_laps: Iterable[tuple[str, int]]
    ) -> int:
        """Write a payload row for each lap of ``driver_laps`` that only a stored file holds.

        Paros P3: a polars process without numpy reads a lone lap from its
        payload row with orjson (Elis E6); a stored ``tel.v3`` body needs
        numpy to decode. The cold process keeps rows for the laps a script
        reads alone, the drivers' fastest laps (~20 of a race's ~1,130).
        Laps with a row of their own, or without a stored file, are skipped.
        Returns the number of rows written.
        """
        if self.conn is None or self.read_only:
            return 0
        written = 0
        try:
            for driver, lap in driver_laps:
                with self._sqlite_lock:
                    has_row = self.conn.execute(
                        "SELECT 1 FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ? "
                        "AND driver = ? AND lap = ?",
                        (year, gp, session, driver, lap),
                    ).fetchone()
                if has_row is not None:
                    continue
                tel = self._telemetry_from_file(year, gp, session, driver, lap)
                if tel:
                    self._set_telemetry(year, gp, session, driver, lap, tel)
                    written += 1
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug("Telemetry lap rows skipped: %s", e)
        return written

    def has_session_data(self, year: int, gp: str, session: str) -> bool:
        """Return True when JSON or telemetry cache contains entries for a session.

        Keys are stored with the URL-encoded event and session names, so both
        spellings are accepted (``"Monaco Grand Prix"`` and ``"Monaco%20Grand%20Prix"``).
        """
        if self.conn is None:
            return False

        gp = quote(unquote(gp), safe="")
        session = quote(unquote(session), safe="")
        prefix = f"{year}/{gp}/{session}/"
        try:
            # Check memory cache first (lock-free read)
            if any(str(key).startswith(prefix) for key in self._memory_cache):
                return True

            # Check SQLite with appropriate lock
            with self._sqlite_lock:
                cache_hit = self.conn.execute(
                    "SELECT 1 FROM cache WHERE key LIKE ? LIMIT 1",
                    (f"{prefix}%",),
                ).fetchone()
                if cache_hit is not None:
                    return True

                telemetry_hit = self.conn.execute(
                    "SELECT 1 FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ? LIMIT 1",
                    (year, gp, session),
                ).fetchone()
                if telemetry_hit is None:
                    telemetry_hit = self.conn.execute(
                        f"SELECT 1 FROM {_TELEMETRY_FILES_TABLE} WHERE year = ? AND gp = ? "
                        "AND session = ? LIMIT 1",
                        (year, gp, session),
                    ).fetchone()
                return telemetry_hit is not None
        except (RuntimeError, TypeError, ValueError, sqlite3.Error) as e:
            logger.debug(
                "Session cache availability probe failed for %s/%s/%s: %s",
                year,
                gp,
                session,
                e,
            )
            # Default to True on probe failures to preserve cache-read behavior.
            return True

    def has_json_entry(self, key: str) -> bool:
        """Return True when the JSON tier holds ``key`` (a primary-key probe, nothing decoded)."""
        if self.conn is None:
            return False
        if key in self._parsed_cache or key in self._memory_cache:
            return True
        try:
            with self._sqlite_lock:
                row = self.conn.execute("SELECT 1 FROM cache WHERE key = ?", (key,)).fetchone()
        except (RuntimeError, sqlite3.Error) as e:
            logger.debug("Cache key probe failed for %s: %s", key, e)
            return False
        return row is not None

    def clear(self) -> None:
        """Clear all cached data."""
        # Ithome U5: join pending background frame writers first so a
        # post-return write cannot re-insert rows after the wipe.
        _join_frame_writers()
        if self.conn is None or self.read_only:
            logger.warning("Cannot clear cache (no connection or read-only mode)")
            return

        # Acquire both locks to ensure consistency
        with self._sqlite_lock:
            self.conn.execute("DELETE FROM cache")
            self.conn.execute("DELETE FROM telemetry_cache")
            self.conn.execute(f"DELETE FROM {_TELEMETRY_FILES_TABLE}")
            self._telemetry_epoch += 1
            for frame_table in _ALL_FRAME_TABLES:
                self.conn.execute(f"DELETE FROM {frame_table}")
            for laps_table in _LAPS_FRAME_TABLES.values():
                self.conn.execute(f"DELETE FROM {laps_table}")
            self.conn.execute("DELETE FROM missing_payloads")
            self.conn.commit()
            self._pending_writes = 0

        with self._memory_cache_lock:
            self._memory_cache.clear()
            self._memory_telemetry_cache.clear()
            self._parsed_cache.clear()
            self._parsed_telemetry_cache.clear()
            if self._missing_payloads is not None:
                self._missing_payloads.clear()

        logger.info("Cache cleared")

    def close(self) -> None:
        """Close database connection."""
        # Ithome U5: background frame writers must complete before the
        # connection closes (atexit calls this), or their writes would be
        # dropped mid-flight.
        _join_frame_writers()
        self._release_resources()

        # A closed global instance would otherwise keep being handed out by
        # get_cache(), silently dropping every later read and write.
        global _cache
        with _cache_lock:
            if _cache is self:
                _cache = None

    def _release_resources(self) -> None:
        """Close the connection and drop the memory tiers (this instance only).

        Takes only this instance's own locks, so it is safe from ``__del__``:
        a finalizer runs on whichever thread triggered GC, possibly one that
        already holds the module-level ``_cache_lock`` (inside ``get_cache()``)
        or is a frame-writer thread, and must never block on either.
        """
        # Acquire both locks to ensure clean shutdown.
        # Snapshot `self.conn` inside the sqlite lock so concurrent close() calls
        # cannot race into `None.close()`.
        self._close_readers()
        with self._sqlite_lock:
            conn = self.conn
            if conn is not None:
                try:
                    self._commit_if_needed(force=True)
                    conn.close()
                except (OSError, RuntimeError, sqlite3.Error) as e:
                    logger.warning("Error closing cache connection: %s", e)
                finally:
                    self.conn = None

        with self._memory_cache_lock:
            self._memory_cache.clear()
            self._memory_telemetry_cache.clear()
            self._parsed_cache.clear()
            self._parsed_telemetry_cache.clear()

        if conn is not None:
            logger.debug("Cache connection closed")

    def __del__(self):
        """Destructor to ensure connection is closed.

        Unregistering from ``_cache`` and joining frame writers are not needed
        here (an instance still held by ``_cache`` or by a running writer is
        reachable, so it is never finalized) and would risk a GC-time deadlock.
        """
        if os is None:  # The interpreter is ending and has cleared this module.
            return  # ``_cleanup_cache`` has committed the process' cache before that.
        self._release_resources()


_cache = None
_cache_lock = threading.Lock()

# Ithome U5: post-return background frame-tier writes. fetch_all returns as
# soon as frames are assembled; the bulk tier write runs in a daemon thread
# and is joined by close()/invalidate() so the connection never closes (nor a
# clear wipes rows) under a live writer. A writer registered after close
# finds conn=None and drops out via the existing set_telemetry_frames_batch
# guard.
_frame_writers: list[threading.Thread] = []
_frame_writers_lock = threading.Lock()


def register_frame_writer(write_fn) -> None:
    """Start a daemon frame-tier writer thread and register it for joining.

    Without threads (Pyodide) the write runs inline before returning; the
    callers hold no lock at that point, and the frame tier is complete the
    moment the load returns.
    """
    if not THREADS_AVAILABLE:
        write_fn()
        return
    thread = threading.Thread(target=write_fn, name="tif1-frame-write", daemon=True)
    with _frame_writers_lock:
        _frame_writers.append(thread)
    thread.start()


def _join_frame_writers() -> None:
    """Wait for registered frame writers (close/invalidate paths)."""
    with _frame_writers_lock:
        writers = list(_frame_writers)
        _frame_writers.clear()
    for writer in writers:
        if writer.is_alive():
            writer.join()


def get_cache() -> Cache:
    """Get global cache instance (lazy initialization, thread-safe)."""
    global _cache
    if _cache is not None:
        return _cache

    with _cache_lock:
        if _cache is None:
            _cache = Cache() if _forked_parent is None else _open_after_fork(_forked_parent)
        return _cache


# The parent's caches in a forked child, which opens its own (SQLite
# connections must not cross a fork): held so that no finalizer closes a
# connection the parent still uses.
_inherited_caches: list[Cache] = []
# The process' cache at the fork this process came from: its first cache
# access opens the same directory (``_after_fork_in_child``).
_forked_parent: Cache | None = None


def _open_after_fork(parent: Cache) -> Cache:
    """A forked child's own cache on the directory of its parent's.

    It commits every write: the workers of a pool share the one write lock of
    the file, and a pool ends them without their exit hooks.
    """
    global _forked_parent
    _forked_parent = None
    own = Cache(parent.cache_dir)
    own._commit_interval = 1
    return own


def hand_over_cache() -> str | None:
    """The directory of the open cache, its pending writes committed (``Session`` pickling).

    The process that unpickles the session then reads the rows this one just
    wrote. ``None`` when no cache is open.
    """
    cache = _cache if _cache is not None else _forked_parent
    if not isinstance(cache, Cache) or cache.conn is None:
        return None
    if cache._connection_pid == os.getpid():
        try:
            cache.flush()
        except sqlite3.Error as e:
            logger.debug("Cache flush before pickling failed: %s", e)
    return str(cache.cache_dir)


def adopt_cache(cache_dir: str) -> None:
    """Prepare this process' cache for a session pickled by a process that used ``cache_dir``.

    A process with an open cache keeps it, except a forked child: SQLite
    connections must not cross a fork, so it opens its own. A new process
    whose cache directory was not configured opens ``cache_dir`` when that
    holds a cache: a directory set in code (``Cache.enable_cache(path)``) is
    unknown to a spawned worker, which would fetch everything again. A cache
    opened here commits every write: workers share the one write lock of the
    file, and a pool ends its workers without their exit hooks.
    """
    global _cache
    from .config import _default_cache_dir, get_config

    with _cache_lock:
        cache = _cache
        if cache is not None:
            if isinstance(cache, Cache) and cache._connection_pid not in (None, os.getpid()):
                _inherited_caches.append(cache)
                _cache = _open_after_fork(cache)
            return
        if _forked_parent is not None:
            _cache = _open_after_fork(_forked_parent)
            return
        default = str(_default_cache_dir())
        if (
            cache_dir != default
            and str(get_config().get("cache_dir") or default) == default
            and (Path(cache_dir) / "cache.sqlite").is_file()
        ):
            _cache = Cache(Path(cache_dir))
            _cache._commit_interval = 1


# Longest wait of a fork for the cache: another thread may hold ``_sqlite_lock``
# and wait for a lock that this fork holds (``concurrent.futures`` takes its own
# before every fork), or for the write lock of another process.
_FORK_LOCK_WAIT_S = 0.5
# ``cache``: the one whose lock the forking thread holds. Per thread, two can fork at once.
_fork_hold = threading.local()


def _commit_before_fork() -> None:
    """Commit the open cache and hold it still while the process forks.

    SQLite keeps lock state per process and file. A child forked inside a
    write transaction inherits a write lock that nobody releases, and each of
    its own writes waits for the whole ``sqlite_timeout``. When the lock is not
    free in time the fork goes on without it.
    """
    _fork_hold.cache = None
    cache = _cache
    if not isinstance(cache, Cache) or cache._connection_pid != os.getpid():
        return
    if not cache._sqlite_lock.acquire(timeout=_FORK_LOCK_WAIT_S):
        return
    _fork_hold.cache = cache
    try:
        cache._commit_if_needed(force=True)
    except sqlite3.Error as e:
        logger.debug("Cache commit before a fork failed: %s", e)


def _release_after_fork() -> None:
    held, _fork_hold.cache = getattr(_fork_hold, "cache", None), None
    if held is not None:
        held._sqlite_lock.release()


def _after_fork_in_child() -> None:
    """Leave the parent its cache; forget its writers and the locks its threads hold."""
    global _cache, _cache_lock, _forked_parent, _frame_writers_lock
    _release_after_fork()
    _cache_lock = threading.Lock()
    _frame_writers_lock = threading.Lock()
    _frame_writers.clear()
    cache = _cache
    if isinstance(cache, Cache) and cache._connection_pid not in (None, os.getpid()):
        _inherited_caches.append(cache)
        _forked_parent, _cache = cache, None


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_commit_before_fork,
        after_in_parent=_release_after_fork,
        after_in_child=_after_fork_in_child,
    )


def _cleanup_cache() -> None:
    """Cleanup global cache on exit."""
    global _cache
    if _cache is not None:
        _cache.close()
        _cache = None


atexit.register(_cleanup_cache)
