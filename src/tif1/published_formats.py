"""Which sessions have the new file formats (Paros P7).

A season's data repository announces its session bundles (``session.v1.bin``)
and its columnar telemetry files (``tel.v3``) in one small file at its root,
``formats.v1.json``::

    {"format": 1, "built_at": 1766630000.0,
     "sessions": {"Bahrain Grand Prix/Race": ["session.v1", "tel.v3"]}}

A session's entry lists a format once every file of that format is published
for it. A reader ignores names it does not know, so a later format (``tel.v4``,
``session.v2``) is announced in the same file.

With ``session_bundle`` and ``telemetry_columnar`` left at their default
(None: automatic), a reader asks for a format's files only for a session the
index lists (:func:`announced`), or whose season is in :data:`COMPLETE_SEASONS`.
Seasons before :data:`FIRST_INDEXED_SEASON` do not change any more: they are
announced there, in a release, and their index is never asked for. For the
later ones a reader never asks for the index by itself and never
waits for it: the first wave of a cold ``get_session`` fetches it beside
today's two files (:func:`first_wave_urls`), on a connection of its own, and
the answer is taken on that thread (:func:`_on_index`), which also starts the
session's bundle when the index lists it. Until the answer is there, and
without one (a transport failure, an unreadable file), no format is
announced and the files of today answer.

The answer is kept for the process and in the cache's JSON tier
(``formats/{year}``), so the next cold session of the season knows before its
first request: an announced bundle then replaces the two files in the first
wave, and a session without the files costs no request. An entry is final once
it lists every format this process could use (files are not unpublished).
Else the index is asked again after :data:`TTL_HOURS`, and a season without an
index after :data:`MISSING_TTL_HOURS`.

True and False for the two options are as before: always ask (a missing file
costs one failed request per session) and never ask.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from functools import partial
from typing import Any
from urllib.parse import unquote

from .core_utils.constants import COLUMNAR_FORMAT_VERSION
from .core_utils.runtime import renew_locks_after_fork

logger = logging.getLogger(__name__)

INDEX_FORMAT = 1
#: The index at the root of a season's repository.
INDEX_FILE = f"formats.v{INDEX_FORMAT}.json"
#: The names of the two formats in a session's entry.
SESSION_BUNDLE = "session.v1"
COLUMNAR_TELEMETRY = f"tel.v{COLUMNAR_FORMAT_VERSION}"
#: Seasons whose repository holds a format for every session -> those formats.
#: Fill it once a season is published completely: a session without the files
#: then costs one failed request. It saves the request for the index, which a
#: cold start does not get for free (14 pairs per arm: 24 of 56 won, 31 of 56
#: for the control against itself).
COMPLETE_SEASONS: dict[int, frozenset[str]] = {
    year: frozenset({SESSION_BUNDLE, COLUMNAR_TELEMETRY}) for year in range(2018, 2027)
}
#: The first season whose index is asked for.
FIRST_INDEXED_SEASON = 2026
#: Hours after which an index that lacks a format for the session is asked again.
TTL_HOURS = 6.0
#: The same for a season whose repository has no index (a 404).
MISSING_TTL_HOURS = 24.0

_Sessions = dict[str, frozenset[str]]
_NOTHING: tuple[float, _Sessions | None] = (0.0, None)

_lock = threading.Lock()
#: year -> (fetched_at, sessions) as this process knows it. ``sessions`` None:
#: the repository has no index; ``fetched_at`` 0.0: nothing is known.
_years: dict[int, tuple[float, _Sessions | None]] = {}
#: (gp, session) as tif1 spells them (URL-encoded or not) -> the index's key.
_keys: dict[tuple[str, str], str] = {}
#: Years whose index this process asked for, or did not need to.
_asked: set[int] = set()

renew_locks_after_fork(globals(), "_lock")


def switch(config: Any, key: str) -> bool | None:
    """The value of ``session_bundle`` / ``telemetry_columnar``: True, False or None (automatic).

    ``"auto"`` (any case) is None, the strings of ``TIF1_*`` booleans are read
    as there (a ``.tif1rc`` or ``config.set`` may hold them); any other value
    is its truth value.
    """
    value = config.get(key)
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip().lower()
        if text == "auto":
            return None
        if text in ("0", "false", "no", "off", ""):
            return False
    return bool(value)


def encode_index(sessions: Mapping[str, Iterable[str]], *, built_at: float | None = None) -> bytes:
    """The bytes of ``formats.v1.json`` for ``{"{gp}/{session}": formats}`` (the data pipeline)."""
    from .core_utils.json_codec import codec

    return codec.dumps(
        {
            "format": INDEX_FORMAT,
            "built_at": time.time() if built_at is None else built_at,
            "sessions": {name: sorted(set(sessions[name])) for name in sorted(sessions)},
        }
    )


def decode_index(body: bytes) -> _Sessions:
    """``{"{gp}/{session}": formats}`` of an index file.

    Raises:
        ValueError: Not an index of this format.
    """
    from .core_utils.json_codec import codec

    try:
        data = codec.loads(body)
    except (TypeError, ValueError) as e:
        raise ValueError("not a formats.v1 index (no JSON)") from e
    sessions = data.get("sessions") if isinstance(data, dict) else None
    if not isinstance(sessions, dict) or data.get("format") != INDEX_FORMAT:
        raise ValueError("not a formats.v1 index")
    return _typed(sessions)


def _typed(sessions: dict[Any, Any]) -> _Sessions:
    return {
        name: frozenset(item for item in formats if isinstance(item, str))
        for name, formats in sessions.items()
        if isinstance(name, str) and isinstance(formats, list)
    }


def _session_key(gp: str, session: str) -> str:
    key = _keys.get((gp, session))
    if key is None:
        key = _keys[gp, session] = f"{unquote(gp)}/{unquote(session)}"
    return key


def _cache() -> Any | None:
    from .config import get_config

    config = get_config()
    if not bool(config.get("enable_cache", True)) or bool(config.get("ci_mode", False)):
        return None
    from .cache import get_cache

    return get_cache()


def _known(year: int) -> tuple[float, _Sessions | None]:
    """What is known of the year's index: the process's answer, else the stored one."""
    known = _years.get(year)
    if known is not None:
        return known
    with _lock:
        known = _years.get(year)
        if known is not None:
            return known
        known = _NOTHING
        try:
            cache = _cache()
            entry = None if cache is None else cache.get_entry("json", f"formats/{year}")
            if isinstance(entry, dict) and isinstance(entry.get("fetched_at"), int | float):
                sessions = entry.get("sessions")
                if sessions is None or isinstance(sessions, dict):
                    known = (
                        float(entry["fetched_at"]),
                        None if sessions is None else _typed(sessions),
                    )
        except Exception as e:  # a closed or damaged cache: nothing is known
            logger.debug("Stored formats index of %s not read: %s", year, e)
        _years[year] = known
        return known


def announced(year: int, gp: str, session: str, name: str) -> bool:
    """Whether the session has the files of the format ``name`` (never a request)."""
    if name in COMPLETE_SEASONS.get(year, ()):
        return True
    if year < FIRST_INDEXED_SEASON:
        return False
    sessions = (_years.get(year) or _known(year))[1]
    if not sessions:
        return False
    formats = sessions.get(_session_key(gp, session))
    return formats is not None and name in formats


def first_wave_urls(
    year: int, gp: str, session: str, source: Any, paths: Iterable[str]
) -> tuple[list[str], dict[str, Callable[[int | None, bytes | None], None]] | None]:
    """The first requests of a cold session on ``source``, and the hook of the index's answer.

    The session's bundle alone when it is announced (or ``session_bundle`` is
    True), else the files ``paths``. The year's index rides beside them while
    the session lacks a format this process could use and the stored answer is
    older than its TTL (never for a season before :data:`FIRST_INDEXED_SEASON`,
    when neither option is automatic, or without the stdlib first wave).
    """
    from .config import get_config
    from .core_utils.session_bundle import BUNDLE_FILE

    config = get_config()
    bundle = switch(config, "session_bundle")
    bundle_url = source.format_url(year, gp, session, BUNDLE_FILE)
    files = [source.format_url(year, gp, session, path) for path in paths]
    columnar = switch(config, "telemetry_columnar")
    wanted = {
        name
        for name, value in ((SESSION_BUNDLE, bundle), (COLUMNAR_TELEMETRY, columnar))
        if value is None
    }
    _asked.add(year)
    if not wanted or not bool(config.get("cdn_first_wave", True)):
        return ([bundle_url] if bundle else files), None
    formats = COMPLETE_SEASONS.get(year, frozenset())
    indexed = year >= FIRST_INDEXED_SEASON and not wanted <= formats
    fetched_at, sessions = _known(year) if indexed else _NOTHING
    formats = formats | (sessions or {}).get(_session_key(gp, session), frozenset())
    has_bundle = bool(bundle) or (bundle is None and SESSION_BUNDLE in formats)
    urls = [bundle_url] if has_bundle else files
    ttl = TTL_HOURS if sessions is not None else MISSING_TTL_HOURS
    if not indexed or wanted <= formats or abs(time.time() - fetched_at) < ttl * 3600.0:
        return urls, None
    index_url = source.format_repo_url(f"{source._owner()}/{year}", "main", INDEX_FILE)
    chained = bundle_url if bundle is None and not has_bundle else None
    timeout = max(1, config.get("timeout", 10))
    hook = partial(_on_index, year, gp, session, index_url, chained, timeout)
    return [*urls, index_url], {index_url: hook}


def unasked(year: int) -> bool:
    """Whether the year has an index this process did not look at yet."""
    return year >= FIRST_INDEXED_SEASON and year not in _asked


def ask(year: int, gp: str, session: str, source: Any, *, timeout: float) -> None:
    """Ask for the year's index after the process's first wave (which was of another season).

    At most once per year and process, on the wave's connections; nothing
    when no wave ran. The answer serves the season's next requests.
    """
    from . import first_wave

    _urls, hooks = first_wave_urls(year, gp, session, source, ())
    if hooks:
        first_wave.prefetch(list(hooks), timeout=timeout, hooks=hooks)


def _on_index(
    year: int,
    gp: str,
    session: str,
    index_url: str,
    bundle_url: str | None,
    timeout: float,
    status: int | None,
    body: bytes | None,
) -> None:
    """Take the index's answer on the first wave's thread: remember it, start the bundle."""
    from . import first_wave

    first_wave.discard([index_url])
    if status == 200 and body is not None:
        try:
            sessions: _Sessions | None = decode_index(body)
        except (TypeError, ValueError) as e:
            logger.debug("Formats index %s unreadable: %s", index_url, e)
            return
    elif status == 404:
        sessions = None
    else:
        return  # no answer: nothing is announced, and the next cold session asks again
    formats = (sessions or {}).get(_session_key(gp, session), ())
    if sessions:
        _forget_old_verdicts(year, sessions)
    if bundle_url is not None and SESSION_BUNDLE in formats:
        # Before the answer is published: a reader that sees the bundle
        # announced finds its download in a slot.
        first_wave.prefetch([bundle_url], timeout=timeout)
    now = time.time()
    with _lock:
        _years[year] = (now, sessions)
    try:
        cache = _cache()
        if cache is not None:
            stored = None if sessions is None else {k: sorted(v) for k, v in sessions.items()}
            cache.set_entry("json", f"formats/{year}", {"fetched_at": now, "sessions": stored})
    except Exception as e:  # a closed cache: the next process asks again
        logger.debug("Formats index of %s not stored: %s", year, e)


def _forget_old_verdicts(year: int, sessions: _Sessions) -> None:
    """Drop the stored "missing" verdicts of every format the index announces.

    A verdict written before the files were published (a script with the option
    set to True, or an older tif1) would otherwise keep the reader off the files
    for ``missing_payloads_ttl_days``. The columnar files have one verdict per
    file and one per session (``async_fetch.COLUMNAR_SESSION_MARKER``).
    """
    from .core_utils.session_bundle import BUNDLE_FILE

    try:
        cache = _cache()
        if cache is None:
            return
        for key in cache.known_missing_keys(f"{year}/"):
            parts = key.split("/", 3)
            if len(parts) != 4:
                continue
            _year, gp, session, path = parts
            formats = sessions.get(_session_key(gp, session), ())
            name = path.rsplit("/", 1)[-1]
            if (SESSION_BUNDLE in formats and path == BUNDLE_FILE) or (
                COLUMNAR_TELEMETRY in formats and name.startswith(f"{COLUMNAR_TELEMETRY}.")
            ):
                cache.discard_missing(key)
    except Exception as e:  # a closed cache: the verdicts expire by themselves
        logger.debug("Missing verdicts of %s kept: %s", year, e)


def reset() -> None:
    """Forget what this process knows (tests)."""
    with _lock:
        _years.clear()
        _keys.clear()
        _asked.clear()


__all__ = [
    "COLUMNAR_TELEMETRY",
    "INDEX_FILE",
    "SESSION_BUNDLE",
    "announced",
    "ask",
    "decode_index",
    "encode_index",
    "first_wave_urls",
    "reset",
    "switch",
    "unasked",
]
