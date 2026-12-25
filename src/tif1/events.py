"""Event and session information for F1 seasons."""

from __future__ import annotations

import logging
import math
import numbers
import re
import threading
import time
import unicodedata
import warnings
from datetime import UTC, datetime, timedelta
from functools import cache, lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast, overload

from .cache import get_cache
from .config import get_config
from .core_utils.constants import EVENT_NAME_ALIASES, F1_API_FIRST_YEAR, MIN_YEAR
from .core_utils.json_codec import codec
from .core_utils.lazy_import import lazy_pattern
from .core_utils.runtime import THREADS_AVAILABLE, renew_locks_after_fork
from .exceptions import (
    CacheError,
    DataNotFoundError,
    EventNotFoundError,  # noqa: F401 - re-exported as tif1.events.EventNotFoundError
    EventNotInSeasonError,
    ExactEventNotFoundError,
    FuzzyMatchError,
    InvalidDataError,
    NetworkError,
)
from .payload_loader import get_url_loader
from .schedule_schema import validate_schedule_payload

if TYPE_CHECKING:
    from collections.abc import Callable

    import polars as pl

    from .event_frames import Event, EventSchedule
    from .types import ScheduleBackend


def __getattr__(name: str) -> Any:
    # ``Event``/``EventSchedule`` subclass pandas objects; they are defined in
    # ``event_frames`` and imported on first use so the schedule (event and
    # session names) loads without pandas.
    if name in ("Event", "EventSchedule"):
        from . import event_frames

        return getattr(event_frames, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


_F1SCHEDULE_YEAR_PATTERN = lazy_pattern(
    r"^schedule_(\d{4})\.json$", globals(), "_F1SCHEDULE_YEAR_PATTERN"
)

# The packaged schedules live next to this module. On a filesystem install
# (every wheel and editable install) they are read through ``pathlib``:
# ``importlib.resources`` costs ~2 ms to import plus ~1 ms for its first
# ``files()`` call, which was most of the first ``get_session`` resolution
# (Delphi D2). A package loaded from an archive still goes through
# ``importlib.resources``.
_PACKAGE_DIR = Path(__file__).resolve().parent
_VENDORED_SCHEDULES = "data/schedules"
_package_dir_on_disk: bool | None = None


def _package_on_disk() -> bool:
    global _package_dir_on_disk
    if _package_dir_on_disk is None:
        _package_dir_on_disk = (_PACKAGE_DIR / _VENDORED_SCHEDULES).is_dir()
    return _package_dir_on_disk


def _vendored_schedule_bytes(relative: str) -> bytes:
    """Bytes of ``data/schedules/<relative>``; ``OSError`` when it is not packaged."""
    if _package_on_disk():
        return (_PACKAGE_DIR / _VENDORED_SCHEDULES / relative).read_bytes()
    from importlib.resources import files

    return files("tif1").joinpath(f"{_VENDORED_SCHEDULES}/{relative}").read_bytes()


def _vendored_schedule_names(subdir: str) -> list[str]:
    """File names inside ``data/schedules/<subdir>`` (empty when not packaged)."""
    if _package_on_disk():
        directory = _PACKAGE_DIR / _VENDORED_SCHEDULES / subdir
        return [path.name for path in directory.iterdir()] if directory.is_dir() else []
    from importlib.resources import files

    return [
        item.name for item in files("tif1").joinpath(f"{_VENDORED_SCHEDULES}/{subdir}").iterdir()
    ]


# Same source FastF1 reads. raw.githubusercontent.com serves a branch file with
# a 5-minute edge cache, so a calendar change lands within minutes; jsDelivr
# pins branch references for 12 hours (and the CDN chain in ``tif1.cdn`` is for
# the large per-year data repositories, not this one small file per season).
_F1SCHEDULE_URL_TEMPLATE = (
    "https://raw.githubusercontent.com/theOehrly/f1schedule/master/schedule_{year}.json"
)
_F1SCHEDULE_CACHE_KEY_TEMPLATE = "f1schedule/schedule_{year}.json"
_F1SCHEDULE_FETCH_TIMEOUT = 15
# A failed refresh keeps the fallback (stale cache row or vendored file) for
# this long before the next lookup tries the network again.
_F1SCHEDULE_RETRY_AFTER_SECONDS = 300.0
# A stale cached calendar is served while a background refresh runs; the
# memo re-reads the cache row after this many seconds (or as soon as the
# refresh lands, whichever comes first).
_F1SCHEDULE_STALE_GRACE_SECONDS = 60.0
_DEFAULT_SCHEDULE_TTL_HOURS = 6.0

logger = logging.getLogger(__name__)

_SESSION_TYPES = (
    "Practice 1",
    "Practice 2",
    "Practice 3",
    "Qualifying",
    "Sprint",
    "Sprint Shootout",
    "Sprint Qualifying",
    "Race",
)
_SESSION_TYPE_ABBREVIATIONS = {
    "FP1": "Practice 1",
    "FP2": "Practice 2",
    "FP3": "Practice 3",
    "Q": "Qualifying",
    "S": "Sprint",
    "SS": "Sprint Shootout",
    "SQ": "Sprint Qualifying",
    "R": "Race",
}
_SESSION_TYPES_BY_CASEFOLD = {session.casefold(): session for session in _SESSION_TYPES}


def _sorted_index_keys(column_data: dict[str, Any]) -> list[str]:
    keys: list[str] = []
    for key in column_data:
        if isinstance(key, str):
            keys.append(key)
        elif isinstance(key, int):
            keys.append(str(key))
    return sorted(keys, key=lambda value: int(value))


def _extract_sessions_for_index(raw_year: dict[str, Any], index: str) -> list[str]:
    sessions: list[str] = []
    for session_number in range(1, 6):
        column_name = f"session{session_number}"
        session_column = raw_year.get(column_name, {})
        if not isinstance(session_column, dict):
            continue
        session_name = session_column.get(index)
        if isinstance(session_name, str) and session_name.strip():
            sessions.append(session_name)
    return sessions


def _parse_gmt_offset(value: Any) -> timedelta | None:
    """Parse an f1schedule ``gmt_offset`` such as ``"+02:00"`` or ``"-04:30"``."""
    if not isinstance(value, str) or ":" not in value:
        return None
    sign = -1 if value.startswith("-") else 1
    hours, minutes = value.lstrip("+-").split(":")[:2]
    try:
        return sign * timedelta(hours=int(hours), minutes=int(minutes))
    except ValueError:
        return None


def _is_race_round(round_value: Any) -> bool:
    return isinstance(round_value, int) and round_value > 0


def _number_shared_testing_names(
    event_name_col: dict[str, Any], round_col: dict[str, Any], event_date_col: Any
) -> tuple[dict[str, str], dict[str, str]]:
    """Unique names for testing events that share one: ``({index: name}, {shared: first})``.

    2026 has two "Pre-Season Testing" weeks. Every schedule lookup and the
    CDN folder of a session go by event name, so the second week overwrote
    the first; they are numbered in date order instead ("Pre-Season Testing
    1", "Pre-Season Testing 2"), the data repositories' folder names. The
    shared name stays resolvable and means the first of them, as fastf1's
    first-match search returns.
    """
    dates = event_date_col if isinstance(event_date_col, dict) else {}
    by_name: dict[str, list[tuple[str, str]]] = {}
    for index in _sorted_index_keys(event_name_col):
        name = event_name_col.get(index)
        if not isinstance(name, str) or not name.strip() or _is_race_round(round_col.get(index)):
            continue
        date = dates.get(index)
        by_name.setdefault(name.strip(), []).append((date if isinstance(date, str) else "", index))
    renamed: dict[str, str] = {}
    aliases: dict[str, str] = {}
    for name, entries in by_name.items():
        if len(entries) < 2:
            continue
        for number, (_, index) in enumerate(sorted(entries, key=lambda item: item[0]), 1):
            renamed[index] = f"{name} {number}"
        aliases[name] = f"{name} 1"
    return renamed, aliases


def _convert_f1schedule_year(raw_year: dict[str, Any], year: int) -> dict[str, Any]:
    event_name_col = raw_year.get("event_name")
    round_col = raw_year.get("round_number")
    event_date_col = raw_year.get("event_date", {})
    location_col = raw_year.get("location", {})
    country_col = raw_year.get("country", {})
    official_name_col = raw_year.get("official_event_name", {})
    event_format_col = raw_year.get("event_format", {})
    gmt_offset_col = raw_year.get("gmt_offset", {})
    f1_api_support_col = raw_year.get("f1_api_support", {})
    if not isinstance(event_name_col, dict) or not isinstance(round_col, dict):
        raise InvalidDataError(reason=f"Invalid f1schedule data for year={year}")

    race_events: list[tuple[int, str]] = []
    testing_events: list[tuple[str, str]] = []
    sessions: dict[str, list[str]] = {}
    event_metadata: dict[str, dict[str, Any]] = {}
    renamed, name_aliases = _number_shared_testing_names(event_name_col, round_col, event_date_col)

    for index in _sorted_index_keys(event_name_col):
        event_name = event_name_col.get(index)
        if not isinstance(event_name, str) or not event_name.strip():
            continue
        event_name = renamed.get(index) or event_name.strip()
        event_sessions = _extract_sessions_for_index(raw_year, index)
        if event_sessions:
            sessions[event_name] = event_sessions

        # f1schedule session dates are local track time; UTC is local minus
        # the event's GMT offset (left unset when the offset is unknown).
        gmt_offset = _parse_gmt_offset(gmt_offset_col.get(index))
        session_dates = {}
        session_dates_utc = {}
        for i in range(1, 6):
            session_date_col = raw_year.get(f"session{i}_date", {})
            session_date = session_date_col.get(index)
            if session_date:
                session_dates[f"Session{i}Date"] = session_date
                if gmt_offset is not None:
                    session_dates_utc[f"Session{i}DateUtc"] = (
                        datetime.fromisoformat(session_date) - gmt_offset
                    ).isoformat()

        event_metadata[event_name] = {
            "RoundNumber": round_col.get(index),
            "EventDate": event_date_col.get(index),
            "Location": location_col.get(index),
            "Country": country_col.get(index),
            "OfficialEventName": official_name_col.get(index),
            "EventFormat": event_format_col.get(index, "conventional"),
            "GmtOffset": gmt_offset_col.get(index),
            "F1ApiSupport": f1_api_support_col.get(index, True),
            **session_dates,
            **session_dates_utc,
        }

        round_value = round_col.get(index)
        if _is_race_round(round_value):
            race_events.append((round_value, event_name))
            continue

        event_date_value = event_date_col.get(index)
        date_key = event_date_value if isinstance(event_date_value, str) else ""
        testing_events.append((date_key, event_name))

    race_events_sorted = [
        event_name for _, event_name in sorted(race_events, key=lambda item: item[0])
    ]
    testing_sorted = [
        event_name for _, event_name in sorted(testing_events, key=lambda item: item[0])
    ]
    return {
        "events": race_events_sorted + testing_sorted,
        "sessions": sessions,
        "metadata": event_metadata,
        "name_aliases": name_aliases,
    }


@cache
def _load_vendored_f1schedule_year(year: int) -> dict[str, Any] | None:
    """One packaged f1schedule season, converted and validated (None when not packaged).

    Only the requested season is parsed: resolving a 2025 event never reads
    the other vendored files.
    """
    name = f"schedule_{year}.json"
    try:
        raw_year = codec.loads(_vendored_schedule_bytes(f"f1schedule/{name}"))
    except OSError:
        return None
    if not isinstance(raw_year, dict):
        raise InvalidDataError(reason=f"Invalid schedule payload file: {name}")
    converted = _convert_f1schedule_year(raw_year, year)
    validate_schedule_payload({"schema_version": 1, "years": {str(year): converted}})
    return converted


def _load_vendored_f1schedule_years() -> dict[str, Any]:
    """Every packaged f1schedule season, keyed by year string."""
    years: dict[str, Any] = {}
    for name in _vendored_schedule_names("f1schedule"):
        match = _F1SCHEDULE_YEAR_PATTERN.match(name)
        if match is None:
            continue
        converted = _load_vendored_f1schedule_year(int(match.group(1)))
        if converted is not None:
            years[match.group(1)] = converted
    return years


# Distinct event-name queries remembered per season record before the memo
# starts over (bounds memory for services that resolve arbitrary user input).
_RESOLUTION_MEMO_MAX = 1024

# A deferred log call: (level, format string, arguments).
_LogLine = tuple[int, str, tuple[Any, ...]]


class _YearSchedule:
    """Per-process memo of one season's converted schedule.

    ``expires_at`` is the wall-clock time after which the live source is
    consulted again; ``math.inf`` for seasons served from the vendored files.
    ``sessions`` memoizes resolved session lists per queried event name (the
    fuzzy event resolution is the expensive part of ``get_sessions``).
    ``resolutions`` memoizes event-name resolution per ``(query, exact_match)``:
    the matched event (None when nothing matched) and the log line the first
    resolution emitted, replayed on every hit. Both memos live on the record,
    so a schedule refresh that changes the calendar (a new record) drops them.
    ``generation`` is the refresh generation the record was built from; a
    background refresh that lands bumps the season's generation so the memo
    re-reads the row. A plain slotted class: the ``dataclass`` decorator
    costs ~0.6 ms per process (Nemea NF2).
    """

    __slots__ = ("events", "expires_at", "generation", "payload", "resolutions", "sessions")

    def __init__(
        self,
        payload: dict[str, Any],
        events: tuple[str, ...],
        expires_at: float,
        generation: int = 0,
    ) -> None:
        self.payload = payload
        self.events = events
        self.expires_at = expires_at
        self.generation = generation
        self.sessions: dict[str, tuple[str, ...]] = {}
        self.resolutions: dict[tuple[str, bool], tuple[str | None, _LogLine | None]] = {}


_year_schedules: dict[int, _YearSchedule] = {}
_year_schedules_lock = threading.Lock()
renew_locks_after_fork(globals(), "_year_schedules_lock")


def _schedule_ttl_seconds() -> float:
    ttl_hours = get_config().get("schedule_ttl_hours", _DEFAULT_SCHEDULE_TTL_HOURS)
    return float(ttl_hours) * 3600.0


def _is_current_or_future_season(year: int) -> bool:
    return year >= datetime.now(UTC).year


def _read_cached_f1schedule_year(year: int) -> tuple[float, dict[str, Any]] | None:
    """Return ``(fetched_at, raw_year)`` from the SQLite cache, or None."""
    key = _F1SCHEDULE_CACHE_KEY_TEMPLATE.format(year=year)
    try:
        entry = get_cache().get_entry("json", key)
    except (CacheError, OSError) as exc:
        logger.debug("Schedule cache read failed for %s: %s", key, exc)
        return None
    if not isinstance(entry, dict):
        return None
    fetched_at = entry.get("fetched_at")
    raw_year = entry.get("schedule")
    if not isinstance(fetched_at, int | float) or not isinstance(raw_year, dict):
        return None
    return float(fetched_at), raw_year


def _write_cached_f1schedule_year(year: int, raw_year: dict[str, Any], fetched_at: float) -> None:
    key = _F1SCHEDULE_CACHE_KEY_TEMPLATE.format(year=year)
    try:
        get_cache().set_entry("json", key, {"fetched_at": fetched_at, "schedule": raw_year})
    except (CacheError, OSError) as exc:
        logger.debug("Schedule cache write failed for %s: %s", key, exc)


def _fetch_f1schedule_year(year: int) -> dict[str, Any] | None:
    """Fetch ``schedule_{year}.json`` from the f1schedule repository.

    Returns the converted year payload, ``{}`` when the file does not exist
    upstream (a season without a published calendar) and ``None`` when the
    fetch failed, so the caller can fall back to cached or vendored data.
    """
    url = _F1SCHEDULE_URL_TEMPLATE.format(year=year)
    try:
        raw_year = get_url_loader().get_url(url, timeout=_F1SCHEDULE_FETCH_TIMEOUT)
    except DataNotFoundError:
        return {}
    except (NetworkError, InvalidDataError) as exc:
        logger.warning("Failed to fetch schedule_%s.json from %s: %s", year, url, exc)
        return None
    try:
        payload = _convert_f1schedule_year(raw_year, year)
    except InvalidDataError as exc:
        logger.warning("Ignoring malformed schedule_%s.json from %s: %s", year, url, exc)
        return None
    _write_cached_f1schedule_year(year, raw_year, time.time())
    return payload


_refreshing_years: set[int] = set()
_refresh_threads: dict[int, threading.Thread] = {}
_schedule_generation: dict[int, int] = {}


def _join_schedule_refreshes(timeout: float | None = None) -> None:
    """Wait for in-flight background calendar refreshes (tests and shutdown hooks)."""
    with _year_schedules_lock:
        threads = list(_refresh_threads.values())
    for thread in threads:
        thread.join(timeout)


def _refresh_schedule_in_background(year: int) -> None:
    """Re-fetch a stale cached calendar in a daemon thread (one per season at a time).

    Thebes TH7: the first ``get_session`` after the TTL expired used to block
    on the GitHub fetch (hundreds of milliseconds to seconds); the stale row
    is served immediately instead and the memo expires shortly after the
    refresh lands.
    """
    with _year_schedules_lock:
        if year in _refreshing_years:
            return
        _refreshing_years.add(year)

    def _run() -> None:
        try:
            if _fetch_f1schedule_year(year) is not None:
                with _year_schedules_lock:
                    # Next lookup re-reads the fresh SQLite row, whether the
                    # stale record is already memoized or still being built.
                    _schedule_generation[year] = _schedule_generation.get(year, 0) + 1
        finally:
            with _year_schedules_lock:
                _refreshing_years.discard(year)
                _refresh_threads.pop(year, None)

    if not THREADS_AVAILABLE:
        # Pyodide: no background thread; one small fetch refreshes the row now.
        _run()
        return
    thread = threading.Thread(target=_run, name=f"tif1-schedule-refresh-{year}", daemon=True)
    with _year_schedules_lock:
        _refresh_threads[year] = thread
    thread.start()


def _load_live_year_payload(year: int, now: float) -> tuple[dict[str, Any], float]:
    """Resolve a season that may still change: cached row first, live source, fallbacks.

    Order: SQLite row younger than ``schedule_ttl_hours`` -> stale SQLite row
    served immediately while a background thread refreshes it -> live fetch
    (no usable row) -> vendored file -> empty. Returns the payload and the
    memo expiry.
    """
    ttl = _schedule_ttl_seconds()
    offline = bool(get_config().get("offline_mode", False))
    cached = _read_cached_f1schedule_year(year)
    cached_payload: dict[str, Any] | None = None
    fetched_at = 0.0
    if cached is not None:
        fetched_at = cached[0]
        try:
            cached_payload = _convert_f1schedule_year(cached[1], year)
        except InvalidDataError as exc:
            logger.debug("Discarding malformed cached schedule_%s.json: %s", year, exc)
    if cached_payload is not None:
        if now - fetched_at < ttl:
            return cached_payload, fetched_at + ttl
        if offline:
            return cached_payload, now + _F1SCHEDULE_RETRY_AFTER_SECONDS
        # Stale-while-revalidate: answer from the stale row now, refresh it
        # off the critical path, and re-check the row again soon.
        _refresh_schedule_in_background(year)
        return cached_payload, now + _F1SCHEDULE_STALE_GRACE_SECONDS

    if not offline:
        fetched = _fetch_f1schedule_year(year)
        if fetched is not None:
            return fetched, now + ttl

    vendored = _load_vendored_f1schedule_year(year) or {}
    return vendored, now + _F1SCHEDULE_RETRY_AFTER_SECONDS


def _build_year_schedule(year: int, now: float) -> _YearSchedule:
    if not _is_current_or_future_season(year):
        vendored = _load_vendored_f1schedule_year(year)
        if isinstance(vendored, dict) and vendored:
            return _YearSchedule(vendored, tuple(vendored.get("events", ())), float("inf"))
    with _year_schedules_lock:
        generation = _schedule_generation.get(year, 0)
    payload, expires_at = _load_live_year_payload(year, now)
    events = payload.get("events", [])
    return _YearSchedule(
        payload,
        tuple(events) if isinstance(events, list) else (),
        expires_at,
        generation=generation,
    )


def _get_f1schedule_year_schedule(year: int) -> _YearSchedule:
    """Return the memoized f1schedule season, refreshing a live season past its TTL."""
    now = time.time()
    record = _year_schedules.get(year)
    if record is not None and record.expires_at > now and _is_current_generation(record, year):
        return record
    fresh = _build_year_schedule(year, now)
    with _year_schedules_lock:
        current = _year_schedules.get(year)
        if (
            current is not None
            and current.expires_at > now
            and current.generation == _schedule_generation.get(year, 0)
        ):
            # Another thread refreshed while this one fetched.
            return current
        if current is not None and current.payload == fresh.payload:
            # Unchanged upstream: keep the memoized session lookups.
            current.expires_at = fresh.expires_at
            current.generation = fresh.generation
            return current
        _year_schedules[year] = fresh
    return fresh


def _is_current_generation(record: _YearSchedule, year: int) -> bool:
    with _year_schedules_lock:
        return record.generation == _schedule_generation.get(year, 0)


def _resolve_year_payload(year: int, backend: ScheduleBackend | None = None) -> dict[str, Any]:
    return _get_year_schedule(year, backend).payload


# -- schedule backends ---------------------------------------------------------

_ERGAST_SESSION_KEYS = {
    "Practice 1": "FirstPractice",
    "Practice 2": "SecondPractice",
    "Practice 3": "ThirdPractice",
    "Qualifying": "Qualifying",
    "Sprint": "Sprint",
    "Sprint Qualifying": "SprintQualifying",
    "Sprint Shootout": "SprintShootout",
}
_ERGAST_CIRCUIT_KEYS = (
    "CircuitId",
    "CircuitName",
    "CircuitLatitude",
    "CircuitLongitude",
    "EventUrl",
    "CircuitUrl",
)
_EMPTY_CIRCUIT_EXTRAS: dict[str, Any] = {
    "CircuitId": "",
    "CircuitName": "",
    "CircuitLatitude": None,
    "CircuitLongitude": None,
    "EventUrl": "",
    "CircuitUrl": "",
}
_ergast_year_schedules: dict[int, _YearSchedule] = {}
_ergast_vendored_years: dict[int, list[dict[str, Any]] | None] = {}


def _effective_backend(year: int, backend: ScheduleBackend | None) -> str:
    """``"f1schedule"`` or ``"ergast"`` for a fastf1-style backend name.

    ``None`` means the f1schedule calendar from :data:`F1_API_FIRST_YEAR` (with
    Ergast as fallback when it has no season) and Ergast before it;
    ``"fastf1"`` and ``"f1timing"`` both name the f1schedule calendar (tif1 has
    no live-timing backend), ``"ergast"`` the Ergast race table.
    """
    if backend is None:
        return "f1schedule" if year >= F1_API_FIRST_YEAR else "ergast"
    if backend in ("fastf1", "f1timing"):
        return "f1schedule"
    if backend == "ergast":
        return "ergast"
    raise ValueError(f"Unknown schedule backend {backend!r}; use 'fastf1', 'f1timing' or 'ergast'")


def _normalize_backend(
    backend: ScheduleBackend | None, force_ergast: bool
) -> ScheduleBackend | None:
    if force_ergast:
        warnings.warn(
            "Option ``force_ergast`` has been deprecated, use ``backend='ergast'`` instead",
            DeprecationWarning,
            stacklevel=3,
        )
        return "ergast"
    return backend


def _get_year_schedule(year: int, backend: ScheduleBackend | None = None) -> _YearSchedule:
    """The memoized season schedule of ``backend`` (see :func:`_effective_backend`)."""
    effective = _effective_backend(year, backend)
    if effective == "ergast":
        return _get_ergast_year_schedule(year)
    record = _get_f1schedule_year_schedule(year)
    if backend is None and not record.events:
        # No f1schedule calendar for the season (not published yet): Ergast
        # knows the race table.
        ergast_record = _get_ergast_year_schedule(year)
        if ergast_record.events:
            return ergast_record
    return record


def _load_vendored_ergast_year(year: int) -> list[dict[str, Any]] | None:
    """The packaged compact Ergast race list of ``year`` (None when not vendored)."""
    if year in _ergast_vendored_years:
        return _ergast_vendored_years[year]
    races: list[dict[str, Any]] | None = None
    try:
        payload = codec.loads(_vendored_schedule_bytes(f"ergast/schedule_{year}.json"))
        candidate = payload.get("races") if isinstance(payload, dict) else None
        if isinstance(candidate, list):
            races = candidate
    except (FileNotFoundError, OSError, ValueError):
        races = None
    _ergast_vendored_years[year] = races
    return races


def _fetch_live_ergast_year(year: int) -> list[dict[str, Any]] | None:
    """The season's ``events.json`` from the Stats repository (None when unavailable)."""
    from .ergast.stats import get_stats_source

    if year < MIN_YEAR:
        return None
    try:
        return get_stats_source().races(year, fast=True)
    except (CacheError, DataNotFoundError, InvalidDataError, NetworkError) as exc:
        logger.warning("Failed to fetch the Ergast schedule for %s: %s", year, exc)
        return None


def _build_ergast_year_schedule(year: int, now: float) -> _YearSchedule:
    races: list[dict[str, Any]] | None
    offline = bool(get_config().get("offline_mode", False))
    if _is_current_or_future_season(year):
        races = None if offline else _fetch_live_ergast_year(year)
        expires_at = now + _schedule_ttl_seconds()
        if races is None:
            races = _load_vendored_ergast_year(year)
            expires_at = now + _F1SCHEDULE_RETRY_AFTER_SECONDS
    else:
        races = _load_vendored_ergast_year(year)
        expires_at = math.inf
        if races is None and not offline:
            races = _fetch_live_ergast_year(year)
            expires_at = now + _schedule_ttl_seconds()
    payload = _convert_ergast_year(races or [], year)
    return _YearSchedule(payload, tuple(payload["events"]), expires_at)


def _get_ergast_year_schedule(year: int) -> _YearSchedule:
    now = time.time()
    record = _ergast_year_schedules.get(year)
    if record is not None and record.expires_at > now:
        return record
    fresh = _build_ergast_year_schedule(year, now)
    with _year_schedules_lock:
        _ergast_year_schedules[year] = fresh
    return fresh


def _ergast_iso(block: Any) -> str | None:
    """``YYYY-MM-DDTHH:MM:SS`` (UTC, no suffix) from an Ergast ``{date, time}`` block."""
    if not isinstance(block, dict):
        return None
    date = block.get("date")
    if not isinstance(date, str) or not date:
        return None
    time_part = block.get("time")
    if isinstance(time_part, str) and time_part:
        return f"{date}T{time_part.replace('Z', '')}"
    return f"{date}T00:00:00"


def _ergast_session_layout(race: dict[str, Any], year: int) -> tuple[str, list[str]]:
    """``(EventFormat, session names)`` of a race as fastf1's Ergast backend names them."""
    if "Sprint" in race:
        if year in (2021, 2022):
            return "sprint", ["Practice 1", "Qualifying", "Practice 2", "Sprint", "Race"]
        if year == 2023:
            return "sprint_shootout", [
                "Practice 1",
                "Qualifying",
                "Sprint Shootout",
                "Sprint",
                "Race",
            ]
        return "sprint_qualifying", [
            "Practice 1",
            "Sprint Qualifying",
            "Sprint",
            "Qualifying",
            "Race",
        ]
    return "conventional", ["Practice 1", "Practice 2", "Practice 3", "Qualifying", "Race"]


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _ergast_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _convert_ergast_year(races: list[dict[str, Any]], year: int) -> dict[str, Any]:
    """The schedule payload (events, sessions, metadata) of an Ergast race list.

    Session names follow fastf1's Ergast backend; session dates come from the
    real Jolpica session keys when present and fastf1's day-offset estimates
    otherwise (two days before the race for sessions 1-2, one day for 3-4).
    The session list and the ``Session1..5`` columns always agree, so
    ``Event.get_session_name(i)`` is ``Session{i}`` for every season; which
    of them a season before :data:`F1_API_FIRST_YEAR` can load is decided
    by :func:`tif1.get_session` (:data:`ERGAST_LOADABLE_SESSIONS`).
    A race whose ``round`` is not a number is skipped, never the season.
    """
    numbered: list[tuple[int, dict[str, Any]]] = []
    for race in races:
        if not isinstance(race, dict):
            continue
        try:
            round_number = int(race.get("round", 0))
        except (TypeError, ValueError):
            continue
        numbered.append((round_number, race))
    numbered.sort(key=lambda item: item[0])
    events: list[str] = []
    sessions: dict[str, list[str]] = {}
    metadata: dict[str, dict[str, Any]] = {}
    for round_number, race in numbered:
        name = str(race.get("raceName", "")).strip()
        if not name:
            continue
        event_format, names = _ergast_session_layout(race, year)
        race_iso = _ergast_iso(race)
        race_date = datetime.fromisoformat(race_iso) if race_iso else None
        circuit = _as_dict(race.get("Circuit"))
        location = _as_dict(circuit.get("Location"))
        row: dict[str, Any] = {
            "RoundNumber": round_number,
            "EventDate": race.get("date"),
            "Location": location.get("locality", ""),
            "Country": location.get("country", ""),
            "OfficialEventName": "",
            "EventFormat": event_format,
            "GmtOffset": None,
            "F1ApiSupport": year >= F1_API_FIRST_YEAR,
        }
        for index, session_name in enumerate(names, 1):
            row[f"Session{index}"] = session_name
            row[f"Session{index}Date"] = None
            key = _ERGAST_SESSION_KEYS.get(session_name)
            if session_name == "Race":
                iso = race_iso
            else:
                iso = _ergast_iso(race.get(key)) if key else None
                if iso is None and race_date is not None:
                    days = 2 if index <= 2 else 1
                    midnight = race_date.replace(hour=0, minute=0, second=0)
                    iso = (midnight - timedelta(days=days)).isoformat()
            row[f"Session{index}DateUtc"] = iso
        row.update(
            {
                "CircuitId": circuit.get("circuitId", ""),
                "CircuitName": circuit.get("circuitName", ""),
                "CircuitLatitude": _ergast_float(location.get("lat")),
                "CircuitLongitude": _ergast_float(location.get("long")),
                "EventUrl": race.get("url", ""),
                "CircuitUrl": circuit.get("url", ""),
            }
        )
        events.append(name)
        metadata[name] = row
        sessions[name] = list(names)
    return {"events": events, "sessions": sessions, "metadata": metadata}


@lru_cache(maxsize=128)
def _ergast_year_metadata(year: int) -> dict[str, dict[str, Any]]:
    """Per-event metadata of the packaged Ergast schedule (offline only)."""
    races = _load_vendored_ergast_year(year) or []
    return _convert_ergast_year(races, year)["metadata"]


def _ergast_circuit_extras(year: int, round_number: Any) -> dict[str, Any]:
    """Circuit columns of a round from the packaged Ergast schedule (never a request)."""
    try:
        number = int(round_number)
    except (TypeError, ValueError):
        return {}
    if number <= 0:
        return {}
    for row in _ergast_year_metadata(year).values():
        if row.get("RoundNumber") == number:
            return {key: row[key] for key in _ERGAST_CIRCUIT_KEYS}
    return {}


def _clear_schedule_memo() -> None:
    """Drop the per-process schedule memo (tests and explicit refreshes).

    In-flight background refreshes are joined first so a refresh started by
    an earlier lookup cannot land in (or block) the next one.
    """
    _join_schedule_refreshes(timeout=5.0)
    with _year_schedules_lock:
        _year_schedules.clear()
        _ergast_year_schedules.clear()
        _refreshing_years.clear()
        _refresh_threads.clear()
        _schedule_generation.clear()


@lru_cache(maxsize=1)
def _load_schedule_payload() -> dict[str, Any]:
    """Every packaged f1schedule season in the validated schema-v1 envelope.

    Not on the lookup path: schedule lookups load only the season they need
    (:func:`_load_vendored_f1schedule_year`).
    """
    vendored_years = _load_vendored_f1schedule_years()
    payload = {"schema_version": 1, "years": vendored_years}
    return validate_schedule_payload(payload)


def _build_events_for_year(year: int, backend: ScheduleBackend | None = None) -> list[str]:
    """Get list of events for a given year."""
    return list(_get_year_schedule(year, backend).events)


def _build_sessions_for_event(
    year: int, event: str, backend: ScheduleBackend | None = None
) -> list[str]:
    """Get list of sessions for a given year and event.

    ``event`` is resolved like ``get_event_by_name`` (exact name, then alias,
    then fuzzy match), so ``get_sessions(2025, "Spielberg")`` answers for the
    Austrian Grand Prix instead of the generic five-session weekend. A name
    that matches no event of the season raises ``EventNotFoundError``
    (``EventNotInSeasonError`` for an alias of an event not held that year).
    """
    standard = ["Practice 1", "Practice 2", "Practice 3", "Qualifying", "Race"]
    year_payload = _resolve_year_payload(year, backend)
    sessions = year_payload.get("sessions", {})
    if not isinstance(sessions, dict):
        return standard
    event_sessions = sessions.get(event)
    if event_sessions is None and event and _get_events_cached(year, backend):
        # Raises for a name that matches no event, as get_session does: the
        # generic five sessions would describe a race that does not exist.
        event_sessions = sessions.get(_resolve_event_name(year, event, backend=backend))
    if not isinstance(event_sessions, list) or not event_sessions:
        return standard
    return list(event_sessions)


def _get_events_cached(year: int, backend: ScheduleBackend | None = None) -> tuple[str, ...]:
    """Get the season's event names as an immutable tuple (memoized per season)."""
    return _get_year_schedule(year, backend).events


def get_events(year: int, *, backend: ScheduleBackend | None = None) -> EventSchedule:
    """Get event schedule for a given year."""
    return get_event_schedule(year, backend=backend)


def _get_sessions_cached(
    year: int, event: str, backend: ScheduleBackend | None = None
) -> tuple[str, ...]:
    """Get the resolved session list as an immutable tuple (memoized per season)."""
    record = _get_year_schedule(year, backend)
    sessions = record.sessions.get(event)
    if sessions is None:
        sessions = tuple(_build_sessions_for_event(year, event, backend))
        record.sessions[event] = sessions
    return sessions


def get_sessions(year: int, event: str, *, backend: ScheduleBackend | None = None) -> list[str]:
    """Get list of sessions for a given year and event.

    Args:
        year: Championship year.
        event: Event name (resolved like :func:`get_event_by_name`).
        backend: Schedule backend (see :func:`get_event_schedule`).
    """
    return list(_get_sessions_cached(year, event, backend))


def _event_round_number(year: int, name: str, backend: ScheduleBackend | None = None) -> Any:
    """``RoundNumber`` of the event ``name`` resolves to, as its :class:`Event` reports it.

    Pandas-free (no ``Event`` is built); raises like :func:`get_event_by_name`.
    """
    event_name = _resolve_event_name(year, name, backend=backend)
    metadata = _record_metadata(_get_year_schedule(year, backend)).get(event_name)
    return metadata.get("RoundNumber", 0) if isinstance(metadata, dict) else 0


def _get_event_for_year(
    year: int, event_name: str, backend: ScheduleBackend | None = None
) -> Event:
    year_payload = _resolve_year_payload(year, backend)
    metadata_dict = year_payload.get("metadata", {})
    metadata = metadata_dict.get(event_name) if isinstance(metadata_dict, dict) else None
    return _create_event(year, event_name, metadata, backend)


def _event_metadata(
    year: int, metadata: Any, backend: ScheduleBackend | None = None
) -> dict[str, Any] | None:
    """A copy of an event's schedule metadata with the circuit columns joined (f1schedule)."""
    event_metadata = dict(metadata) if isinstance(metadata, dict) else None
    if event_metadata is not None and _effective_backend(year, backend) == "f1schedule":
        # Circuit columns (id, name, coordinates, URLs) from the packaged
        # Ergast schedule, joined by round; never a network request. Rows
        # without a round (testing) keep empty values so the columns exist.
        extras = dict(_EMPTY_CIRCUIT_EXTRAS)
        extras.update(_ergast_circuit_extras(year, event_metadata.get("RoundNumber")))
        for key, value in extras.items():
            event_metadata.setdefault(key, value)
    return event_metadata


def _create_event(
    year: int, event_name: str, metadata: Any, backend: ScheduleBackend | None = None
) -> Event:
    from .event_frames import Event

    event_factory = cast(Any, Event)
    event_metadata = _event_metadata(year, metadata, backend)
    return cast(Event, event_factory(year, event_name, event_metadata, backend=backend))


def _derive_location(name: Any) -> str:
    """An event's default ``Location``: its name without "Grand Prix"."""
    if not isinstance(name, str):
        return ""
    stripped = name.replace("Grand Prix", "").strip()
    return stripped if stripped else name


def _event_row(
    year: int, event_name: str, backend: ScheduleBackend | None = None
) -> dict[str, Any]:
    """The values an :class:`Event` is built from, without pandas.

    The same keys, defaults and precedence as ``Event`` (defaults, then the
    session names, then the schedule metadata), but the date fields keep the
    schedule's ISO strings (``None`` where ``Event`` puts ``NaT``): the
    session reads its round, circuit texts and scheduled start from this row,
    so a polars session never builds the pandas ``Event``.
    """
    year_payload = _resolve_year_payload(year, backend)
    metadata_dict = year_payload.get("metadata", {})
    metadata = metadata_dict.get(event_name) if isinstance(metadata_dict, dict) else None
    return _event_row_from_metadata(
        year, event_name, _event_metadata(year, metadata, backend), backend
    )


def _event_row_from_metadata(
    year: int,
    event_name: str,
    event_metadata: dict[str, Any] | None,
    backend: ScheduleBackend | None = None,
) -> dict[str, Any]:
    """:func:`_event_row` of an event whose metadata (circuit columns joined) is at hand."""
    sessions = get_sessions(year, event_name, backend=backend)
    row: dict[str, Any] = {
        "RoundNumber": 0,
        "Country": "",
        "Location": _derive_location(event_name),
        "OfficialEventName": event_name,
        "EventDate": None,
        "EventName": event_name,
        "EventFormat": "conventional",
    }
    for i, session in enumerate(sessions, 1):
        row[f"Session{i}"] = session
        row[f"Session{i}Date"] = None
        row[f"Session{i}DateUtc"] = None
    row["F1ApiSupport"] = True
    if event_metadata:
        row.update(event_metadata)
    return row


def _event_session_name(
    year: int, event_name: str, identifier: Any, backend: ScheduleBackend | None = None
) -> str:
    """Full session name of ``identifier`` at an event (:meth:`Event.get_session_name`).

    Raises:
        ValueError: If the identifier is invalid or the resolved session does
            not exist for this event.
    """
    available_sessions = get_sessions(year, event_name, backend=backend)

    try:
        session_num = float(identifier)
    except (TypeError, ValueError):
        if not isinstance(identifier, str):
            raise ValueError(f"Invalid session type '{identifier}'") from None

        session_name = _SESSION_TYPES_BY_CASEFOLD.get(identifier.casefold())
        if session_name is None:
            try:
                session_name = _SESSION_TYPE_ABBREVIATIONS[identifier.upper()]
            except KeyError:
                raise ValueError(f"Invalid session type '{identifier}'") from None

        # Backward compatibility for older sprint weekends.
        if session_name == "Sprint Qualifying" and year in (2021, 2022):
            session_name = "Sprint"

        if session_name not in available_sessions:
            raise ValueError(f"Session type '{identifier}' does not exist for this event")

        return session_name

    if not session_num.is_integer() or int(session_num) not in (1, 2, 3, 4, 5):
        raise ValueError(f"Invalid session type '{session_num}'")

    session_index = int(session_num) - 1
    if session_index >= len(available_sessions):
        raise ValueError(f"Session number {int(session_num)} does not exist for this event")

    return available_sessions[session_index]


# Lowest fuzzy score (rapidfuzz ratio, 0-100) that still counts as a match.
# Typos of real events score 75-97 ("Sao Paolo" 75, "Monacco" 92); names unlike
# every event score 67 or less ("Moon GP", "Paris", "Invalid GP" 57).
_FUZZY_MIN_SCORE = 70.0

_ALIAS_NOISE_RE = lazy_pattern(r"\b(?:grand prix|gp|formula ?1|f1)\b", globals(), "_ALIAS_NOISE_RE")


def _event_alias_key(name: str) -> str:
    """Normalise an event query for :data:`EVENT_NAME_ALIASES` lookup.

    Folds accents ("Montréal" -> "montreal"), lower-cases, turns punctuation
    into spaces and drops "Grand Prix"/"GP"/"Formula 1" so "Spa GP" and
    "Spa-Francorchamps" find their keys.
    """
    folded = "".join(
        ch for ch in unicodedata.normalize("NFKD", name) if not unicodedata.combining(ch)
    ).casefold()
    words = re.sub(r"[^0-9a-z]+", " ", folded)
    return " ".join(_ALIAS_NOISE_RE.sub(" ", words).split())


def _event_alias_targets(name: str) -> tuple[str, ...]:
    """Event names a circuit/city/country alias refers to (empty if not an alias)."""
    return EVENT_NAME_ALIASES.get(_event_alias_key(name), ())


def _record_metadata(record: _YearSchedule) -> dict[str, Any]:
    """Per-event metadata of a season record (empty if none)."""
    metadata = record.payload.get("metadata", {})
    return metadata if isinstance(metadata, dict) else {}


def _find_event_by_name(
    year: int,
    event_names: list[str],
    name: str,
    exact_match: bool = False,
    backend: ScheduleBackend | None = None,
) -> Event | None:
    matched = _match_event_name(year, event_names, name, exact_match=exact_match, backend=backend)
    return None if matched is None else _get_event_for_year(year, matched, backend)


def _match_event_name(
    year: int,
    event_names: list[str],
    name: str,
    exact_match: bool = False,
    backend: ScheduleBackend | None = None,
) -> str | None:
    """Name of the event ``name`` refers to among ``event_names`` (``None`` if none).

    Resolution only: no :class:`Event` (a pandas Series) is built, so session
    lookups by alias or near-miss name stay pandas-free.
    """
    matched, log_line = _match_event_name_unlogged(
        year, event_names, name, exact_match, lambda: _get_year_schedule(year, backend)
    )
    if log_line is not None:
        logger.log(log_line[0], log_line[1], *log_line[2])
    return matched


def _remove_common_words(text: str, year: int) -> str:
    """``text`` casefolded, without fastf1's common words (its list, in its order)."""
    text = text.casefold()
    for word in ("formula 1", "formula1", str(year), "grand prix", "gp"):
        text = text.replace(word, "")
    return text.strip()


def _matcher_strings(event_name: str, metadata: dict[str, Any], year: int) -> list[str]:
    strings = []
    if metadata.get("Location"):
        strings.append(metadata["Location"].casefold())
    if metadata.get("Country"):
        strings.append(metadata["Country"].casefold())
    # The schedule metadata carries no EventName key, so the event's own
    # name ("british") was never a feature: "Britain" then scored
    # "Bahrain" highest. Always match against the name itself.
    strings.append(_remove_common_words(str(metadata.get("EventName") or event_name), year))
    if metadata.get("OfficialEventName"):
        strings.append(_remove_common_words(metadata["OfficialEventName"], year))
    return strings


def _is_testing_metadata(metadata: Any) -> bool:
    return isinstance(metadata, dict) and metadata.get("EventFormat") == "testing"


def _shared_testing_name_target(
    record: _YearSchedule, event_names: list[str], name: str
) -> str | None:
    """The first numbered testing event when ``name`` is their shared name (else None)."""
    aliases = record.payload.get("name_aliases")
    if not aliases:
        return None
    folded = name.casefold()
    for shared, target in aliases.items():
        if shared.casefold() == folded and target in event_names:
            return target
    return None


def _match_event_name_unlogged(
    year: int,
    event_names: list[str],
    name: str,
    exact_match: bool,
    record_of: Callable[[], _YearSchedule],
) -> tuple[str | None, _LogLine | None]:
    """:func:`_match_event_name`, returning its log line instead of emitting it.

    ``record_of`` returns the season's schedule record; it is only called when
    the name is not an event name as given.
    """
    if exact_match:
        query = name.lower()
        for event_name in event_names:
            if event_name.lower() == query:
                return event_name, None
        return _shared_testing_name_target(record_of(), event_names, name), None

    if not event_names:
        return None, None

    # Exact (case-insensitive) names are the common call pattern; returning
    # them directly skips the fuzzy machinery *and* its rapidfuzz import
    # (~14 ms on the first resolve of a process). The fuzzy path returns the
    # same event for exact names (ratio 100 -> exact=True, no warning), so
    # behavior is identical; near-miss names still take the fuzzy route.
    # Testing events are reachable here only: fastf1 never matches them by
    # name, and as fuzzy candidates they captured race queries ("Barcelone"
    # in 2020 hit Pre-Season Test 1).
    folded = name.casefold()
    for event_name in event_names:
        if event_name.casefold() == folded:
            return event_name, None

    # Circuit/city/country aliases ("Spa", "Interlagos", "USA") resolve
    # directly: fuzzy matching sends several of them to the wrong race. An
    # alias whose event is not on this season's calendar returns None rather
    # than silently loading a different race.
    alias_targets = _event_alias_targets(name)
    if alias_targets:
        for target in alias_targets:
            if target in event_names:
                return target, None
        return None, (
            logging.INFO,
            "'%s' refers to the %s, which is not on the %s calendar",
            (name, alias_targets[0], year),
        )

    record = record_of()
    shared_target = _shared_testing_name_target(record, event_names, name)
    if shared_target is not None:
        return shared_target, None

    metadata_dict = _record_metadata(record)
    candidates = [
        event_name
        for event_name in event_names
        if not _is_testing_metadata(metadata_dict.get(event_name))
    ]
    if not candidates:
        return None, None

    from .fuzzy import _fuzzy_match

    reference = [
        _matcher_strings(event_name, metadata_dict.get(event_name) or {}, year)
        for event_name in candidates
    ]
    index, exact, score = _fuzzy_match(_remove_common_words(name, year), reference)
    matched_event_name = candidates[index]

    if score < _FUZZY_MIN_SCORE:
        # Resembles no event: loading the least-bad match would be a wrong race.
        return None, (
            logging.INFO,
            "'%s' matches no %s event (closest: '%s', score %.0f)",
            (name, year, matched_event_name, score),
        )

    if not exact:
        return matched_event_name, (
            logging.WARNING,
            "Correcting user input '%s' to '%s'",
            (name, matched_event_name),
        )
    return matched_event_name, None


def _resolve_event_round(
    year: int, round_number: numbers.Real, backend: ScheduleBackend | None = None
) -> str:
    """Season event name of championship round ``round_number`` (pandas-free).

    Accepts any real number as fastf1's ``get_event_by_round`` does (numpy
    integers, whole floats); raises like :meth:`EventSchedule.get_event_by_round`.
    """
    if round_number == 0:
        raise ValueError("Cannot get testing event by round number!")
    record = _get_year_schedule(year, backend)
    metadata = _record_metadata(record)
    matches: list[str] = []
    for event_name in record.events:
        value = (metadata.get(event_name) or {}).get("RoundNumber")
        if value is None or isinstance(value, bool):
            continue
        try:
            if float(value) == round_number:
                matches.append(event_name)
        except (TypeError, ValueError):
            continue
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise ValueError(f"Invalid round: {round_number}")
    raise ValueError("Something went wrong, cannot determine a unique event.")


def get_event(
    year: int,
    gp: int | str,
    exact_match: bool = False,
    *,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    strict_search: bool = False,
) -> Event | None:
    """Get event by round number or name.

    Args:
        year: Championship year.
        gp: Round number or event name (fuzzy-matched unless ``exact_match``).
        exact_match: Require an exact name match (``strict_search`` is
            fastf1's name for the same switch).
        backend: Schedule backend (see :func:`get_event_schedule`).
        force_ergast: Deprecated alias of ``backend="ergast"``.
        strict_search: Same as ``exact_match``.
    """
    # Resolved on the schedule payload, as ``EventSchedule.get_event_by_round``
    # and ``get_event_by_name`` answer: only the matched Event is built, not
    # the season's frame.
    backend = _normalize_backend(backend, force_ergast)
    exact_match = exact_match or strict_search
    if not isinstance(gp, str):
        # Any non-string is a round number, as in fastf1 (numpy ints, 8.0).
        return get_event_by_round(year, gp, backend=backend)

    matched = _match_event_name(
        year, list(_get_events_cached(year, backend)), gp, exact_match=exact_match, backend=backend
    )
    if matched is not None:
        return _get_event_for_year(year, matched, backend)

    if not exact_match:
        try:
            return get_event_by_round(year, int(gp), backend=backend)
        except (TypeError, ValueError):
            return None
    return None


def get_event_by_round(
    year: int, round_number: int, *, backend: ScheduleBackend | None = None
) -> Event:
    """Get event by round number."""
    if round_number is None:
        # EventSchedule.get_event_by_round's message for a missing round.
        raise ValueError("get_event_by_round() missing 1 required argument: 'round_number'")
    event_name = _resolve_event_round(year, cast("numbers.Real", round_number), backend)
    return _get_event_for_year(year, event_name, backend)


def get_event_by_name(
    year: int, name: str, exact_match: bool = False, *, backend: ScheduleBackend | None = None
) -> Event:
    """Get event by name with optional fuzzy matching.

    A fuzzy match is performed to find the event that best matches the
    given name. Fuzzy matching is performed using the country, location,
    name and officialName of each event.

    Args:
        year: Championship year.
        name: The name of the event. For example,
            ``get_event_by_name(2024, "british")`` and
            ``get_event_by_name(2024, "silverstone")`` will both return the
            event for the British Grand Prix.
        exact_match: Search only for exact query matches instead of
            using fuzzy search.
        backend: Schedule backend (see :func:`get_event_schedule`).
    """
    return _get_event_for_year(
        year, _resolve_event_name(year, name, exact_match=exact_match, backend=backend), backend
    )


def _resolve_event_name(
    year: int, name: str, exact_match: bool = False, backend: ScheduleBackend | None = None
) -> str:
    """Season event name ``name`` resolves to; raises like :func:`get_event_by_name`.

    Memoized per season record and ``(name, exact_match)``; the record is
    per schedule backend and is replaced when a refresh changes the calendar,
    so a memoized answer never outlives the schedule it was resolved against.
    """
    record = _get_year_schedule(year, backend)
    key = (name, exact_match)
    resolution = record.resolutions.get(key)
    if resolution is None:
        resolution = _match_event_name_unlogged(
            year, list(record.events), name, exact_match, lambda: record
        )
        if len(record.resolutions) >= _RESOLUTION_MEMO_MAX:
            record.resolutions.clear()
        record.resolutions[key] = resolution
    event, log_line = resolution
    if log_line is not None:
        logger.log(log_line[0], log_line[1], *log_line[2])
    if event is None:
        alias_targets = () if exact_match else _event_alias_targets(name)
        if alias_targets:
            raise EventNotInSeasonError(
                f"'{name}' refers to the {alias_targets[0]}, which is not on the {year} calendar"
            )
        if not record.events:
            raise ValueError(f"No events found for {year}")
        if exact_match:
            # A KeyError too, as fastf1's exact search raises.
            raise ExactEventNotFoundError(f"No exact match found for event '{name}' in {year}")
        # fastf1's name for a fuzzy search below the score floor; an
        # EventNotFoundError (and ValueError), so existing handlers still catch it.
        raise FuzzyMatchError(f"No event matching '{name}' in {year}")
    return event


def _schedule_lib(lib: str) -> str:
    """``"pandas"`` or ``"polars"`` for a schedule ``lib`` argument (pandas without polars)."""
    if lib not in ("pandas", "polars"):
        raise ValueError(f"Unknown schedule lib {lib!r}; use 'pandas' or 'polars'")
    if lib == "polars":
        from .core_utils.runtime import import_supported_polars

        if import_supported_polars() is None:
            logger.warning("Polars not available, falling back to pandas")
            return "pandas"
    return lib


def _schedule_event_metadata(
    year: int, backend: ScheduleBackend | None
) -> list[tuple[str, dict[str, Any] | None]]:
    """``(event name, metadata with the circuit columns joined)`` of every schedule row."""
    metadata_dict = _resolve_year_payload(year, backend).get("metadata", {})
    if not isinstance(metadata_dict, dict):
        metadata_dict = {}
    return [
        (event_name, _event_metadata(year, metadata_dict.get(event_name), backend))
        for event_name in _get_events_cached(year, backend)
    ]


def _schedule_native_rows(year: int, backend: ScheduleBackend | None) -> list[dict[str, Any]]:
    """Every schedule row as :func:`_event_row` builds it (ISO date strings, no pandas)."""
    return [
        _event_row_from_metadata(year, event_name, metadata, backend)
        for event_name, metadata in _schedule_event_metadata(year, backend)
    ]


def _frame_columns(rows: list[dict[str, Any]]) -> list[str]:
    """Column labels of a frame built from ``rows``: keys in order of first appearance.

    The order ``pandas.DataFrame(list_of_dicts)`` gives; a testing event's
    three-session row before a race row puts ``Session4``/``Session5`` last.
    """
    columns: dict[str, None] = {}
    for row in rows:
        for key in row:
            columns.setdefault(key, None)
    return list(columns)


def _iso_datetime(value: Any, *, date_only: bool = False, local: bool = False) -> datetime | None:
    """A schedule ISO string as a naive :class:`datetime` (``None`` when empty).

    ``local`` keeps the wall-clock time of an offset-carrying string (the
    track's local time); otherwise an offset is converted to naive UTC.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value:
        parsed = datetime.fromisoformat(value.split("T")[0] if date_only else value)
    else:
        return None
    if parsed.tzinfo is not None:
        if local:
            return parsed.replace(tzinfo=None)
        return parsed.astimezone(UTC).replace(tzinfo=None)
    return parsed


def _polars_column_kind(column: str) -> str:
    """How a schedule column is typed in the polars schedule (see :func:`get_event_schedule`)."""
    if column == "RoundNumber":
        return "int"
    if column == "F1ApiSupport":
        return "bool"
    if column in ("CircuitLatitude", "CircuitLongitude"):
        return "float"
    if column == "EventDate":
        return "date"
    if column.endswith("DateUtc"):
        return "utc"
    if column.endswith("Date"):
        return "local"
    return "str"


def _polars_column_values(kind: str, values: list[Any]) -> list[Any]:
    if kind == "int":
        return [None if v is None or isinstance(v, bool) else int(v) for v in values]
    if kind == "bool":
        return [None if v is None else bool(v) for v in values]
    if kind == "float":
        return [None if v is None else float(v) for v in values]
    if kind in ("date", "utc", "local"):
        # Microseconds since the epoch: polars builds a Datetime Series from
        # Python datetimes through a query plan (~5 ms for the first, 0.5 ms
        # each after), from integers with an eager cast.
        parsed = [_iso_datetime(v, date_only=kind == "date", local=kind == "local") for v in values]
        return [
            None if v is None else (v.replace(tzinfo=UTC) - _EPOCH) // _MICROSECOND for v in parsed
        ]
    return [v if isinstance(v, str) or v is None else str(v) for v in values]


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)


def _polars_schedule_frame(rows: list[dict[str, Any]], columns: list[str]) -> Any:
    """A polars frame of schedule ``rows`` (Python lists into typed Series; no pandas)."""
    from .core_utils.runtime import import_supported_polars

    pl = cast(Any, import_supported_polars())
    dtypes = {"int": pl.Int64, "bool": pl.Boolean, "float": pl.Float64, "str": pl.String}
    series = []
    for column in columns:
        kind = _polars_column_kind(column)
        values = _polars_column_values(kind, [row.get(column) for row in rows])
        if kind in dtypes:
            series.append(pl.Series(column, values, dtype=dtypes[kind]))
        else:
            series.append(pl.Series(column, values, dtype=pl.Int64).cast(pl.Datetime("us")))
    return pl.DataFrame(series)


def _is_race_row(row: dict[str, Any]) -> bool:
    """``RoundNumber > 0`` as ``pd.to_numeric(..., errors="coerce") > 0`` reads it."""
    value = row.get("RoundNumber")
    try:
        return value is not None and float(value) > 0
    except (TypeError, ValueError):
        return False


def _event_finished(row: dict[str, Any], dt: datetime, include_testing: bool) -> bool:
    """:func:`get_events_remaining`'s drop rule on a native row.

    The last session (the third for a testing event while testing events are
    kept) started at or before ``dt``; an event without that time is not over.
    """
    testing = include_testing and str(row.get("EventFormat", "")) == "testing"
    started = _iso_datetime(row.get("Session3DateUtc" if testing else "Session5DateUtc"))
    return started is not None and started <= dt


def _polars_event_schedule(
    year: int, include_testing: bool, backend: ScheduleBackend | None
) -> Any:
    rows = _schedule_native_rows(year, backend)
    columns = _frame_columns(rows)
    if not include_testing and "RoundNumber" in columns:
        rows = [row for row in rows if _is_race_row(row)]
    return _polars_schedule_frame(rows, columns)


@overload
def get_event_schedule(
    year: int,
    include_testing: bool = True,
    *,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    lib: Literal["pandas"] = "pandas",
) -> EventSchedule: ...


@overload
def get_event_schedule(
    year: int,
    include_testing: bool = True,
    *,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    lib: Literal["polars"],
) -> pl.DataFrame: ...


def get_event_schedule(
    year: int,
    include_testing: bool = True,
    *,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    lib: Literal["pandas", "polars"] = "pandas",
) -> EventSchedule | pl.DataFrame:
    """Return FastF1-compatible event schedule for a specific season.

    Args:
        year: Championship year (1950 onward).
        include_testing: Keep pre-season testing events (f1schedule only).
        backend: ``"fastf1"`` or ``"f1timing"`` read the f1schedule calendar
            (2018 onward, local session times); ``"ergast"`` builds the
            schedule from the Ergast race table (1950 onward, UTC times,
            estimated practice times for old seasons). ``None`` uses
            f1schedule from 2018 (Ergast when it has no season yet) and
            Ergast before.
        force_ergast: Deprecated alias of ``backend="ergast"``.
        lib: ``"pandas"`` (default) returns fastf1's :class:`EventSchedule`.
            ``"polars"`` returns a plain ``polars.DataFrame`` with the same
            rows and columns, built without importing pandas (~400 ms):
            ``RoundNumber`` is ``Int64``, ``F1ApiSupport`` ``Boolean``, the
            circuit coordinates ``Float64``, ``EventDate`` and every
            ``Session{i}DateUtc`` a naive ``Datetime("us")`` (as the pandas
            columns), ``Session{i}Date`` a naive ``Datetime("us")`` holding the
            local track time (the pandas column holds tz-aware datetimes; the
            offset is in ``GmtOffset``), every other column ``String``. Missing
            values are null where pandas has ``NaN``/``NaT``/``None``. The
            frame has no ``year``/``backend`` attributes and no event methods.
    """
    backend = _normalize_backend(backend, force_ergast)
    if _schedule_lib(lib) == "polars":
        return _polars_event_schedule(year, include_testing, backend)

    import pandas as pd

    from .event_frames import EventSchedule, _event_data

    # The rows hold the values each event's Series would (``Event(...).to_dict()``),
    # built without the 25 Series.
    rows = [
        _event_data(year, event_name, metadata, backend)
        for event_name, metadata in _schedule_event_metadata(year, backend)
    ]

    schedule = EventSchedule(rows)
    schedule.year = year
    schedule.backend = backend
    if include_testing or "RoundNumber" not in schedule.columns:
        return schedule

    rounds = pd.to_numeric(schedule["RoundNumber"], errors="coerce")
    filtered = schedule.loc[rounds > 0].copy()
    filtered.year = year
    filtered.backend = backend
    return filtered


@overload
def get_events_remaining(
    dt: datetime | None = None,
    *,
    include_testing: bool = True,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    lib: Literal["pandas"] = "pandas",
) -> EventSchedule: ...


@overload
def get_events_remaining(
    dt: datetime | None = None,
    *,
    include_testing: bool = True,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    lib: Literal["polars"],
) -> pl.DataFrame: ...


def get_events_remaining(
    dt: datetime | None = None,
    *,
    include_testing: bool = True,
    backend: ScheduleBackend | None = None,
    force_ergast: bool = False,
    lib: Literal["pandas", "polars"] = "pandas",
) -> EventSchedule | pl.DataFrame:
    """Events of the season of ``dt`` (default: now, UTC) that have not finished yet.

    An event is kept while its last session (the third session for testing
    events) starts after ``dt``.

    Args:
        dt: Reference time (naive UTC). Defaults to the current UTC time.
        include_testing: Keep pre-season testing events.
        backend: Schedule backend (see :func:`get_event_schedule`).
        force_ergast: Deprecated alias of ``backend="ergast"``.
        lib: ``"pandas"`` (default) or ``"polars"`` (the polars schedule of
            :func:`get_event_schedule`, built without importing pandas).
    """
    if dt is None:
        dt = datetime.now(UTC).replace(tzinfo=None)
    if _schedule_lib(lib) == "polars":
        backend = _normalize_backend(backend, force_ergast)
        rows = _schedule_native_rows(dt.year, backend)
        columns = _frame_columns(rows)
        if not include_testing and "RoundNumber" in columns:
            rows = [row for row in rows if _is_race_row(row)]
        rows = [row for row in rows if not _event_finished(row, dt, include_testing)]
        return _polars_schedule_frame(rows, columns)

    import pandas as pd

    events = get_event_schedule(
        dt.year, include_testing=include_testing, backend=backend, force_ergast=force_ergast
    )
    if events.empty:
        return events
    if not include_testing:
        # An event without a race time (no UTC offset parsed, or none
        # published yet) is not over: keep it, as the loop below does.
        race_dates = pd.to_datetime(events["Session5DateUtc"])
        result = events.loc[race_dates.isna() | (race_dates > dt)]
        result.year = events.year
        result.backend = events.backend
        return result

    # Whole columns as lists: ``iterrows`` built a Series per event (~0.4 ms each).
    columns = events.columns
    formats = events["EventFormat"].tolist() if "EventFormat" in columns else [""] * len(events)
    dates = {
        column: events[column].tolist() if column in columns else None
        for column in ("Session3DateUtc", "Session5DateUtc")
    }
    indexes_to_drop = []
    for position, idx in enumerate(events.index):
        testing = str(formats[position]) == "testing"
        values = dates["Session3DateUtc" if testing else "Session5DateUtc"]
        session_date = pd.Timestamp(values[position]) if values is not None else pd.NaT
        if not pd.isna(session_date) and session_date <= dt:
            indexes_to_drop.append(idx)
    result = events.drop(index=indexes_to_drop)
    result.year = events.year
    result.backend = events.backend
    return result


def get_testing_event(
    year: int, test_number: int, *, backend: ScheduleBackend | None = None
) -> Event:
    """The ``test_number``-th pre-season testing event of ``year`` (1-based).

    Raises:
        ValueError: ``backend="ergast"`` (Ergast has no testing events) or no such test.
    """
    return _get_event_for_year(year, _testing_event_name(year, test_number, backend), backend)


def _testing_event_name(year: int, test_number: int, backend: ScheduleBackend | None) -> str:
    """``EventName`` of the ``test_number``-th testing event, without pandas.

    The rows of ``get_event_schedule(year, backend=backend)`` whose ``EventFormat``
    is ``"testing"``, in a stable sort on the ``EventDate`` day (a missing date
    last), as the schedule frame orders them. A polars script that calls
    :func:`get_testing_session` then never imports pandas (Paros P10).
    """
    if backend == "ergast":
        raise ValueError("The 'ergast' backend does not support testing events.")
    testing: list[tuple[bool, str, str]] = []
    for event_name, metadata in _schedule_event_metadata(year, backend):
        row = metadata or {}
        if row.get("EventFormat", "conventional") != "testing":
            continue
        date = row.get("EventDate")
        day = date.split("T")[0] if date and isinstance(date, str) else ""
        testing.append((not day, day, str(row.get("EventName", event_name))))
    testing.sort(key=lambda item: item[:2])
    if test_number < 1 or test_number > len(testing):
        raise ValueError(f"Testing event number {test_number} does not exist in {year}")
    return testing[test_number - 1][2]


def get_testing_session(
    year: int, test_number: int, session_number: int, *, backend: ScheduleBackend | None = None
):
    """Session ``session_number`` (1-based) of a pre-season testing event."""
    from .core import get_session

    event_name = _testing_event_name(year, test_number, backend)
    session_name = _event_session_name(year, event_name, session_number, backend)
    return get_session(year, event_name, session_name, backend=backend)
