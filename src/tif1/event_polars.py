"""The event of a polars session, without pandas.

``Session.event`` returned the pandas :class:`tif1.events.Event` on both backends, so
one ``session.event["EventName"]`` in a chart title imported pandas into a polars
script (~320 ms). :class:`PolarsEvent` holds the same labels and values in a dict.
This module must not import pandas, polars or numpy.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from . import events as _events

if TYPE_CHECKING:
    from collections.abc import ItemsView, Iterator, KeysView, ValuesView

    from .event_frames import Event
    from .types import ScheduleBackend

# pandas' ``display.max_colwidth`` (50): a longer value is cut in the printed event.
# A Series that holds floats prints every value behind one of these characters.
_REPR_WIDTH = 50
_SESSION_LABELS = ("Session1", "Session2", "Session3", "Session4", "Session5")


def _native_values(row: dict[str, Any]) -> dict[str, Any]:
    """``events._event_row`` with its ISO dates parsed as ``event_frames._event_data`` does.

    The same rules with stdlib values: a ``datetime`` where the pandas event holds a
    ``Timestamp``, ``None`` where it holds ``NaT``. Local session dates are the same
    tz-aware ``datetime`` in both.
    """
    gmt_offset = _events._parse_gmt_offset(row.get("GmtOffset"))
    data = dict(row)
    for key, value in row.items():
        if not value or not key.endswith(("Date", "DateUtc")):
            continue
        if key == "EventDate":
            data[key] = datetime.fromisoformat(value.split("T")[0])
        elif key.endswith("DateUtc"):
            data[key] = datetime.fromisoformat(value)
        elif gmt_offset is not None:
            data[key] = datetime.fromisoformat(value).replace(tzinfo=timezone(gmt_offset))
    return data


class PolarsEvent:
    """One schedule row with the everyday interface of :class:`tif1.events.Event`.

    ``event["EventName"]``, ``event.EventName``, ``event.get(...)``, ``keys()``,
    ``items()``, ``in``, ``len()`` and ``repr`` work as on the pandas event, and
    iteration gives the values, as a Series does. Dates are stdlib ``datetime`` objects
    and a missing date is ``None``, as in the rest of a polars session. ``==`` compares
    whole events, and the event is read-only. :meth:`to_pandas` returns the pandas event
    for everything else.
    """

    __slots__ = ("_backend", "_event_name", "_row", "_year")
    __hash__ = None  # as a Series

    def __init__(
        self,
        year: int,
        event_name: str,
        row: dict[str, Any],
        backend: ScheduleBackend | None = None,
    ) -> None:
        self._year = year
        self._event_name = event_name
        self._row = _native_values(row)
        self._backend: ScheduleBackend | None = backend

    @property
    def year(self) -> int:
        return self._year

    @property
    def name(self) -> Any:
        """The championship round, as the ``name`` of the pandas event."""
        return self._row.get("RoundNumber", 0)

    @property
    def index(self) -> list[str]:
        """The labels, in order."""
        return list(self._row)

    def __getitem__(self, key: Any) -> Any:
        """The value of a label; a list of labels gives a ``dict``, as on ``PolarsLap``."""
        if isinstance(key, str):
            return self._row[key]
        if isinstance(key, list | tuple):
            return {label: self._row[label] for label in key}
        raise KeyError(key)

    def __getattr__(self, name: str) -> Any:
        # Private names never reach the row: copy and pickle probe an empty instance.
        if not name.startswith("_") and name in self._row:
            return self._row[name]
        raise AttributeError(
            f"{type(self).__name__!r} object has no attribute {name!r}; "
            "event.to_pandas() returns the pandas event"
        )

    def __array__(self, *_args: Any, **_kwargs: Any) -> Any:
        # pd.DataFrame(event) and pd.isna(event) come here: from the bare values they
        # would answer without the labels.
        raise TypeError("A PolarsEvent is not an array; use event.to_pandas()")

    def __getstate__(self) -> Any:
        # Pickle protocols 0 and 1 refuse a class with slots and no such method.
        return super().__getstate__()

    def __dir__(self) -> list[str]:
        return [*super().__dir__(), *self._row]

    def __contains__(self, key: object) -> bool:
        return key in self._row

    def __iter__(self) -> Iterator[Any]:
        return iter(self._row.values())

    def __len__(self) -> int:
        return len(self._row)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, PolarsEvent):
            return NotImplemented
        return self._year == other._year and self._row == other._row

    def __repr__(self) -> str:
        # The text pandas prints for the Series of this row.
        width = _REPR_WIDTH - any(isinstance(value, float) for value in self)
        texts = [str(value) for value in self]
        texts = [text if len(text) <= width else f"{text[: width - 3]}..." for text in texts]
        labels, values = max(map(len, self._row)), max(map(len, texts))
        lines = [
            f"{label:<{labels}}    {text:>{values}}"
            for label, text in zip(self._row, texts, strict=True)
        ]
        return "\n".join([*lines, f"Name: {self.name}, dtype: object"])

    def get(self, key: str, default: Any = None) -> Any:
        """Value of ``key``, or ``default``."""
        return self._row.get(key, default)

    def keys(self) -> KeysView[str]:
        return self._row.keys()

    def values(self) -> ValuesView[Any]:
        return self._row.values()

    def items(self) -> ItemsView[str, Any]:
        return self._row.items()

    def to_dict(self) -> dict[str, Any]:
        """The event as a new ``dict``."""
        return dict(self._row)

    def to_pandas(self) -> Event:
        """The pandas :class:`tif1.events.Event` of the same schedule row (imports pandas)."""
        return _events._get_event_for_year(self._year, self._event_name, self._backend)

    def is_testing(self) -> bool:
        """True when this event is a pre-season testing event."""
        return self._row.get("EventFormat") == "testing"

    def get_session_name(self, identifier: int | str) -> str:
        """Full session name of a session number, abbreviation or name.

        Raises:
            ValueError: The identifier is invalid or matches no session of this event.
        """
        return _events._event_session_name(self._year, self._event_name, identifier, self._backend)

    def get_session_date(self, identifier: int | str, utc: bool = False) -> datetime | None:
        """Date and time of a session: local and tz-aware, or naive UTC with ``utc=True``.

        ``None`` when the schedule has no date (``NaT`` on the pandas event).

        Raises:
            ValueError: No session matches, or only its UTC time is known and ``utc`` is false.
        """
        session_name = self.get_session_name(identifier)
        missing = [label for label in _SESSION_LABELS if label not in self._row]
        if missing:
            raise KeyError(f"{missing} not in index")
        label = next((key for key in _SESSION_LABELS if self._row[key] == session_name), None)
        if label is None:
            raise ValueError(f"Session type '{identifier}' does not exist for this event")

        date_utc = self._row[f"{label}DateUtc"]
        if utc:
            return date_utc or None
        date = self._row[f"{label}Date"]
        if date is None and date_utc is not None:
            raise ValueError("Local timestamp is not available")
        # Without a GMT offset the row keeps the schedule's ISO string.
        return datetime.fromisoformat(date) if date and isinstance(date, str) else date or None

    def get_session(
        self, identifier: int | str | None = None, *, session_name: int | str | None = None
    ) -> Any:
        """A session of this event; ``session_name`` is an alias of ``identifier``.

        Raises:
            ValueError: Neither or both arguments were given, or no session matches.
        """
        if session_name is not None:
            if identifier is not None:
                raise ValueError(
                    "Cannot pass both `identifier` and `session_name`; "
                    "`session_name` is an alias of `identifier`."
                )
            identifier = session_name
        if identifier is None:
            raise ValueError("get_session() missing 1 required argument: 'identifier'")

        from .core import get_session

        return get_session(
            self._year,
            self._event_name,
            self.get_session_name(identifier),
            backend=self._backend,
        )

    def get_race(self) -> Any:
        """Return the race session."""
        return self.get_session("Race")

    def get_qualifying(self) -> Any:
        """Return the qualifying session."""
        return self.get_session("Qualifying")

    def get_sprint(self) -> Any:
        """Return the sprint session."""
        return self.get_session("Sprint")

    def get_sprint_shootout(self) -> Any:
        """Return the sprint shootout session."""
        return self.get_session("Sprint Shootout")

    def get_sprint_qualifying(self) -> Any:
        """Return the sprint qualifying session."""
        return self.get_session("Sprint Qualifying")

    def get_practice(self, number: int) -> Any:
        """Return practice session ``number`` (1, 2 or 3)."""
        return self.get_session(f"Practice {number}")


# pandas reads the labels of any Mapping: pd.Series(event) and pd.DataFrame([event]) keep
# them. Registered, not inherited: a Mapping iterates over its keys, an event over its values.
Mapping.register(PolarsEvent)
