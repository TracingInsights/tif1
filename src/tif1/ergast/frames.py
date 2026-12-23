"""The pandas response classes of :mod:`tif1.ergast.interface` (Corinth C3).

They subclass ``pandas.DataFrame``/``Series``, so defining them imports pandas
(~340-390 ms in a fresh process). They live here and :mod:`tif1.ergast.interface`
resolves them on first use (module ``__getattr__``), so ``from tif1.ergast
import Ergast`` does not import pandas and a cold query can fetch its files
while pandas imports (``interface._execute_overlapped``). Their public path,
``__module__``, repr and pickling stay ``tif1.ergast.interface``.
"""

from __future__ import annotations

import datetime
import math
from typing import Any, ClassVar, Self, cast

import numpy as np
import pandas as pd
import pyarrow as pa

from tif1.ergast import structure
from tif1.ergast.interface import ErgastResponseMixin

_PUBLIC_MODULE = "tif1.ergast.interface"
_MISSING_KINDS = {type(None), float}
_ArrowStringArray: Any = pd.arrays.ArrowStringArray  # the stubs lack ``dtype=``


def _typed_columns(columns: dict[str, list]) -> dict[str, Any]:
    """Flattened columns as the arrays pandas infers from them (Mycenae M6).

    pandas converts every list to an object array and inspects its cells; the
    cast functions leave few kinds of cells, so one ``set`` of types names the
    array. A column of unclear kind stays a list for pandas to infer.
    """
    typed: dict[str, Any] = {}
    str_dtype: Any = None
    for name, values in columns.items():
        kinds = set(map(type, values))
        if str_dtype is None and str in kinds:
            # What pandas infers for text under the options in force; the
            # frame's other text columns take the same dtype.
            inferred = pd.Series(values).array
            array = inferred if type(inferred) is _ArrowStringArray else None
            str_dtype = None if array is None else array.dtype
        else:
            array = _typed_array(values, kinds, str_dtype)
        typed[name] = values if array is None else array
    return typed


def _none_for_nan(values: list) -> list:
    """``values`` with ``None`` for the NaN filler (numpy reads only ``None`` as NaT)."""
    return [None if type(v) is float and math.isnan(v) else v for v in values]


def _typed_array(values: list, kinds: set[type], str_dtype: Any) -> Any:
    """The array of a column whose cells are of one clean kind, else None."""
    try:
        if kinds in ({str}, {str, float}):
            cells = pa.array(values, type=pa.large_string(), from_pandas=True)
            return _ArrowStringArray(cells, dtype=str_dtype)
        if kinds == {int}:
            return np.array(values, dtype="int64")
        if kinds == {float}:
            return np.array(values, dtype="float64")
        if kinds == {int, float}:
            array = np.array(values, dtype="float64")
            # Beyond 2**53 the integers are not exact: leave them to pandas.
            return array if np.nanmax(np.abs(array)) < 2**53 else None
        missing = kinds & _MISSING_KINDS
        if kinds - missing == {datetime.timedelta}:
            cells = _none_for_nan(values) if float in missing else values
            return np.array(cells, dtype="m8[us]")
        if kinds - missing == {datetime.datetime}:
            cells = _none_for_nan(values) if float in missing else values
            if any(v is not None and v.tzinfo is not None for v in cells):
                return None
            return np.array(cells, dtype="M8[us]")
        if kinds - missing == {datetime.time}:
            array = np.empty(len(values), dtype=object)
            array[:] = values
            return array
    except (OverflowError, TypeError, ValueError):
        pass
    return None


class ErgastResultFrame(pd.DataFrame):
    """A pandas ``DataFrame`` built from flattened Ergast response data.

    Args:
        data: Passed to the DataFrame constructor (``None`` when ``response`` is given).
        category: A category from ``tif1.ergast.structure`` describing ``response``.
        response: JSON-like Ergast response data to flatten into ``data``.
        auto_cast: Cast values from their string form to the matching type.
    """

    _metadata: ClassVar[list[str]] = []

    def __new__(cls, *args: Any, **kwargs: Any) -> Self:  # noqa: ARG004
        """Allow DataFrame-style subclass construction with the ``response`` keywords."""
        return super().__new__(cls)

    def __init__(
        self,
        data: Any = None,
        *,
        category: dict | None = None,
        response: list | None = None,
        auto_cast: bool = True,
        **kwargs: Any,
    ) -> None:
        if data is not None and response is not None:
            raise ValueError(f"Cannot initialize {type(self)} with `data` and `response`.")
        if data is None and response is not None:
            if category is None:
                raise ValueError("`category` is required to build a frame from `response`.")
            data = self._prepare_response(response, category, auto_cast)
            if not kwargs:  # index=, columns=, dtype=, copy= act on the lists
                data = _typed_columns(data)
        cast(Any, super()).__init__(data, **kwargs)

    @classmethod
    def _prepare_response(cls, response: list, category: dict, auto_cast: bool) -> dict[str, list]:
        return structure.flatten_rows(response, category, auto_cast)

    @property
    def _constructor(self):
        return ErgastResultFrame

    @property
    def _constructor_sliced(self):
        return ErgastResultSeries

    @property
    def base_class_view(self) -> pd.DataFrame:
        """The same data as a plain :class:`pandas.DataFrame` (fastf1 parity)."""
        return pd.DataFrame(self)


class ErgastResultSeries(pd.Series):
    """A pandas ``Series`` row/column of an :class:`ErgastResultFrame`."""

    _metadata: ClassVar[list[str]] = []

    @property
    def _constructor(self):
        return ErgastResultSeries

    @property
    def _constructor_expanddim(self):
        return ErgastResultFrame


class ErgastSimpleResponse(ErgastResponseMixin, ErgastResultFrame):
    """Simple Ergast result data as a pandas ``DataFrame`` with paging."""

    _internal_names: ClassVar[list[str]] = [
        *getattr(pd.DataFrame, "_internal_names", []),
        *ErgastResponseMixin._internal_names,
    ]
    _internal_names_set: ClassVar[set[str]] = set(_internal_names)

    @property
    def _constructor(self) -> type[ErgastResultFrame]:
        # A slice is no longer a full response: drop the paging mixin.
        return ErgastResultFrame


for _cls in (ErgastResultFrame, ErgastResultSeries, ErgastSimpleResponse):
    _cls.__module__ = _PUBLIC_MODULE

__all__ = ["ErgastResultFrame", "ErgastResultSeries", "ErgastSimpleResponse"]
