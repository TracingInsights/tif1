"""NM9 parity: every changed pandas selection against another tree's ``models.py``.

Usage: PYTHONPATH=<candidate>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm9_compare.py <control>/src/tif1/models.py

The control module is loaded beside the candidate's as ``tif1._models_control``; both
get the same frame and must give the same rows, dtypes, index, columns and exceptions.
"""

import importlib.util
import sys

import numpy as np
import pandas as pd

import tif1
from tif1 import models

SESSIONS = ((2025, 4, "R"), (2025, 4, "Q"), (2025, 4, "FP2"), (2025, 2, "Sprint"))
OLD_SESSIONS = ((1998, 6, "R"), (2010, 14, "R"))


def load_control(path):
    """The other tree's models module under its own name."""
    spec = importlib.util.spec_from_file_location("tif1._models_control", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def outcome(fn):
    """The result of ``fn`` or its exception as comparable data."""
    try:
        return fn()
    except Exception as exc:  # the comparison covers exceptions too
        return (type(exc).__name__, str(exc))


def check(want, got, what):
    """Assert that two outcomes are the same."""
    assert type(want).__name__ == type(got).__name__, (what, type(want), type(got))
    if isinstance(want, pd.DataFrame):
        assert want.session is got.session, what
        assert type(want.index) is type(got.index), (what, want.index, got.index)
        if isinstance(want.index, pd.RangeIndex):
            assert str(want.index) == str(got.index), what  # start, stop, step, name
        assert [b.dtype for b in want._mgr.blocks] == [b.dtype for b in got._mgr.blocks], what
        pd.testing.assert_frame_equal(
            pd.DataFrame(want), pd.DataFrame(got), check_exact=True, check_index_type="exact"
        )
    elif isinstance(want, pd.Series):
        assert want.session is got.session, what
        assert [type(v) for v in want] == [type(v) for v in got], what
        pd.testing.assert_series_equal(pd.Series(want), pd.Series(got), check_exact=True)
    else:
        assert want == got, (what, want, got)


def variants(laps):
    """The table as users hand it on: whole, filtered, sorted, stacked, retyped, broken."""
    plain = pd.DataFrame(laps)
    yield "whole", plain
    yield "empty", plain.iloc[:0]
    yield "one row", plain.iloc[5:6]
    yield "tail", plain.iloc[40:]
    yield "step", plain.iloc[::3]
    yield "reversed", plain.iloc[::-1]
    yield "filtered", plain[plain["LapNumber"] > 3]
    yield "sorted", plain.sort_values("LapTime")
    yield "stacked", pd.concat([plain, plain])
    yield "reset", plain[plain["LapNumber"] > 3].reset_index(drop=True)
    yield "str index", plain.set_axis([f"r{i}" for i in range(len(plain))])
    yield "date index", plain.set_axis(pd.date_range("2025", periods=len(plain)))
    named = plain.copy()
    named.index.name = "row"
    yield "named index", named
    text = plain.copy()
    for name in ("Driver", "Team"):
        text[name] = text[name].astype("str")
    yield "text", text
    for tag, dtype in (("Int64", "Int64"), ("string", "string"), ("category", "category")):
        yield (
            tag,
            plain.assign(
                DriverNumber=pd.to_numeric(plain["DriverNumber"]).astype("Int64").astype(dtype)
            ),
        )
    numbers = plain["DriverNumber"].astype(object)
    yield "int objects", plain.assign(DriverNumber=numbers.map(int).astype(object))
    for tag, hole in (("None", None), ("nan", np.nan), ("NA", pd.NA)):
        holes = numbers.copy()
        holes.iloc[::7] = hole
        drivers = plain["Driver"].copy()
        drivers.iloc[::5] = np.nan
        yield f"holes {tag}", plain.assign(DriverNumber=holes, Driver=drivers)
    yield "times in ms", plain.assign(LapTime=plain["LapTime"].astype("m8[ms]"))
    yield "no times", plain.assign(LapTime=pd.NaT)
    yield "times in s", plain.assign(LapTime=plain["LapTime"].dt.total_seconds())
    yield "nullable flags", plain.assign(IsPersonalBest=plain["IsPersonalBest"].astype("boolean"))
    for name in ("Driver", "DriverNumber", "Team", "LapTime", "IsPersonalBest"):
        yield f"no {name}", plain.drop(columns=name)
    yield "twice Driver", pd.concat([plain, plain[["Driver"]]], axis=1)


def main():
    """Compare every selection on every session and variant."""
    control = load_control(sys.argv[1])
    count = 0
    for year, rnd, ident in SESSIONS + OLD_SESSIONS:
        session = tif1.get_session(year, rnd, ident, lib="pandas")
        if year >= 2018:
            session.load(telemetry=False)
        codes = [str(c) for c in session.laps["Driver"].dropna().unique()]
        numbers = [str(n) for n in session.laps["DriverNumber"].dropna().unique()]
        teams = [str(t) for t in session.laps["Team"].dropna().unique()]
        lists = [
            codes[:2], [codes[0], codes[-1]], [codes[0], numbers[1]], numbers[:3], [],
            ["ZZZ"], [codes[1], "ZZZ"], set(codes), {"driver": codes[1]}, session.get_driver(codes[0]),
        ]  # fmt: skip
        for tag, frame in variants(session.laps):
            old, new = control.Laps(frame, session=session), models.Laps(frame, session=session)
            calls = [("pick_drivers", (a,)) for a in [*codes, *numbers, *lists, codes[0].lower()]]
            calls += [("pick_drivers", (int(numbers[0]),)), ("pick_drivers", ("999",))]
            calls += [
                ("pick_driver", (a,)) for a in [*codes[:4], *numbers[:4], "ZZZ", codes[0].lower()]
            ]
            calls += [
                (m, (t,)) for m in ("pick_team", "pick_teams") for t in [*teams, "None", None]
            ]
            calls += [("pick_teams", (teams[:2],))]
            for name, args in calls:
                what = (year, rnd, ident, tag, name, args)
                want = outcome(lambda o=old, n=name, a=args: getattr(o, n)(*a))
                got = outcome(lambda o=new, n=name, a=args: getattr(o, n)(*a))
                check(want, got, what)
                count += 1
                if isinstance(want, pd.DataFrame):
                    for only in (False, True):
                        check(
                            outcome(lambda w=want, o=only: w.pick_fastest(only_by_time=o)),
                            outcome(lambda g=got, o=only: g.pick_fastest(only_by_time=o)),
                            (*what, "pick_fastest", only),
                        )
                        count += 1
        print(year, rnd, ident, "ok", count, flush=True)


if __name__ == "__main__":
    main()
