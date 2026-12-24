"""Nemea NM6: ``tif1.utils`` timings and answers of two source trees.

    python tools/perf/nemea_nm6_utils.py ab --control-src C/src --candidate-src N/src \
        --lib polars --pairs 8 [--flow delta|once|import|dates]
    PYTHONPATH=<tree>/src python tools/perf/nemea_nm6_utils.py answers --out answers.txt
    diff <(control answers) <(candidate answers)

``ab`` runs fresh processes in the order control, control again (the A/A arm),
candidate, rotated per pair, offline on the cache in ``TIF1_CACHE_DIR``. The flows:

* ``delta``: ``delta_time`` of two race laps, first call (with the module's import) and
  the median of 20 more.
* ``once``: the first call only, for the wall of a script with one comparison.
* ``import``: a script that imports the module and uses only ``recursive_dict_get``.
* ``dates``: 1,000 ISO strings through ``to_datetime`` and ``to_timedelta``.

``wall`` is the whole process. ``answers`` writes one line per input of every helper
(value bits, dtypes, index, class or the error), to be compared between two trees.
Pitfall: ``pandas`` is imported inside the first call of a candidate and at the import of
the module in the control, so compare ``first`` (import and call), never the call alone.
"""

import argparse
import datetime as dt
import hashlib
import json
import os
import random
import statistics
import subprocess
import sys
import time
import warnings
from pathlib import Path

GP = "Bahrain Grand Prix"


def _laps(lib, kind="R"):
    import tif1

    session = tif1.get_session(2025, GP, kind, lib=lib)
    session.load()
    return session


def worker(lib: str, flow: str) -> dict[str, float]:
    """The timings of one fresh process, in ms."""
    clock = time.perf_counter
    out = {}
    if flow == "dates":
        from tif1 import utils

        utils.to_datetime("2020-01-01")
        for name, func, text in (
            ("to_datetime_1000", utils.to_datetime, "2020-01-01T10:11:12.123"),
            ("to_timedelta_1000", utils.to_timedelta, "1:23.456"),
        ):
            start = clock()
            for _ in range(1000):
                func(text)
            out[name] = (clock() - start) * 1e3
        return out
    session = _laps(lib)
    first, second = (session.laps.pick_drivers(driver).pick_fastest() for driver in ("VER", "NOR"))
    first.get_car_data()
    second.get_car_data()
    start = clock()
    from tif1 import utils

    if flow == "import":
        utils.recursive_dict_get({"a": {"b": 1}}, "a", "b")
        out["import"] = (clock() - start) * 1e3
        return out
    utils.delta_time(first, second)
    out["first"] = (clock() - start) * 1e3
    if flow == "once":
        return out
    calls = []
    for _ in range(20):
        start = clock()
        utils.delta_time(first, second)
        calls.append((clock() - start) * 1e3)
    out["repeat"] = statistics.median(calls)
    return out


def ab(args) -> None:
    """Interleaved fresh processes; medians and pairs won against the control."""
    arms = {"control": args.control_src, "same": args.control_src, "candidate": args.candidate_src}
    rows = {name: [] for name in arms}
    names = list(arms)
    for pair in range(-1, args.pairs):  # pair -1 warms the page cache and the .pyc files
        shift = pair % 3
        for name in names[shift:] + names[:shift]:
            start = time.perf_counter()
            run = subprocess.run(
                [sys.executable, __file__, "worker", "--lib", args.lib, "--flow", args.flow],
                env={**os.environ, "PYTHONPATH": arms[name], "TIF1_OFFLINE_MODE": "true"},
                capture_output=True,
                text=True,
                check=True,
            )
            wall = (time.perf_counter() - start) * 1e3
            if pair >= 0:
                rows[name].append({**json.loads(run.stdout.splitlines()[-1]), "wall": wall})
    print(f"{args.flow} {args.lib}, {args.pairs} pairs: median control / same / candidate, wins")
    for step in rows["control"][0]:
        series = {name: [row[step] for row in rows[name]] for name in arms}
        wins = {
            name: sum(a < b for a, b in zip(series[name], series["control"], strict=True))
            for name in ("same", "candidate")
        }
        medians = " / ".join(f"{statistics.median(series[name]):8.2f}" for name in arms)
        print(f"  {step:18s} {medians}   same {wins['same']}, candidate {wins['candidate']}")


def _describe(value) -> str:
    """Class, dtypes, index and value bits of ``value``."""
    import numpy as np
    import pandas as pd

    if isinstance(value, tuple):
        return " | ".join(_describe(item) for item in value)
    if isinstance(value, pd.DataFrame):
        parts = [f"{name!r}: {_describe(value[name])}" for name in value.columns]
        return f"{type(value).__name__} {value.columns!r} {value.index!r} {parts}"
    if isinstance(value, pd.Series):
        if isinstance(value.dtype, pd.CategoricalDtype):
            data = (value.cat.codes.dtype, value.cat.codes.tolist(), value.cat.categories)
            return f"cat {value.cat.ordered} {data!r}"
        array = value.to_numpy()
        data = repr(array.tolist()).encode() if array.dtype == object else array.tobytes()
        digest = hashlib.sha256(data).hexdigest()[:16]
        flags = (value.name, repr(value.dtype), value.index, type(value.array).__name__)
        return f"{type(value).__name__} {flags!r} {len(value)} {digest}"
    if isinstance(value, np.ndarray):
        return f"{value.dtype} {value.tolist()}"
    unit, raw = getattr(value, "unit", None), getattr(value, "_value", None)
    zone = getattr(value, "tzinfo", None)
    return f"{type(value).__name__} {value!r} {unit} {raw} {type(zone).__name__} {zone!r}"


def _answer(func, *values) -> str:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            text = _describe(func(*values))
        except Exception as error:
            text = f"{type(error).__module__}.{type(error).__name__}: {error}"
    return text + "".join(f" !{item.category.__name__}" for item in caught)


def _date_inputs() -> list:
    rng = random.Random(6)
    fixed = """2020-01-01|2020-01-01T10|2020-01-01T10:11|2020-01-01 10:11:12|2020-01-01T10:11:12Z
2020-01-01T10:11:12z|2020-01-01T10:11:12+14:60|2020-01-01T10:11:12+24:00|2020-01-01T10:11:12+99:00
2020-01-01T10:11:12+23:59|2020-01-01T10:11:12-00:00|2020-01-01T10:11:12-0330|2020-01-01T10:11:12+02
2020-01-01T10:11:12 Z|2020-02-30|2020-13-01|2020-00-01|2020-01-00|0000-01-01|0000-02-30|0001-01-01
9999-12-31|9999-12-31T23:59:59.999999999|1500-01-01|1677-09-21T00:12:43.145224192
1677-09-21T00:12:43.145224193|2262-04-11T23:47:16.854775807|2262-04-11T23:47:16.854775808
2020-01-01T24:00:00|2020-01-01T24:00|2020-01-01T23:59:60|2020-01-01T23:60:00|2020-01-01T10:11:12.
2020-01-01T10:11:12,123|2020-01-01T10:11:12.1234567891|2020-01-01+02:00|2020-01-01Z|2020-01-01T
0001-01-01T00:00:00+02:00|9999-12-31T23:59:59-02:00|1900-02-29|2000-02-29|20200101|2020/01/01
01/02/2020|13/02/2020|2020-1-1|2020-01|2020|NaT||nan|None|garbage| 2020-01-01
25 May 2025|May 25, 2025 14:00|10:11:12|2020-W01-1|2020-001|\u0662\u0660\u0662\u0660-01-01"""
    texts = [*fixed.replace("\n", "|").split("|"), "2020-01-01 ", "2020-01-01\n"]
    for _ in range(3000):
        # One field in ten is drawn from a range that is wide enough to be invalid.
        def pick(low, high, wide):
            return rng.randint(0, wide) if rng.random() < 0.03 else rng.randint(low, high)

        text = f"{rng.choice((pick(1950, 2030, 9999), pick(1, 9999, 9999))):04d}"
        text += f"-{pick(1, 12, 99):02d}-{pick(1, 28, 99):02d}"
        if rng.random() < 0.9:
            text += rng.choice("T ") + f"{pick(0, 23, 99):02d}:{pick(0, 59, 99):02d}"
            if rng.random() < 0.9:
                text += f":{pick(0, 59, 99):02d}"
                if rng.random() < 0.7:
                    digits = rng.randint(1, 10)
                    text += "." + "".join(rng.choice("0123456789") for _ in range(digits))
            zone = rng.random()
            if zone < 0.2:
                text += "Z"
            elif zone < 0.5:
                text += f"{rng.choice('+-')}{pick(0, 14, 99):02d}:{pick(0, 59, 99):02d}"
        texts.append(text)
    return texts


def answers(out: Path) -> None:
    """One line per input; run it with each tree and compare the files."""
    import numpy as np
    import pandas as pd
    import polars as pl

    from tif1 import utils

    lines = [f"dt {text!r} {_answer(utils.to_datetime, text)}" for text in _date_inputs()]
    zone = dt.timezone(dt.timedelta(hours=2))
    stamp = dt.datetime(2020, 1, 1, 10, 11, 12, 5)  # noqa: DTZ001
    others = [
        None, 5, 1.5, True, float("nan"), pd.NaT, stamp, stamp.replace(fold=1), stamp.date(),
        stamp.replace(tzinfo=zone), pd.Timestamp(stamp), pd.Timestamp(stamp, tz="UTC"),
        np.datetime64("2020-01-01"), np.datetime64("2020-01-01T10:11:12.123456789"),
        np.str_("2020-01-01"), b"2020-01-01", {}, {"a": 1}, stamp - stamp, object,
    ]  # fmt: skip
    lines += [f"dt {value!r} {_answer(utils.to_datetime, value)}" for value in others]
    many = ["2020-01-01", "2020-01-02"]
    for value in (many, tuple(many), pd.Series(many), pd.Index(many), np.array(many)):
        call = lambda item: pd.Series(utils.to_datetime(item))  # noqa: E731
        lines.append(f"dt {value!r} {_answer(call, value)}")
    texts = [
        "1:23.456",
        "00:01:23.456",
        "83.456",
        "",
        "NaT",
        "garbage",
        "1 days 02:00:00",
        "-1:02.5",
    ]
    for value in [*texts, 90, 90.5, -5.5, True, None, np.int64(90), np.float64(9.5), stamp - stamp,
                  pd.Timedelta(1, "s"), float("nan"), float("inf"), 10**12, {}]:  # fmt: skip
        lines.append(f"td {value!r} {_answer(utils.to_timedelta, value)}")
    for keys in (("a", "b"), ("a", "c"), ("x",), (), ("a", "b", "c")):
        for flag in (False, True):
            found = utils.recursive_dict_get({"a": {"b": 1}}, *keys, default_none=flag)
            lines.append(f"get {keys} {flag} {found!r}")

    class Holder:
        """A lap whose telemetry is ``frame``."""

        def __init__(self, frame):
            self.frame = frame

        def get_car_data(self):
            return self.frame

    delta = utils.delta_time
    for lib in ("polars", "pandas"):
        for kind in ("R", "Q"):
            session = _laps(lib, kind)
            drivers = list(session.drivers)[:8]
            laps = [session.laps.pick_drivers(driver).pick_fastest() for driver in drivers]
            laps = [lap for lap in laps if lap is not None]
            for lap in laps:
                lines.append(f"delta {lib} {kind} {_answer(delta, laps[0], lap)}")
            driver = session.get_driver("VER")
            for number in (1, 2, 3, 10):
                call = lambda n: delta(driver.get_lap(n), laps[0])  # noqa: B023, E731
                lines.append(f"delta {lib} {kind} lap {number} {_answer(call, number)}")
            tel = laps[0].get_car_data()
            lines.append(f"delta {lib} {kind} frame {_answer(delta, tel, laps[1])}")
            before = _describe(delta(laps[0], laps[1]))
            for frame in delta(laps[0], laps[1])[1:]:
                for name in ("Speed", "Distance"):
                    frame.loc[:, name] = -1.0
                frame.loc[:, "Driver"] = "XXX"
            lines.append(
                f"delta {lib} {kind} independent {before == _describe(delta(laps[0], laps[1]))}"
            )
            if lib == "pandas":
                mixed = laps[0]
                continue
            frames = {
                "no_distance": tel.drop("Distance"), "no_time": tel.drop("Time"),
                "empty": tel.head(0), "one": tel.head(1), "two": tel.head(2),
                "no_columns": pl.DataFrame(), "chunks": pl.concat([tel, tel], rechunk=False),
                "sliced": tel.slice(5, 300), "every_2": tel.gather_every(2),
                "categorical_enum": tel.with_columns(pl.col("Source").cast(pl.String).cast(pl.Enum(tel["Source"].cast(pl.String).unique().sort()))),
            }  # fmt: skip
            hole = pl.int_range(pl.len()) % 7 == 3
            for name in tel.columns:
                frames[f"null_{name}"] = tel.with_columns(
                    pl.when(hole).then(None).otherwise(pl.col(name)).alias(name)
                )
                frames[f"all_null_{name}"] = tel.with_columns(
                    pl.lit(None, dtype=tel.schema[name]).alias(name)
                )
            for name in ("Speed", "Distance", "X"):
                frames[f"nan_{name}"] = tel.with_columns(
                    pl.when(hole).then(float("nan")).otherwise(pl.col(name)).alias(name)
                )
                frames[f"f32_{name}"] = tel.with_columns(pl.col(name).cast(pl.Float32))
            for unit in ("us", "ms"):
                frames[f"time_{unit}"] = tel.with_columns(
                    pl.col("Time").cast(pl.Duration(unit)), pl.col("Date").cast(pl.Datetime(unit))
                )
            frames["utc"] = tel.with_columns(pl.col("Date").dt.replace_time_zone("UTC"))
            frames["int32"] = tel.with_columns(pl.col("nGear").cast(pl.Int32))
            frames["seconds"] = tel.with_columns(pl.col("Time").dt.total_nanoseconds() / 1e9)
            for name, frame in frames.items():
                lines.append(f"delta {kind} {name} {_answer(delta, Holder(frame), laps[1])}")
                lines.append(f"delta {kind} vs {name} {_answer(delta, laps[1], Holder(frame))}")
            polars_lap = laps[0]
    lines.append(f"delta mixed {_answer(delta, mixed, polars_lap)}")
    lines.append(f"delta mixed {_answer(delta, polars_lap, mixed)}")
    lines.append(f"delta none {_answer(delta, None, polars_lap)}")
    pd.options.future.infer_string = False
    lines.append(f"delta object strings {_answer(delta, polars_lap, polars_lap)}")
    out.write_text("\n".join(lines), encoding="utf-8")
    print(f"{len(lines)} answers")


def main() -> None:
    """Parse the command line and run one mode."""
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("ab", "worker", "answers"))
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src")
    parser.add_argument("--lib", default="polars")
    parser.add_argument("--flow", default="delta", choices=("delta", "once", "import", "dates"))
    parser.add_argument("--pairs", type=int, default=8)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.mode == "ab":
        ab(args)
    elif args.mode == "worker":
        print(json.dumps(worker(args.lib, args.flow)))
    else:
        answers(args.out)


if __name__ == "__main__":
    main()
