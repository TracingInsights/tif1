"""Digest ``resample_channels(new_date_ref=...)`` over real laps and edge-case frames.

Run it once per tree (PYTHONPATH picks the tree, offline, on the primed cache)
and compare the two files; every float is compared by its bits:

    python tools/perf/mycenae_m9_compare.py --lib polars --out a.json
    python tools/perf/mycenae_m9_compare.py --compare a.json b.json
"""

import argparse
import hashlib
import json
import math
import random
import struct
import sys
from pathlib import Path

T0 = 1_744_556_400_000_000_000
SECOND = 10**9
MISSING = (None, float("nan"))


def _cell(value):
    if isinstance(value, float):
        return "nan" if math.isnan(value) else struct.pack("d", value).hex()
    return f"{type(value).__name__}:{value!r}"


def _digest(call, lib):
    try:
        frame = call()
    except Exception as exc:
        return f"raises {type(exc).__name__}: {str(exc)[:80]}"
    if lib == "pandas":
        head = [type(frame).__name__, str(frame.index), repr(frame.columns), str(frame.attrs)]
        cols = [(str(frame.dtypes.iloc[i]), frame.iloc[:, i]) for i in range(frame.shape[1])]
        cells = [
            (d, [_cell(v) for v in (s.astype("int64") if s.dtype.kind in "mM" else s).tolist()])
            for d, s in cols
        ]
    else:
        import polars as pl

        head = [type(frame).__name__, str(frame.columns)]
        cells = [
            (str(s.dtype), [_cell(v) for v in (s.cast(pl.Int64) if s.dtype.is_temporal() else s)])
            for s in frame.get_columns()
        ]
    body = hashlib.sha1(json.dumps([head, cells]).encode()).hexdigest()
    return f"{frame.shape} {[c[0] for c in cells]} {body}"


def _dates(ns, lib):
    if lib == "pandas":
        import pandas as pd

        return pd.Series(pd.array(ns, dtype="Int64")).astype("Int64").astype("M8[ns]")
    import polars as pl

    return pl.Series("Date", ns, dtype=pl.Int64).cast(pl.Datetime("ns"))


def _targets(x, rng):
    lo, hi = x[0], x[-1]
    spread = [rng.randrange(lo - 3 * SECOND, hi + 3 * SECOND) for _ in range(300)]
    return {
        "same": list(x),
        "shifted": [v + 7_000_000 for v in x],
        "random_unsorted_dup": spread + spread[:40] + x[:20],
        "before": [lo - 5, lo - SECOND],
        "after": [hi + 5, hi + SECOND],
        "nulls": [None, lo + 3, None, hi - 3],
        "empty": [],
        "one": [(lo + hi) // 2],
    }


def _real(lib):
    import tif1

    rng = random.Random(5)
    for ident in ("R", "Q"):
        session = tif1.get_session(2025, 4, ident, lib=lib)
        session.load()
        for driver, other in (("VER", "NOR"), ("PIA", "HAM"), ("GAS", "VER")):
            lap = session.laps.pick_driver(driver).pick_fastest()
            rival = session.laps.pick_driver(other).pick_fastest().get_pos_data()["Date"]
            for kind in ("telemetry", "car_data", "pos_data"):
                tel = getattr(lap, f"get_{kind}")()
                date = tel["Date"]
                if lib == "pandas":
                    x = sorted(date.dropna().astype("int64").tolist())
                else:
                    import polars as pl

                    x = sorted(date.drop_nulls().cast(pl.Int64).to_list())
                name = f"{ident}/{driver}/{kind}"
                yield f"{name}/rival", lambda t=tel, r=rival: t.resample_channels(new_date_ref=r)
                for key, ns in _targets(x, rng).items():
                    ref = _dates(ns, lib)
                    yield f"{name}/{key}", lambda t=tel, r=ref: t.resample_channels(new_date_ref=r)


def _column(rng, n, kind, gaps):
    values = {
        "float": lambda: rng.choice([rng.uniform(-400, 400), 0.0, -0.0]),
        "wild": lambda: rng.choice([rng.uniform(-1e300, 1e300), float("inf"), float("-inf"), 1.0]),
        "int": lambda: rng.randrange(-90, 90),
        "bool": lambda: rng.random() < 0.5,
        "text": lambda: rng.choice(["1", "44", "x", ""]),
    }[kind]
    out = [values() for _ in range(n)]
    if gaps == "all":
        return [None] * n
    if gaps == "some":
        out = [None if rng.random() < 0.4 else v for v in out]
    if gaps == "lead":
        out[: n // 2 + 1] = [None] * (n // 2 + 1)
    if gaps == "nan" and kind in ("float", "wild"):
        out = [rng.choice(MISSING) if rng.random() < 0.4 else v for v in out]
    return out


PANDAS_DTYPES = {
    "float": ("float64", "float32", "Float64", "object"),
    "wild": ("float64",),
    "int": ("Int64", "Int8", "object", "float64"),
    "bool": ("boolean", "object"),
    "text": ("str", "object", "category"),
}


def _fuzz(lib):
    rng = random.Random(11)
    for case in range(260):
        n = rng.choice([1, 2, 3, 8, 30])
        x = [T0 + rng.randrange(0, 20) * SECOND // rng.choice([1, 7]) for _ in range(n)]
        if case % 4:
            x.sort()
        date = [None if case % 9 == 0 and rng.random() < 0.3 else v for v in x]
        clock = [None if rng.random() < 0.2 and case % 3 == 0 else v - T0 + 77 for v in x]
        if case % 31 == 0:
            clock = [None] * n
        specs = []
        # Registered continuous, discrete and excluded channels, metadata, unknown names.
        for name in ("Speed", "nGear", "Status", "Source", "Driver", "LapNumber", "New", "DRS"):
            kind = rng.choice(["float", "wild", "int", "bool", "text"])
            gaps = rng.choice(["none", "some", "lead", "all", "nan"])
            pick = rng.randrange(12)
            specs.append((name, kind, _column(rng, n, kind, gaps), pick))
        if lib == "pandas":
            import pandas as pd

            from tif1.models import Telemetry

            data = {"Date": _dates(date, lib)}
            data["SessionTime"] = pd.Series(pd.array(clock, dtype="Int64")).astype("m8[ns]")
            for name, kind, values, pick in specs:
                dtype = PANDAS_DTYPES[kind][pick % len(PANDAS_DTYPES[kind])]
                data[name] = pd.Series(values, dtype=dtype)
                if None not in values and kind == "int" and pick > 8:
                    data[name] = data[name].astype("int16")
                if None not in values and kind == "bool":
                    data[name] = data[name].astype("bool")
            if case % 17 == 0:
                data["Time"] = pd.Series([v / 3 for v in range(n)])
            tel = Telemetry(pd.DataFrame(data))
        else:
            import polars as pl

            from tif1.models_polars import PolarsTelemetry

            data = [
                _dates(date, lib),
                pl.Series("SessionTime", clock, pl.Int64).cast(pl.Duration("ns")),
            ]
            types = {
                "float": (pl.Float64, pl.Float32),
                "wild": (pl.Float64,),
                "bool": (pl.Boolean,),
                "int": (pl.Int64, pl.Int8, pl.Float64),
                "text": (pl.String, pl.Categorical),
            }
            for name, kind, values, pick in specs:
                data.append(
                    pl.Series(name, values, types[kind][pick % len(types[kind])], strict=False)
                )
            if case % 17 == 0:
                data.append(pl.Series("Time", [v / 3 for v in range(n)], pl.Float64))
            tel = PolarsTelemetry._from_frame(pl.DataFrame(data))
        for key, ns in _targets(sorted(x), rng).items():
            ref = _dates(ns, lib)
            yield f"fuzz{case}/{key}", lambda t=tel, r=ref: t.resample_channels(new_date_ref=r)
        empty = tel[:0] if lib == "polars" else tel.iloc[:0]
        ref = _dates(x, lib)
        yield f"fuzz{case}/no_rows", lambda t=empty, r=ref: t.resample_channels(new_date_ref=r)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--cases", default="real", choices=["real", "fuzz"])
    parser.add_argument("--out")
    parser.add_argument("--compare", nargs=2)
    args = parser.parse_args()
    if args.compare:
        a, b = (json.loads(Path(p).read_text(encoding="utf-8")) for p in args.compare)
        differ = [k for k in sorted(a.keys() | b.keys()) if a.get(k) != b.get(k)]
        for key in differ[:12]:
            print(key, a.get(key), b.get(key), sep="\n   ")
        raised = sum(v.startswith("raises") for v in a.values())
        print(f"{len(a)} cases ({raised} raise in the first), {len(differ)} differ")
        return bool(differ)
    cases = _real(args.lib) if args.cases == "real" else _fuzz(args.lib)
    fast = []
    if args.lib == "polars":  # how many answers come from the path without a query plan
        from tif1 import models_polars

        eager = getattr(models_polars, "_resample_onto_dates_eager", None)

        def counted(*call_args):
            frame = eager(*call_args)
            fast.append(frame is not None)
            return frame

        if eager is not None:
            models_polars._resample_onto_dates_eager = counted
    out = {name: _digest(call, args.lib) for name, call in cases}
    Path(args.out).write_text(json.dumps(out, indent=0), encoding="utf-8")
    print(f"{len(out)} cases, {sum(fast)} on the eager path", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
