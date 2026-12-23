"""Mycenae M10: digest every ``iterlaps()`` item of real cached laps, to compare two trees.

Covers the 2025 Bahrain race and qualifying laps: all laps, one driver, one row,
no rows, and ``require=`` with gaps. Per item: index, name, classes, columns,
values with their types, ``to_dict()``, the one-row frame (schema, rows, session)
and, for one driver, the telemetry. Offline, on a primed cache:

    PYTHONPATH=<tree>/src python tools/perf/mycenae_m10_parity.py --lib polars

Run it once per tree and compare the printed digests (they must be equal).
"""

import argparse
import hashlib
from typing import Any


def _item(index: Any, lap: Any, session: Any, lib: str) -> str:
    parts = [repr(index), type(index).__name__, repr(lap.name), type(lap).__name__]
    if lib == "polars":
        parts += [f"{k}:{type(v).__name__}:{v!r}" for k, v in lap.items()]
        frame = lap.frame
        parts += [repr(lap.to_dict()), type(frame).__name__, repr(frame.schema), repr(frame.rows())]
        parts += [repr(frame.height), repr(frame.session is session), repr(frame._detached)]
        parts += [repr(lap.driver), repr(lap.lap_number)]
    else:
        parts += [f"{k}:{type(v).__name__}:{v!r}" for k, v in zip(lap.index, lap, strict=True)]
        parts += [repr(lap.dtype), type(lap.index).__name__, repr(lap.index.dtype)]
    parts.append(repr(lap.session is session))
    return "|".join(parts)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lib", default="polars", choices=["pandas", "polars"])
    args = parser.parse_args()
    import tif1

    for identifier in ("R", "Q"):
        session = tif1.get_session(2025, 4, identifier, lib=args.lib)
        session.load()
        laps = session.laps
        one = laps.pick_driver("VER")
        cases = {
            "all": (laps, None),
            "driver": (one, None),
            "one_row": (one[:1], None),
            "empty": (one[:0], None),
            "require_time": (laps, ["LapTime"]),
            "require_pit": (laps, ["PitInTime", "Driver"]),
            "require_missing": (laps, ["NoSuchColumn"]),
        }
        for name, (frame, require) in cases.items():
            digest, count = hashlib.sha256(), 0
            for index, lap in frame.iterlaps(require):
                digest.update(_item(index, lap, session, args.lib).encode())
                count += 1
            print(identifier, name, count, digest.hexdigest()[:20])
        digest = hashlib.sha256()
        for _, lap in one.iterlaps():
            tel = lap.telemetry
            rows = tel.rows() if args.lib == "polars" else tel.to_csv()
            digest.update(f"{type(tel).__name__}|{list(tel.columns)}|{rows!r}".encode())
        print(identifier, "telemetry", len(one), digest.hexdigest()[:20])


if __name__ == "__main__":
    main()
