"""Compare every cached lap's payload-built frame with its frame-tier frame (NM4).

Reads the 2025 Bahrain race and qualifying from TIF1_CACHE_DIR, offline, on the tree in
PYTHONPATH. Prints how many laps differ and how many the payload path left to the row.
"""

import pandas as pd

import tif1


def _shape(frame) -> tuple:
    arrays = [type(frame[column].array).__name__ for column in frame.columns]
    index = (type(frame.index).__name__, frame.index.equals(pd.RangeIndex(len(frame))))
    return type(frame).__name__, list(frame.columns), arrays, index, frame.driver


def _check(lone, row) -> None:
    pd.testing.assert_frame_equal(pd.DataFrame(lone), pd.DataFrame(row), check_exact=True)
    for column in row.columns:
        if row[column].dtype == object:
            assert [type(v) for v in lone[column]] == [type(v) for v in row[column]], column
    assert _shape(lone) == _shape(row)
    assert lone.session is row.session


def main() -> None:
    """Build every lap both ways and report the differences."""
    total = differ = fell = 0
    for ident in ("R", "Q"):
        session = tif1.get_session(2025, 4, ident, lib="pandas")
        session.load()
        memo = session._memo
        sources = list(memo._telemetry_sources.items())
        lone = {}
        for ref, source in sources:
            memo.single_lap_drivers.clear()
            stored, source.laps = source.laps, [-1]  # past the first-lap rule
            lone[ref] = memo._lone_lap_frame(source, ref)
            source.laps = stored
        memo.single_lap_drivers.update(driver for driver, _ in lone)
        for ref, _source in sources:
            total += 1
            if lone[ref] is None:
                fell += 1
                continue
            try:
                _check(lone[ref], memo.get("telemetry_df", ref))
            except AssertionError as error:
                differ += 1
                print("DIFF", ident, ref, str(error)[:300])
    print("laps", total, "differ", differ, "fell", fell)


if __name__ == "__main__":
    main()
