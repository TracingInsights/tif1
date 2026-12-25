"""Paros: which columns of two pickled pandas frames differ, in dtype or in value?

    python tools/perf/paros_frame_columns.py control.pkl candidate.pkl

Reads the frames that ``paros_p7_cold_local.py --verify`` writes with ``P7_DUMP``. Values are compared
as Python objects (a missing value equals a missing value), so a change of dtype alone is
reported apart from a change of value. Exits 1 when a value, the index or the columns differ.
Only read pickles that you wrote yourself.
"""

from __future__ import annotations

import sys

import pandas as pd


def _same(left: pd.Series, right: pd.Series) -> bool:
    a, b = left.astype(object), right.astype(object)
    gone = a.isna().to_numpy()
    if (gone != b.isna().to_numpy()).any():
        return False
    return a[~gone].tolist() == b[~gone].tolist()


def main() -> int:
    control, candidate = (pd.read_pickle(path) for path in sys.argv[1:3])
    print(f"rows {len(control)} / {len(candidate)}, columns {control.shape[1]}")
    bad = list(control.columns) != list(candidate.columns) or not control.index.equals(
        candidate.index
    )
    print("columns and index:", "differ" if bad else "equal")
    if bad:
        return 1
    for name in control.columns:
        types = (str(control[name].dtype), str(candidate[name].dtype))
        same = _same(control[name], candidate[name])
        bad |= not same
        if types[0] != types[1] or not same:
            print(f"{name}: {types[0]} -> {types[1]}, values {'equal' if same else 'DIFFER'}")
    print("values:", "DIFFER" if bad else "all equal")
    return int(bad)


if __name__ == "__main__":
    raise SystemExit(main())
