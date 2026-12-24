"""Polars: every cached lap's payload-built frame against its frame-tier row (Nemea NM5).

After a warm ``load()`` the first lone lap of a driver comes from its cached payload and the
others from the driver's IPC row. This compares both for every lap of the 2025 Bahrain race and
qualifying: class, schema, column order, chunks, nulls against NaN, values, session and driver.
``--numpy`` / ``--pyarrow`` import that package first (other decoders, the same frames).

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm5_parity.py [--numpy] [--pyarrow]
"""

import sys

import tif1


def described(frame, session) -> list:
    out: list = [type(frame).__name__, frame.driver, frame.session is session, frame.height]
    for name in frame.columns:
        series = frame.get_column(name)
        # repr keeps NaN, None, -0.0 and 1 / 1.0 apart; Categorical and String differ by dtype.
        out.append((name, repr(series.dtype), series.n_chunks(), repr(series.to_list())))
    return out


def main() -> None:
    for name in ("numpy", "pyarrow"):
        if f"--{name}" in sys.argv:
            __import__(name)
    before = {m for m in ("numpy", "pyarrow", "pandas") if m in sys.modules}
    total = differing = missing = 0
    for ident in ("R", "Q"):
        lone, tier = (tif1.get_session(2025, 4, ident, lib="polars") for _ in range(2))
        lone.load()
        tier.load()
        pending = [ref for refs in tier._lazy_telemetry_refs.values() for ref in refs]
        assert pending, "load() must leave the laps pending"
        tier._ensure_lazy_telemetry(pending)
        for driver, lap in pending:
            total += 1
            got = lone._cached_payload_telemetry_df(driver, lap)
            if got is None:
                missing += 1
                continue
            want = tier._get_telemetry_df_for_ref(driver, lap, ultra_cold=False)
            if described(got, lone) != described(want, tier):
                differing += 1
                if differing <= 3:
                    pairs = zip(described(got, lone), described(want, tier), strict=False)
                    bad = [
                        (a[:3], b[:3]) if type(a) is tuple else (a, b) for a, b in pairs if a != b
                    ]
                    print("DIFF", ident, driver, lap, bad)
    gained = {m for m in ("numpy", "pyarrow", "pandas") if m in sys.modules} - before
    print(f"{total} laps, {differing} differing, {missing} without a payload, imports {gained}")
    sys.exit(bool(differing or gained))


if __name__ == "__main__":
    main()
