"""Ceiling and side effects of Python 3.15 lazy imports (PEP 810) for tif1. Needs CPython 3.15.

One sub-command per question:

    PY315 tools/perf/nemea_nm11_lazy315.py ab --lib pandas --workloads laps --pairs 8 \
        --arms control,aa,tif1,pandas --out result.json
    PY315 tools/perf/nemea_nm11_lazy315.py breaks --target pandas --filter none|package|fixed
    PY315 tools/perf/nemea_nm11_lazy315.py attributes
    PY315 tools/perf/nemea_nm11_lazy315.py leak

``ab`` runs the ``delphi_warm_bench`` workloads in fresh processes and rotates the arms inside each
round. No source file changes: an arm is ``sys.set_lazy_imports("all")`` for the whole process plus
a filter that names the importing modules whose module-level imports may be lazy.

* ``control`` / ``aa``: no lazy import (``aa`` is the same code again, for the noise floor).
* ``tif1``: every eligible import written in a tif1 module. The upper bound of ``__lazy_modules__``.
* ``pandas``: every eligible import written in a pandas module, except the ones listed in
  ``EAGER_IMPORTERS``/``EAGER_IMPORTED``, which pandas needs for their side effects.
* ``both``: the two together.
* ``window``: the ``pandas`` filter, but the mode is on only while pandas is imported and is set
  back afterwards, as a library would have to do it.

Each child also reports how many modules it loaded, and the last round prints which modules an arm
never loaded. ``breaks`` imports one package with the mode on and tries common calls. ``leak`` shows
what other threads see while the mode is on, and the save/restore race. ``attributes`` lists the
``pandas.a.b.C`` paths that fail straight after a lazy import; its final count is a lower bound,
because every path that works loads more modules. For ``window`` read ``process_wall`` only: pandas
is imported before the in-process clock starts.

Pitfalls: set PYTHONPATH to the tree under test, TIF1_CACHE_DIR to a private copy of the warm cache
(3.15 has no lz4 wheel, so frame-tier rows written by 3.13 are rewritten as zstd), and
PYTHONPYCACHEPREFIX to a scratch folder. Run ``ab`` once with ``--pairs 1`` first: it compiles the
bytecode. Compare arms on one interpreter only, never 3.15 with 3.13.
"""

import argparse
import importlib
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import types
from pathlib import Path

#: Packages whose own imports stay eager: ``_config`` registers options that ``_libs`` reads
#: directly, and the compiled modules of ``_libs`` fail when a proxy starts their import cycle.
EAGER_IMPORTERS = ("pandas._config", "pandas._libs")
#: Imports that stay eager: they run for a registry (options, extension dtypes), not for a name.
EAGER_IMPORTED = (
    "pandas.core.config_init",
    "pandas.core.arrays.boolean",
    "pandas.core.arrays.floating",
    "pandas.core.arrays.integer",
    "pandas.core.arrays.string_",
)


def _of(name: str | None, package: str) -> bool:
    return name is not None and (name == package or name.startswith(package + "."))


def _pandas_filter(importer: str | None, imported: str, _names: object) -> bool:
    return (
        _of(importer, "pandas")
        and not any(_of(importer, package) for package in EAGER_IMPORTERS)
        and imported not in EAGER_IMPORTED
    )


def _tif1_filter(importer: str | None, _imported: str, _names: object) -> bool:
    return _of(importer, "tif1")


FILTERS = {
    "tif1": _tif1_filter,
    "pandas": _pandas_filter,
    "both": lambda a, b, c: _tif1_filter(a, b, c) or _pandas_filter(a, b, c),
}


def child(arm: str, workload: str, lib: str) -> None:
    """Run one workload in this process with the arm's lazy-import filter."""
    sys.path.insert(0, str(Path(__file__).parent))
    bench = importlib.import_module("delphi_warm_bench")
    if arm == "window":
        promoted = importlib.import_module("tif1.core_utils.lazy_import").import_promoted
        sys.set_lazy_imports_filter(_pandas_filter)
        sys.set_lazy_imports("all")
        promoted("pandas")
        sys.set_lazy_imports("normal")
        sys.set_lazy_imports_filter(None)
    elif arm in FILTERS:
        sys.set_lazy_imports_filter(FILTERS[arm])
        sys.set_lazy_imports("all")
    bench._child(workload, lib)
    print(json.dumps(sorted(sys.modules)))


def ab(args: argparse.Namespace) -> None:
    """Interleave the arms and print medians, wins against ``control`` and unloaded modules."""
    arms = args.arms.split(",")
    result: dict[str, dict] = {}
    for workload in args.workloads.split(","):
        rows: dict[str, list[dict]] = {a: [] for a in arms}
        modules: dict[str, set[str]] = {}
        for n in range(args.pairs):
            for arm in arms[n % len(arms) :] + arms[: n % len(arms)]:
                cmd = [sys.executable, __file__, "child", arm, workload, args.lib]
                t0 = time.perf_counter()
                done = subprocess.run(cmd, capture_output=True, text=True, check=False)
                wall = (time.perf_counter() - t0) * 1000
                if done.returncode:
                    print(done.stderr[-3000:])
                    raise SystemExit(f"{arm} {workload} failed")
                timing, names = done.stdout.strip().splitlines()[-2:]
                modules[arm] = set(json.loads(names))
                rows[arm].append({"process_wall": wall, **json.loads(timing)})
        print(f"== {workload} {args.lib}, {args.pairs} rounds")
        for step in rows[arms[0]][0]:
            line = f"{step:22s}"
            for arm in arms:
                values = [r[step] for r in rows[arm]]
                base = [r[step] for r in rows[arms[0]]]
                wins = sum(v < b for v, b in zip(values, base, strict=True))
                line += f" {arm} {statistics.median(values):7.1f} ({wins}/{args.pairs})"
            print(line)
        for arm in arms[1:]:
            missing = sorted(modules[arms[0]] - modules[arm])
            extra = sorted(modules[arm] - modules[arms[0]])
            print(
                f"{arm}: {len(modules[arm])} modules, control {len(modules[arms[0]])}; never loaded:"
            )
            print("   ", " ".join(missing))
            print("    loaded only here:", " ".join(extra))
        result[workload] = rows
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=1), encoding="utf-8")


def breaks(args: argparse.Namespace) -> None:
    """Import ``target`` with the mode on, restore it, then try common calls."""
    choices = {
        "none": None,
        "package": lambda a, _b, _c: _of(a, args.target),
        "fixed": _pandas_filter,
    }
    sys.set_lazy_imports_filter(choices[args.filter])
    sys.set_lazy_imports("all")
    module = importlib.import_module(args.target)
    sys.set_lazy_imports("normal")
    sys.set_lazy_imports_filter(None)
    left = {
        name: sum(type(v) is types.LazyImportType for v in vars(mod).values())
        for name, mod in list(sys.modules.items())
        if _of(name, args.target)
    }
    print(f"{sum(left.values())} proxies left, {left[args.target]} of them in vars({args.target})")
    if args.target == "pandas":
        frame = "m.DataFrame({'a': [1, 1], 'b': ['x', 'y']})"
        calls = [
            "m.get_option('display.max_rows')",
            frame,
            f"{frame}.groupby('a').b.count()",
            f"{frame}.merge({frame})",
            "m.Series([1]).astype('Int64')",
            "m.Series([1]).astype('Float64')",
            "m.Series([True]).astype('boolean')",
            "m.Series(['a']).astype('string')",
            "m.Series(['a']).astype('category').dtype",
            "m.Series(['a']).astype('string[pyarrow]')",
            "m.Series([1]).astype('int64[pyarrow]')",
            "m.Series(['a']).str.upper()",
            "m.to_timedelta([1], unit='s')",
            "m.to_datetime(['2025-01-01'])",
            f"__import__('pickle').loads(__import__('pickle').dumps({frame}))",
        ]
    else:
        calls = ["m.DataFrame({'a': [1, 2]}).filter(m.Series([True, False]))"]
    for call in calls:
        try:
            print("ok  ", call, "->", repr(eval(call, {"m": module}))[:40].replace("\n", " "))
        except BaseException as exc:
            print("FAIL", call, "->", repr(exc)[:160])


def attributes(_args: argparse.Namespace) -> None:
    """Find dotted ``pandas.a.b.C`` paths that work after an eager import and fail after a lazy one."""
    listing = (
        "import sys, json, types, pandas\n"
        "out = []\n"
        "for n, m in sorted(sys.modules.items()):\n"
        "    if n.split('.')[0] == 'pandas':\n"
        "        out += [n] + [n + '.' + a for a in vars(m)]\n"
        "print(json.dumps(out))"
    )
    done = subprocess.run(
        [sys.executable, "-c", listing], capture_output=True, text=True, check=True
    )
    paths = json.loads(done.stdout)
    sys.set_lazy_imports_filter(_pandas_filter)
    sys.set_lazy_imports("all")
    pandas = importlib.import_module("pandas")
    sys.set_lazy_imports("normal")
    sys.set_lazy_imports_filter(None)

    def problem(path: str) -> str:
        value = pandas
        try:
            for part in path.split(".")[1:]:
                value = getattr(value, part)
        except (AttributeError, ImportError) as exc:
            return repr(exc)
        return ""

    # Popular paths first: every successful read may load modules and hide a later failure.
    popular = [
        "pandas.core.groupby.DataFrameGroupBy",
        "pandas.core.window.rolling.Rolling",
        "pandas.core.reshape.merge",
        "pandas.core.indexes.multi.MultiIndex",
        "pandas.io.parsers.TextFileReader",
        "pandas.io.formats.format",
        "pandas.io.common",
        "pandas.tseries.offsets.Day",
        "pandas.core.dtypes.common.is_numeric_dtype",
    ]
    for path in popular:
        print(path, "| eager:", "ok" if path in paths else "FAIL", "| lazy:", problem(path) or "ok")
    failed = [p for p in paths if problem(p)]
    print(f"{len(failed)} of {len(paths)} dotted paths fail; first ones: {failed[:12]}")


def leak(_args: argparse.Namespace) -> None:
    """Show that the mode and the filter are interpreter-wide."""
    source = "import colorsys\nkind = type(globals()['colorsys']).__name__\n"

    def other_thread() -> str:
        seen: list[str] = []

        def run() -> None:
            namespace = {"__name__": "user_module"}
            exec(source, namespace)
            seen.append(namespace["kind"])

        thread = threading.Thread(target=run)
        thread.start()
        thread.join()
        return seen[0]

    print("other thread, mode normal          :", other_thread())
    sys.set_lazy_imports("all")
    print("other thread, mode all             :", other_thread())
    sys.set_lazy_imports_filter(_pandas_filter)
    print("other thread, mode all, our filter :", other_thread())
    sys.set_lazy_imports_filter(None)
    sys.set_lazy_imports("normal")
    # Two overlapping windows, each one saves the mode and restores what it saved.
    saved_a = sys.get_lazy_imports()
    sys.set_lazy_imports("all")
    saved_b = sys.get_lazy_imports()
    sys.set_lazy_imports("all")
    sys.set_lazy_imports(saved_a)
    sys.set_lazy_imports(saved_b)
    print("mode after two overlapping windows :", sys.get_lazy_imports())


def main() -> None:
    """Parse the sub-command."""
    if len(sys.argv) == 5 and sys.argv[1] == "child":
        child(*sys.argv[2:])
        return
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(required=True)
    p = sub.add_parser("ab")
    p.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    p.add_argument("--workloads", default="laps")
    p.add_argument("--arms", default="control,aa,tif1,pandas")
    p.add_argument("--pairs", type=int, default=8)
    p.add_argument("--out", default=None)
    p.set_defaults(run=ab)
    p = sub.add_parser("breaks")
    p.add_argument("--target", default="pandas", choices=["pandas", "polars"])
    p.add_argument("--filter", default="none", choices=["none", "package", "fixed"])
    p.set_defaults(run=breaks)
    p = sub.add_parser("attributes")
    p.set_defaults(run=attributes)
    p = sub.add_parser("leak")
    p.set_defaults(run=leak)
    args = parser.parse_args()
    os.environ.setdefault("TIF1_OFFLINE_MODE", "true")
    args.run(args)


if __name__ == "__main__":
    main()
