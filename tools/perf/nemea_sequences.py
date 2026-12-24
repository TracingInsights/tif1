"""Nemea CB3: seeded random sequences of public calls, one tree against another.

    python tools/perf/nemea_sequences.py run --lib pandas --control <tree>/src --candidate <tree>/src \
        --cache <dir with cache.sqlite> --work <scratch dir> --seed 0 --count 400 --seconds 110

Each seed gives one sequence: ``get_session`` and 3 to 8 calls a user makes on a cached session (picks,
telemetry, results, edits of a returned frame followed by new reads, pickle and copy round trips, ...).
A sequence is a list of Python statements, so the shortest failing one can be pasted into a script. Both
trees run the same sequences in separate processes, side by side, offline, each with its own copy of the
cache. A share of the sequences gets a fresh process, the others run in batches with a fresh session each.

Every answer is reduced to a digest: class, column order, dtypes, index, missing values, bytes of the values,
element types of object columns, which session the object belongs to, or the exception. At the end of a
sequence every object that is still held is digested again, with ``session.laps``: an edit that reached
memory it should not reach shows up there. ``INTENDED`` lists the wanted differences; each is checked in
another way and not skipped. Any other difference is shrunk to the shortest sequence that still differs.

Other commands: ``show --seed N --lib L`` prints the sequences; ``check --script FILE`` runs sequences you
write, in the same form, and prints how the trees differ. ``--hits`` (run) counts how often the changed
functions of the candidate ran, ``--no-frames`` (run) empties the telemetry frame tables of both cache copies
first, so that telemetry is built from the lap payloads.

Pitfalls: the parent never imports tif1; it stops when a worker did not load the tree it was told to. The
cache copies stay in ``--work`` for the next call: delete them at the end. The exit code is 1 when a
difference is left.
"""

import argparse
import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

# -- the sequences -------------------------------------------------------------------------------------

BAHRAIN = {
    "VER": 1,
    "NOR": 4,
    "PIA": 81,
    "LEC": 16,
    "HAM": 44,
    "RUS": 63,
    "ANT": 12,
    "ALB": 23,
    "TSU": 22,
    "GAS": 10,
    "OCO": 31,
    "STR": 18,
    "HUL": 27,
    "DOO": 7,
}
TEAMS = ["McLaren", "Ferrari", "Red Bull Racing", "Mercedes", "Williams", "Alpine", "Haas F1 Team"]
# (weight, get_session arguments, drivers, laps, teams, has telemetry)
SESSIONS = [
    (38, ['2025, "Bahrain Grand Prix", "Race"', '2025, 4, "R"'], BAHRAIN, 57, TEAMS, True),
    (
        32,
        ['2025, "Bahrain Grand Prix", "Qualifying"', '2025, "Bahrain", "Q"'],
        BAHRAIN,
        20,
        TEAMS,
        True,
    ),
    (8, ['2025, 4, "FP2"', '2025, "Bahrain Grand Prix", "Practice 2"'], BAHRAIN, 25, TEAMS, False),
    (8, ['2025, "Chinese Grand Prix", "Sprint"', '2025, 2, "S"'], BAHRAIN, 19, TEAMS, False),
    (
        7,
        ['1998, "Monaco Grand Prix", "Race"', '1998, 6, "R"'],
        {"HAK": 8, "MSC": 3, "FIS": 5, "IRV": 4, "COU": 7},
        78,
        ["McLaren", "Ferrari", "Benetton"],
        False,
    ),
    (
        7,
        ['2010, "Italian Grand Prix", "Race"', '2010, 14, "R"'],
        {"ALO": 8, "BUT": 1, "MAS": 7, "VET": 5, "WEB": 6, "HAM": 2},
        53,
        ["McLaren", "Ferrari", "Red Bull"],
        False,
    ),
]
COLUMNS = {
    "laps": [
        "LapTime",
        "LapNumber",
        "WindDirection",
        "Deleted",
        "Compound",
        "Stint",
        "Team",
        "Driver",
        "IsPersonalBest",
        "TyreLife",
        "Position",
        "TrackStatus",
        "DriverNumber",
        "LapStartTime",
        "LapStartDate",
        "Time",
        "FreshTyre",
    ],
    "tel": [
        "Speed",
        "RPM",
        "nGear",
        "DRS",
        "Brake",
        "Throttle",
        "X",
        "DriverAhead",
        "Time",
        "Distance",
        "Date",
        "SessionTime",
    ],
    "results": ["Points", "Position", "Abbreviation", "TeamName", "Status", "GridPosition"],
    "table": ["AirTemp", "WindDirection", "Rainfall", "Message", "Flag", "Status", "Lap", "Time"],
}
FRAME_KINDS = ("laps", "tel", "results", "table")


class Maker:
    """Writes one sequence. ``held`` maps a variable to ``(kind, the code that made it)``."""

    def __init__(self, lib: str, seed: int) -> None:
        self.r = random.Random(f"{lib}-{seed}")
        self.lib = lib
        self.pandas = lib == "pandas"
        spec = self.r.choices(SESSIONS, [s[0] for s in SESSIONS])[0]
        _, names, grid, self.laps_max, self.teams, self.has_tel = spec
        self.args = self.r.choice(names)
        self.drivers = self.r.sample(sorted(grid), self.r.choice([2, 2, 3]))
        self.numbers = grid
        self.laps = sorted(self.r.sample(range(1, self.laps_max + 1), 3))
        self.steps: list[dict[str, Any]] = []
        self.held: dict[str, tuple[str, str]] = {}
        self.loads: list[str] = []
        self.edited = False
        self.get("session", f'tif1.get_session({self.args}, lib="{lib}")')

    # -- writing steps

    def get(self, kind: str, code: str, **extra: Any) -> str:
        """A step that keeps its answer in a new variable."""
        name = f"v{len(self.steps)}"
        self.steps.append({"t": name, "c": code, "k": "get", **extra})
        self.held[name] = (kind, code)
        return name

    def edit(self, name: str, code: str) -> None:
        self.steps.append({"t": name, "c": code, "k": "edit"})
        self.edited = True

    def pick(self, options: list[tuple[float, Any]]) -> Any:
        return self.r.choices([o for _, o in options], [w for w, _ in options])[0]

    def of(self, *kinds: str) -> list[str]:
        return [n for n, (kind, _) in self.held.items() if kind in kinds]

    # -- arguments

    def session(self) -> str:
        return self.r.choice(self.of("session"))

    def driver(self) -> str:
        code = self.r.choice(self.drivers)
        number = self.numbers[code]
        return self.pick(
            [
                (10, f'"{code}"'),
                (3, f'"{number}"'),
                (2, f"{number}"),
                (1, f'"{code.lower()}"'),
                (0.4, '"XXX"'),
            ]
        )

    def drivers_list(self) -> str:
        return "[" + ", ".join(self.driver() for _ in range(self.r.randint(1, 3))) + "]"

    def codes_list(self) -> str:
        return json.dumps(self.r.sample(self.drivers, self.r.randint(1, len(self.drivers))))

    def lap_number(self) -> int:
        return self.r.choice([*self.laps, self.r.randint(1, self.laps_max + 2)])

    # -- expressions

    def selection(self) -> str:
        """One selection on a laps frame, as a suffix."""
        r = self.r
        team = json.dumps(r.choice(self.teams))
        lap_numbers = json.dumps(r.sample(range(1, self.laps_max + 1), r.randint(1, 4)))
        how = r.choice(["equals", "contains", "excludes", "any", "none"])
        start = r.randint(0, 40)
        tyres = r.choice(['["SOFT", "HARD"]', '"MEDIUM"', '["soft"]'])
        status = r.choice(["1", "4", "24", "2"])
        common = [
            (7, f".pick_driver({self.driver()})"),
            (9, f".pick_drivers({self.driver()})"),
            (4, f".pick_drivers({self.drivers_list()})"),
            (2, f".pick_lap({self.lap_number()})"),
            (3, f".pick_laps({lap_numbers})"),
            (1, f".pick_laps(range({start}, {start + 6}))"),
            (3, f".pick_team({team})"),
            (1.5, f".pick_teams({team})"),
            (1.5, f".pick_teams([{team}, {json.dumps(r.choice(self.teams))}])"),
            (2, ".pick_quicklaps()"),
            (1, f".pick_quicklaps({r.choice([1.01, 1.05, 1.2])})"),
            (1, '.pick_tyre("SOFT")'),
            (2, f".pick_compounds({tyres})"),
            (2, f'.pick_track_status("{status}", how="{how}")'),
            (1.5, ".pick_wo_box()"),
            (1.5, f'.pick_box_laps("{r.choice(["in", "out", "both"])}")'),
            (1, ".pick_not_deleted()"),
            (2, ".pick_accurate()"),
            (1.5, f".head({r.randint(1, 30)})"),
        ]
        if self.pandas:
            own = [
                (2, f'.loc[lambda d: d["LapNumber"] > {r.choice(self.laps)}]'),
                (2, '.sort_values("LapTime")'),
                (2, ".reset_index(drop=True)"),
                (1, f".iloc[::{r.choice([2, 3, -1])}]"),
                (1.5, f".iloc[{start}:{start + 60}]"),
                (1, '.set_index("LapNumber", drop=False)'),
                (1, ".copy()"),
                (1, '.dropna(subset=["LapTime"])'),
                (0.7, '.astype({"Driver": "str"})'),
            ]
        else:
            session = self.session()
            own = [
                (
                    2,
                    f'.filter(pl.col("LapNumber") > {r.choice(self.laps)}).f1.as_laps({session})',
                ),
                (2, f'.sort("LapTime").f1.as_laps({session})'),
                (1, f"[::{r.choice([2, 3])}]"),
                (1.5, f".slice({start}, 60)"),
                (1, ".reverse()"),
                (1, ".clone()"),
                (0.7, f'.with_columns(pl.col("Driver").cast(pl.String)).f1.as_laps({session})'),
                (0.5, '.filter(pl.col("LapNumber") < 9)'),
            ]
        return self.pick(common + own)

    def laps_code(self, most: int = 2) -> str:
        """A laps frame: one that is held, or the session's table, with some selections."""
        held = self.of("laps")
        base = self.r.choice(held) if held and self.r.random() < 0.5 else self.laps_table()
        picks = self.r.choices(range(most + 1), [2, 6, 3][: most + 1])[0]
        return base + "".join(self.selection() for _ in range(picks))

    def laps_table(self) -> str:
        return f"{self.session()}.laps"

    def driver_laps(self) -> str:
        """The laps of one driver, all or a few."""
        base = f"{self.laps_table()}.pick_driver{self.r.choice(['', 's'])}({self.driver()})"
        some = self.r.random()
        if some < 0.45:
            return f"{base}.pick_laps({json.dumps(self.r.sample(self.laps, 2))})"
        return base if some < 0.75 else f"{base}{self.selection()}"

    def lap_code(self) -> str:
        """One lap of the session, mostly one that is read alone."""
        held = self.of("lap")
        if held and self.r.random() < 0.35:
            return self.r.choice(held)
        base = f"{self.laps_table()}.pick_driver{self.r.choice(['', 's', 's'])}({self.driver()})"
        nth = self.r.randint(0, 12)
        row = f".iloc[{nth}]"
        if not self.pandas:
            row = f".slice({nth}, 1).pick_fastest(only_by_time=True)"
        return self.pick(
            [
                (9, f"{base}.pick_fastest()"),
                (1.5, f"{base}.pick_fastest(only_by_time=True)"),
                (4, f"{self.session()}.get_driver({self.driver()}).get_lap({self.lap_number()})"),
                (3, f"{base}{row}"),
                (1, f"{self.laps_table()}.pick_fastest()"),
                (1.5, f"{self.laps_code()}.pick_fastest()"),
                (2, f"next({base}.pick_laps({self.lap_number()}).iterlaps())[1]"),
            ]
        )

    def tel_code(self) -> str:
        """Telemetry of a lap, or of the laps of one driver."""
        lap = self.lap_code()
        few = self.driver_laps()
        rate = self.r.choice(['"original"', "10", "5"])
        return self.pick(
            [
                (8, f"{lap}.get_car_data()"),
                (7, f"{lap}.telemetry"),
                (6, f"{lap}.get_telemetry()"),
                (3, f"{lap}.get_pos_data()"),
                (2, f"{lap}.get_telemetry(frequency={rate})"),
                (3, f"{few}.telemetry"),
                (2, f"{few}.get_telemetry()"),
                (2, f"{few}.get_car_data()"),
                (1, f"{few}.get_pos_data()"),
                (3, f"{self.session()}.car_data[{self.driver()}]"),
                (1.5, f"{self.session()}.pos_data[{self.driver()}]"),
                (1.5, f"{self.session()}.get_driver({self.driver()}).get_fastest_lap_tel()"),
                (1, f"{self.session()}.get_fastest_lap_tel()"),
                (2, f"{self.laps_table()}.pick_lap({self.lap_number()}).head(1).telemetry"),
                (0.2, f"{self.laps_code()}.telemetry"),
            ]
        )

    def tel_method(self) -> str:
        """A method of a telemetry frame, as a suffix."""
        r = self.r
        start = r.choice([0, 5, 20.5])
        other = r.choice(self.of("tel") or [self.tel_code()])
        lap = self.lap_code()
        keep = "[::2]" if self.pandas else ".head(200)"
        return self.pick(
            [
                (3, ".add_distance()"),
                (2, ".add_relative_distance()"),
                (2, ".add_differential_distance()"),
                (1.5, ".add_driver_ahead()"),
                (1, ".add_track_status()"),
                (2, f".slice_by_time({start}, {start + 20})"),
                (1, f".slice_by_time({start}, {start + 20}, pad=1, interpolate_edges=True)"),
                (2, f".slice_by_lap({lap})"),
                (1.5, f".merge_channels({other})"),
                (1, f'.resample_channels(rule="{r.choice(["1s", "500ms"])}")'),
                (1, ".fill_missing()"),
                (1, ".integrate_distance()"),
                (1, ".calculate_driver_ahead()"),
                (1, keep),
            ]
        )

    # -- whole steps

    def step(self) -> None:
        """Add one random call."""
        tel = 11 if self.has_tel else 2
        self.pick(
            [
                (tel, self.do_tel),
                (7, self.do_laps),
                (4, self.do_lap),
                (tel / 3, self.do_tel_method),
                (tel / 4, self.do_loop),
                (tel / 12, self.do_all),
                (tel / 5, self.do_fastest),
                (6, self.do_table),
                (8, self.do_edit),
                (3, self.do_trip),
                (2, self.do_convert),
                (1.5, self.do_plot),
                (1.5, self.do_event),
                (tel / 8, self.do_delta),
                (1.2, self.do_load),
                (1, self.do_new_session),
            ]
        )()

    def do_tel(self) -> None:
        self.get("tel", self.tel_code())

    def do_laps(self) -> None:
        both = self.of("laps")
        if len(both) > 1 and self.r.random() < 0.15:
            a, b = self.r.sample(both, 2)
            tail = "" if self.pandas else f".f1.as_laps({self.session()})"
            self.get("laps", f"{'pd' if self.pandas else 'pl'}.concat([{a}, {b}]){tail}")
            return
        self.get("laps", self.laps_code())

    def do_lap(self) -> None:
        if self.of("lap") and self.r.random() < 0.4:
            read = self.pick(
                [
                    (2, '["LapTime"]'),
                    (1, ".driver"),
                    (1, ".lap_number"),
                    (2, ".get_weather_data()"),
                    (1, ".to_dict()"),
                    (1, '.get("Compound")'),
                ]
            )
            self.get("other", f"{self.r.choice(self.of('lap'))}{read}")
            return
        self.get("lap", self.lap_code())

    def do_tel_method(self) -> None:
        held = self.of("tel")
        base = self.r.choice(held) if held and self.r.random() < 0.8 else self.tel_code()
        self.get("tel", base + self.tel_method())

    def do_loop(self) -> None:
        """The loops of a notebook, on a few drivers or laps."""
        read = self.r.choice([".get_car_data()", ".telemetry", ".get_telemetry()"])
        n, lap = self.r.randint(2, 5), self.lap_number()
        s = self.session()
        table, codes = f"{s}.laps", json.dumps(self.drivers)
        timed = f'{self.laps_code()}.head(30).iterlaps(require=["LapTime"])'
        loops = [
            (4, f"[{table}.pick_drivers(d).pick_fastest(){read} for d in {codes}]"),
            (2, f"[{table}.pick_driver(d).pick_fastest(){read} for d in {s}.drivers[:{n}]]"),
            (3, f"[lap{read} for _, lap in islice({self.driver_laps()}.iterlaps(), {n})]"),
            (2, f"[lap{read} for _, lap in islice({table}.iterlaps(), {n})]"),
            (1, f'[(i, lap["LapNumber"]) for i, lap in {timed}]'),
            (1.5, f"[{table}.pick_laps({lap}).pick_drivers(d).telemetry for d in {codes}]"),
        ]
        self.get("other", self.pick(loops))

    def do_all(self) -> None:
        full = "  # full" if self.r.random() < 0.2 else ""
        self.get("dict", f"{self.session()}.fetch_all_laps_telemetry(){full}")

    def do_fastest(self) -> None:
        s, codes = self.session(), self.codes_list()
        kind, code = self.pick(
            [
                (2, ("laps", f"{s}.get_fastest_laps()")),
                (1, ("laps", f"{s}.get_fastest_laps(by_driver=False)")),
                (2, ("laps", f"{s}.get_fastest_laps(drivers={codes})")),
                (1, ("tel", f"{s}.get_fastest_laps_tels()")),
                (3, ("tel", f"{s}.get_fastest_laps_tels(drivers={codes})")),
                (1, ("tel", f"{s}.get_fastest_laps_tels(by_driver=False)")),
            ]
        )
        self.get(kind, code)

    def do_table(self) -> None:
        s, d = self.session(), self.driver()
        kind, code = self.pick(
            [
                (4, ("results", f"{s}.results")),
                (4, ("driver", f"{s}.get_driver({d})")),
                (2, ("laps", f"{s}.get_driver({d}).laps")),
                (1, ("laps", f"{s}.get_driver({d}).get_fastest_lap()")),
                (1, ("other", f"{s}.get_driver({d}).dnf")),
                (1, ("other", f'{s}.get_driver({d})["TeamName"]')),
                (2, ("table", f"{s}.weather_data")),
                (2, ("table", f"{s}.race_control_messages")),
                (1, ("table", f"{s}.track_status")),
                (1, ("table", f"{s}.session_status")),
                (1, ("dict", f"{s}.session_info")),
                (1, ("list", f"{s}.drivers")),
                (1, ("table", f"{s}.drivers_df")),
                (1, ("other", f"{s}.total_laps")),
                (1, ("other", f"{s}.t0_date")),
                (1, ("other", f"{s}.session_start_time")),
                (0.5, ("other", f"{s}.date")),
                (0.5, ("other", f"({s}.name, {s}.event_name, {s}.session_name)")),
                (1.5, ("table", f"{self.laps_code()}.get_weather_data()")),
                (1, ("list", f"{self.laps_table()}.split_qualifying_sessions()")),
                (0.5, ("other", f"list({s}.car_data)")),
            ]
        )
        self.get(kind, code)

    def do_convert(self) -> None:
        held = self.of(*FRAME_KINDS)
        if self.pandas:
            base = self.r.choice(held) if held else self.laps_code()
            tail = self.r.choice([".base_class_view", ".to_numpy()", ".describe()", ".T"])
            self.get("other", f"{base}.head(50){tail}")
            return
        base = self.r.choice(held) if held else self.laps_code()
        if base not in self.held:
            base = self.get("laps", base)
        kind = self.held[base][0]
        tail = self.pick([(5, ".to_pandas()"), (1, ".to_pandas(use_pyarrow_extension_array=True)")])
        name = self.get(f"pd-{kind}", f"{base}{tail}")
        if self.r.random() < 0.5:
            self.do_edit(name)

    def do_plot(self) -> None:
        s, d = self.session(), self.r.choice(self.drivers)
        team = json.dumps(self.r.choice(self.teams))
        call = self.pick(
            [
                (3, f'get_driver_color("{d}", S)'),
                (2, f"get_team_color({team}, S)"),
                (2, "get_driver_color_mapping(S)"),
                (1, f'get_driver_style("{d}", ["color", "linestyle"], S)'),
                (1, "list_driver_abbreviations(S)"),
                (1, "list_team_names(S)"),
                (1, f'get_team_name_by_driver("{d}", S)'),
                (1, "get_compound_mapping(S)"),
                (1, f'get_driver_name("{d}", S)'),
                (1, f"get_driver_abbreviations_by_team({team}, S)"),
            ]
        )
        code = f"plotting.{call.replace('S)', f'{s})')}"
        pandas_session = f'tif1.get_session({self.args}, lib="pandas")'
        ref = [
            {"t": "v0", "c": pandas_session, "k": "get"},
            {"t": "v1", "c": f"plotting.{call.replace('S)', 'v0)')}", "k": "get"},
        ]
        self.get("other", code, ref=ref)

    def do_event(self) -> None:
        event = f"{self.session()}.event"
        tail = self.pick(
            [
                (3, ""),
                (2, '["EventName"]'),
                (1, ".Country"),
                (2, '["EventDate"]'),
                (1, '["Session1DateUtc"]'),
                (1, '.get_session_name("Q")'),
                (1, '.get_session_date("R", utc=True)'),
                (1, '.get_session_date("Q")'),
                (1, ".is_testing()"),
                (1, '.get("Location")'),
                (1, '["Nope"]'),
                (0.5, ".year"),
            ]
        )
        self.get("other", event + tail)

    def do_delta(self) -> None:
        def side() -> tuple[str, str]:
            held = self.of("tel")
            if held and self.r.random() < 0.5:
                name = self.r.choice(held)
                return name, name if self.pandas else f"{name}.to_pandas()"
            lap = self.lap_code()
            return lap, lap

        a, b = side(), side()
        self.get("other", f"delta_time({a[0]}, {b[0]})", ref_code=f"delta_time({a[1]}, {b[1]})")

    def do_load(self) -> None:
        eager = 0.6 if self.has_tel else 0
        code = self.session() + self.pick(
            [
                (3, ".load()"),
                (2, ".load(telemetry=False)"),
                (eager, '.load(telemetry="eager")'),
                (1, ".load(laps=True, telemetry=False, weather=False, messages=False)"),
            ]
        )
        self.loads.append(code)
        self.get("other", code)

    def do_new_session(self) -> None:
        """A second session of the same weekend in the same process."""
        self.get("session", self.held["v0"][1])

    def do_edit(self, name: str | None = None) -> None:
        """Change a returned object in place, then mostly read the same thing again."""
        kinds = (*FRAME_KINDS, "lap", "list", "dict", *(f"pd-{k}" for k in FRAME_KINDS))
        if name is None:
            held = self.of(*kinds)
            if not held:
                (self.do_laps if self.r.random() < 0.5 else self.do_tel)()
                held = self.of(*kinds)
            name = self.r.choice(held)
        kind, origin = self.held[name]
        self.edit(name, self.edit_code(name, kind))
        if self.r.random() < 0.8:
            if self.r.random() < 0.25:
                fresh = self.get("session", self.held["v0"][1])
                origin = re.sub(r"\bv0\b", fresh, origin)
            self.get(kind, origin)

    def edit_code(self, v: str, kind: str) -> str:
        r = self.r
        if kind == "list":
            return r.choice([f'{v}.append("ZZZ")', f"{v}.clear()", f"{v}.reverse()"])
        if kind == "dict":
            return r.choice([f"{v}.clear()", f"{v}.pop(min({v}, key=str))", f'{v}["new"] = 1'])
        if kind == "lap":
            if not self.pandas:
                return r.choice([f'{v}["LapNumber"] = 3', f"{v}.to_dict().clear()"])
            return r.choice(
                [
                    f'{v}["LapNumber"] = {self.lap_number()}',
                    f'{v}["Driver"] = "{r.choice(self.drivers)}"',
                    f"{v}.array[5] = None",
                    f"{v}.to_numpy()[3] = 0",
                ]
            )
        c = json.dumps(r.choice(COLUMNS[kind.removeprefix("pd-")]))
        column = f"{v}[{c}]"
        if self.pandas or kind.startswith("pd-"):
            source = r.choice(["to_numpy()", "values", "array"])
            return self.pick(
                [
                    (4, f"{column}.{source}[0] = {column}.{source}[-1]"),
                    (6, f"{column}.{source}[:] = {column}.{source}[0]"),
                    (2, f"{v}.loc[{v}.index[0], {c}] = {column}.iloc[-1]"),
                    (2, f"{v}.iloc[:5, {r.randint(0, 9)}] = None"),
                    (2, f"{column} = {column}.iloc[0]"),
                    (1, f"{v}.drop(columns={c}, inplace=True)"),
                    (1, f'{v}.rename(columns={{{c}: "renamed"}}, inplace=True)'),
                    (1, f"{v}.sort_values({c}, inplace=True, ascending=False)"),
                    (1, f"{v}.index = range(5, 5 + len({v}))"),
                    (1, f'{v}["new"] = 1'),
                    (2, f"{column} = {column}.dt.total_seconds()"),
                    (1, f"{column} = {column}.astype(str)"),
                    (1, f"{v}.drop(index={v}.index[:3], inplace=True)"),
                ]
            )
        return self.pick(
            [
                (3, f"{v}[0, {c}] = {v}[-1, {c}]"),
                (1, f"{v}[0, {c}] = None"),
                (2, f"{v}.get_column({c})[0] = {v}[-1, {c}]"),
                (1, f'{v}.insert_column(0, pl.Series("new", [1] * {v}.height))'),
                (2, f"{v}.drop_in_place({c})"),
                (1, f'{v}.columns = ["a_" + c for c in {v}.columns]'),
                (1, f"{v}.extend({v}.clone())"),
                (2, f"{column}.to_numpy()[0] = {column}.to_numpy()[-1]"),
                (1, f"{column}.to_numpy(writable=True)[:] = 0"),
                (1, f"{column}.sort(in_place=True)"),
                (1, f"{v}.replace_column({v}.columns.index({c}), {column}.dt.total_seconds())"),
                (1, f"{v}.replace_column(0, {v}.to_series(0).reverse())"),
            ]
        )

    def do_trip(self) -> None:
        """Pickle or copy an object. The fallback answers for a tree that cannot do it."""
        how = self.pick(
            [
                (4, "pickle.loads(pickle.dumps({}))"),
                (2, "copy.deepcopy({})"),
                (2, "copy.copy({})"),
            ]
        )
        held = self.of("session", "session", *FRAME_KINDS, "lap", "driver", "dict")
        if self.edited:
            held = [n for n in held if self.held[n][0] != "session"] or held
        name = self.r.choice(held)
        kind, origin = self.held[name]
        if kind == "session":
            fallback = [self.held["v0"][1]]
            fallback += [re.sub(r"^v\d+", "X", code) for code in self.loads]
        elif kind in FRAME_KINDS:
            fallback = [f"{name}.copy()" if self.pandas else f"{name}.clone()"]
        elif kind in ("lap", "driver"):
            fallback = [f"{name}.copy()" if self.pandas else f"copy.copy({name})"]
        else:
            fallback = [f"copy.copy({name})"]
        target = self.get(kind, how.format(name), src=name, fallback=fallback)
        self.steps[-1]["k"] = "trip"
        self.held[target] = (kind, target if kind == "session" else origin)
        if kind == "session":
            self.r.choice([self.do_tel, self.do_laps, self.do_table, self.do_lap])()


def make(lib: str, seed: int) -> dict[str, Any]:
    """The sequence of ``seed``."""
    m = Maker(lib, seed)
    r = m.r
    length = r.randint(3, 8) + 1  # get_session is not counted
    if r.random() < 0.45:
        m.get("other", "v0.load()")
        m.loads.append("v0.load()")
    # Many sequences start with laps that are read alone: the changed telemetry reads
    # (NM4, NM5) act on the first lap of a driver only.
    if m.has_tel and r.random() < 0.5:
        for _ in range(r.randint(1, 3)):
            m.get("tel", m.lap_code() + r.choice([".get_car_data()", ".telemetry"]))
    # Others start with an edit of a fresh selection and the same read again.
    elif r.random() < 0.4:
        row = r.random()
        if row < 0.6:
            m.get("laps", m.laps_table() + m.selection())
        elif row < 0.75:
            m.get("laps", m.laps_table())
        else:
            m.do_tel()
        m.do_edit(f"v{len(m.steps) - 1}")
    while len(m.steps) < length:
        m.step()
    # A step can add a second one; the last one may be cut.
    return {"seed": seed, "fresh": r.random() < 0.12, "steps": m.steps[: max(length, 4)]}


# -- the worker ----------------------------------------------------------------------------------------

_BIG = 3000  # rows from which a polars column is hashed with numpy, after the last step


def _sha(data: Any) -> str:
    import hashlib

    if isinstance(data, str):
        data = data.encode("utf-8", "surrogatepass")
    return hashlib.blake2b(data, digest_size=9).hexdigest()


def _sha_objects(values: Any) -> str:
    return _sha("\x1f".join(f"{type(v).__name__}:{v!r}" for v in values))


class Digester:
    """Reduces answers to JSON. It never reads a lazy attribute of a session."""

    def __init__(self) -> None:
        self.sessions: list[tuple[str, Any]] = []
        self.later: list[tuple[list[Any], Any]] = []

    def owner(self, x: Any) -> str:
        """Which session ``x`` belongs to."""
        missing = object()
        session = getattr(x, "session", missing)
        if session is missing or session is None:
            return "missing" if session is missing else "none"
        return next((name for name, s in self.sessions if s is session), "other")

    def __call__(self, x: Any, *, full: bool = False) -> Any:
        pd, pl, np = (sys.modules.get(n) for n in ("pandas", "polars", "numpy"))
        name = type(x).__name__
        if name in ("Event", "PolarsEvent"):
            items = [[str(k), self(v)] for k, v in x.items()]
            return {"class": name, "year": x.year, "items": items}
        if pd is not None and hasattr(pd, "DataFrame"):
            if isinstance(x, pd.DataFrame):
                return self.pandas_frame(x)
            if isinstance(x, pd.Series):
                return {
                    "class": name,
                    "name": repr(x.name),
                    "index": self.index(x.index),
                    "dtype": str(x.dtype),
                    "values": self.array(x.array),
                    "session": self.owner(x),
                    "driver": repr(x.__dict__.get("driver")),
                }
            if isinstance(x, pd.Index):
                return self.index(x)
            if isinstance(x, pd.api.extensions.ExtensionArray):
                return {"class": name, "dtype": str(x.dtype), "values": self.array(x)}
        if pl is not None and hasattr(pl, "DataFrame"):
            if isinstance(x, pl.DataFrame):
                return self.polars_frame(x)
            if isinstance(x, pl.Series):
                return {"class": name, "name": x.name, "column": self.column(x)}
        if np is not None and isinstance(x, getattr(np, "ndarray", ())):
            values = _sha_objects(x.ravel()) if x.dtype == object else _sha(x.tobytes())
            return {"class": name, "dtype": str(x.dtype), "shape": x.shape, "values": values}
        if name == "Session":
            return {"class": name, "is": [x.year, x.gp, x.session, x.lib]}
        if name == "LazyTelemetryDict":
            return {"class": name, "keys": list(x)}
        if type(x).__module__ == "tif1.models_polars" and hasattr(x, "to_dict"):
            row = {str(k): self(v) for k, v in x.to_dict().items()}
            return {
                "class": name,
                "row": row,
                "session": self.owner(x),
                "name": repr(getattr(x, "name", None)),
            }
        if isinstance(x, dict):
            # All laps of a session: the order of the keys depends on the threads that read the
            # driver rows (pandas, control against control), so it is kept apart.
            many = len(x) > 100
            keys = sorted(x, key=repr) if many else list(x)
            items = [
                [repr(k), self(x[k]) if full or not many or i % 16 == 0 else self.size(x[k])]
                for i, k in enumerate(keys)
            ]
            order = _sha(repr(list(x))) if many else ""
            return {"class": name, "len": len(x), "order": order, "items": items}
        if isinstance(x, list | tuple | set):
            return {"class": name, "items": [self(v) for v in x]}
        return self.scalar(x)

    @staticmethod
    def size(x: Any) -> list[Any]:
        """Class and length only."""
        return [type(x).__name__, len(x) if hasattr(x, "__len__") else repr(x)]

    @staticmethod
    def scalar(x: Any) -> dict[str, Any]:
        name = type(x).__name__
        if name == "NaTType":
            text = None
        elif hasattr(x, "isoformat"):
            text = x.isoformat()
        elif isinstance(x, float):
            text = repr(float(x))
        else:
            text = None if x is None else re.sub(r"0x[0-9a-f]+", "0x", repr(x))
        return {"type": name, "v": text}

    def index(self, index: Any) -> dict[str, Any]:
        text = repr(index) if type(index).__name__ == "RangeIndex" else ""
        return {
            "class": type(index).__name__,
            "dtype": str(index.dtype),
            "names": repr(list(index.names)),
            "range": text,
            "len": len(index),
            "values": "" if text else self.array(index.array),
        }

    @staticmethod
    def array(a: Any) -> str:
        """A hash of a pandas array: missing values and element types included."""
        import numpy as np
        import pandas as pd

        if isinstance(a, pd.Categorical):
            return _sha(a.codes.tobytes()) + _sha_objects([*a.categories, a.ordered])
        if hasattr(a, "asi8"):
            return _sha(a.asi8.tobytes())
        if isinstance(a, pd.arrays.IntegerArray | pd.arrays.FloatingArray | pd.arrays.BooleanArray):
            kind = a.dtype.numpy_dtype
            return _sha(a.isna().tobytes() + a.to_numpy(dtype=kind, na_value=0).tobytes())
        if isinstance(a.dtype, pd.StringDtype) and len(a) > 50_000:
            return _sha(a.isna().tobytes()) + _sha("\x1f".join(a.fillna("").tolist()))
        values = np.asarray(a)
        return _sha_objects(values) if values.dtype == object else _sha(values.tobytes())

    def pandas_frame(self, x: Any) -> dict[str, Any]:
        columns = []
        for i, label in enumerate(x.columns):
            array = x.iloc[:, i].array
            dtype = f"{array.dtype} {getattr(array.dtype, 'storage', '')}".strip()
            columns.append([str(label), dtype, self.array(array)])
        return {
            "class": type(x).__name__,
            "index": self.index(x.index),
            "labels": self.index(x.columns),
            "columns": columns,
            "attrs": repr(x.attrs),
            "session": self.owner(x),
            "driver": repr(x.__dict__.get("driver")),
        }

    def polars_frame(self, x: Any) -> dict[str, Any]:
        return {
            "class": type(x).__name__,
            "height": x.height,
            "columns": [self.column(x.get_column(name)) for name in x.columns],
            "session": self.owner(x),
            "driver": repr(x.__dict__.get("driver")),
        }

    def column(self, s: Any) -> list[Any]:
        import polars as pl

        entry: list[Any] = [s.name, str(s.dtype), ""]
        if s.dtype in (pl.Categorical, pl.Enum):
            s = s.cast(pl.String)
        elif s.dtype.is_temporal():
            s = s.to_physical()
        else:
            s = s.clone()  # an edit must not reach a hash that is taken later
        if s.len() < _BIG or s.dtype in (pl.Object, pl.List, pl.Struct, pl.Null):
            entry[2] = _sha(repr(s.to_list()))
        else:
            self.later.append((entry, s))  # numpy is not imported before the last step
        return entry

    def finish(self) -> None:
        """Hash the long polars columns."""
        import polars as pl

        for entry, s in self.later:
            if s.dtype == pl.String:
                entry[2] = _sha("\x1f".join("\x00" if v is None else v for v in s.to_list()))
                continue
            nulls = s.is_null().to_numpy().tobytes() if s.null_count() else b""
            values = s.fill_null(False if s.dtype == pl.Boolean else 0)
            entry[2] = _sha(nulls + values.to_numpy().tobytes())
        self.later = []


def _names_for(code: str, env: dict[str, Any]) -> None:
    """Import what a statement names, not earlier: a polars session must work without pandas."""
    if "pd." in code and "pd" not in env:
        import pandas as pd

        env["pd"] = pd
    if "pl." in code and "pl" not in env:
        import polars as pl

        env["pl"] = pl
    if "plotting." in code and "plotting" not in env:
        from tif1 import plotting

        env["plotting"] = plotting
    if "delta_time(" in code and "delta_time" not in env:
        from tif1.utils import delta_time

        env["delta_time"] = delta_time


def _failure(exc: Exception) -> dict[str, Any]:
    text = re.sub(r"0x[0-9a-f]+", "0x", str(exc))
    return {"exc": type(exc).__name__, "msg": text[:300]}


def play(steps: list[dict[str, Any]]) -> dict[str, Any]:
    """Run one sequence and digest every answer."""
    import copy
    import pickle
    from itertools import islice

    import tif1

    env: dict[str, Any] = {"tif1": tif1, "copy": copy, "pickle": pickle, "islice": islice}
    digest = Digester()
    answers: list[Any] = []

    def safe(x: Any, *, full: bool = False) -> Any:
        try:
            return digest(x, full=full)
        except Exception as exc:  # shown by the parent, never ignored
            return {"digest_error": f"{type(x).__name__}: {type(exc).__name__}: {exc}"[:300]}

    for step in steps:
        code, target = step["c"], step["t"]
        env.pop("_", None)
        try:
            _names_for(code, env)
            if step["k"] == "edit":
                exec(compile(code, "<edit>", "exec"), env)
                answers.append(safe(env[target]))
                continue
            value = eval(compile(code.strip(), "<step>", "eval"), env)
        except Exception as exc:  # exceptions are part of the behaviour
            answer = _failure(exc)
            if step["k"] == "edit" and target in env:
                answer["after"] = safe(env[target])
            if step["k"] == "trip" and step["src"] in env:
                answer["src"] = safe(env[step["src"]])
                try:
                    for i, line in enumerate(step["fallback"]):
                        if i == 0:
                            env["X"] = eval(line, env)
                        else:
                            eval(line, env)
                    env[target] = env["X"]
                    if type(env[target]).__name__ == "Session":
                        # Some answers depend on which tables are loaded, on both trees.
                        for table in ("laps", "results"):
                            if getattr(env[step["src"]], f"_{table}") is not None:
                                getattr(env[target], table)
                        digest.sessions.append((target, env[target]))
                except Exception as other:
                    answer["fallback"] = _failure(other)
            answers.append(answer)
            continue
        env[target] = value
        if type(value).__name__ == "Session" and not any(s is value for _, s in digest.sessions):
            digest.sessions.append((target, value))
        answer = safe(value, full="# full" in code)
        if step["k"] == "trip":
            answer = {"trip": answer, "src": safe(env[step["src"]])}
        answers.append(answer)
    loaded = sorted(n for n in ("pandas", "numpy", "pyarrow") if n in sys.modules)
    end = {}
    for step in steps:
        name = step["t"]
        if name in env and name not in end:
            x = env[name]
            if hasattr(x, "__len__") and len(x) > 100_000:
                continue
            end[name] = safe(x)
    try:
        end["laps"] = safe(env["v0"].laps)
    except Exception as exc:
        end["laps"] = _failure(exc)
    digest.finish()
    return {"answers": answers, "end": end, "loaded": loaded}


def count_hits(lib: str) -> Counter[str]:
    """Wrap the functions the round changed and count the calls that took the new path."""
    from tif1 import cache, core

    hits: Counter[str] = Counter()

    def wrap(owner: Any, name: str, took: Any = lambda _: True) -> None:
        old = getattr(owner, name)

        def counted(*args: Any, **kwargs: Any) -> Any:
            result = old(*args, **kwargs)
            hits[f"{name} called"] += 1
            hits[f"{name} took the new path"] += bool(took(result))
            return result

        setattr(owner, name, counted)

    def some(result: Any) -> bool:
        return result is not None

    wrap(core.Session, "__setstate__")
    wrap(cache, "_cut_polars_laps")
    if lib == "pandas":
        from tif1 import models
        from tif1.core_utils import pandas_blocks

        wrap(cache.SessionMemo, "_lone_lap_frame", some)
        wrap(models.Laps, "_run_rows")
        wrap(models.Laps, "_category_mask", some)
        wrap(pandas_blocks, "_str_array")
    else:
        from tif1 import event_polars, models_polars

        wrap(models_polars, "_holds_lone_lap", bool)
        wrap(core.Session, "_cached_payload_telemetry_df", some)
        wrap(models_polars._TIF1Frame, "to_pandas")
        wrap(event_polars.PolarsEvent, "__init__")
    return hits


def worker(job_file: str) -> None:
    """Run the sequences of a job file; one JSON line per sequence."""
    job = json.loads(Path(job_file).read_text(encoding="utf-8"))
    import faulthandler
    import logging
    import warnings

    faulthandler.dump_traceback_later(job["dump_after"])  # a hang shows where it is
    logging.disable(logging.CRITICAL)
    warnings.simplefilter("ignore")
    import tif1

    hits = count_hits(job["lib"]) if job["hits"] else None
    with Path(job["out"]).open("w", encoding="utf-8") as out:
        out.write(json.dumps({"tif1": tif1.__file__}) + "\n")
        out.flush()
        for steps in job["sequences"]:
            out.write(json.dumps(play(steps)) + "\n")
            out.flush()
        if hits is not None:
            out.write(json.dumps({"hits": hits}) + "\n")


# -- the comparison ------------------------------------------------------------------------------------


def differences(old: Any, new: Any, path: str = "") -> list[str]:
    """Paths at which two digests differ."""
    if isinstance(old, dict) and isinstance(new, dict):
        found = []
        for key in [*old, *(k for k in new if k not in old)]:
            if key == "msg":
                continue
            if key not in old or key not in new:
                found.append(f"{path}.{key}: {'missing' if key not in new else 'extra'}")
            else:
                found += differences(old[key], new[key], f"{path}.{key}")
        return found
    if isinstance(old, list) and isinstance(new, list) and len(old) == len(new):
        name = old[0] if len(old) in (2, 3) and isinstance(old[0], str) else None
        return [
            line
            for i, (a, b) in enumerate(zip(old, new, strict=True))
            for line in differences(a, b, f"{path}[{name if name and i else i}]")
        ]
    if old == new:
        return []
    if isinstance(old, dict | list) or isinstance(new, dict | list):
        return [f"{path}: shape"]
    return [f"{path}: {str(old)[:60]} -> {str(new)[:60]}"]


def _drop(digest: Any, *names: str) -> Any:
    """``digest`` without the given keys, at any depth."""
    if isinstance(digest, dict):
        return {k: _drop(v, *names) for k, v in digest.items() if k not in names}
    return [_drop(v, *names) for v in digest] if isinstance(digest, list) else digest


def _big(digest: Any) -> list[Any]:
    """The digests of dicts in ``digest`` (a round trip holds two)."""
    sides = [digest, *(digest.get(k) for k in ("trip", "src", "after"))]
    return [d for d in sides if isinstance(d, dict) and "order" in d]


def _stdlib_dates(digest: Any) -> Any:
    """An event digest with pandas dates read as stdlib ones."""
    if isinstance(digest, dict):
        same = {"Timestamp": "datetime", "NaTType": "NoneType", "Event": "PolarsEvent"}
        return {
            k: same.get(v, v) if k in ("type", "class") and isinstance(v, str) else _stdlib_dates(v)
            for k, v in digest.items()
        }
    return [_stdlib_dates(v) for v in digest] if isinstance(digest, list) else digest


def _event_ok(old: Any, new: Any, _reference: Any) -> bool:
    return _stdlib_dates(old) == new


def _trip_ok(old: Any, new: Any, _reference: Any) -> bool:
    if old.get("exc") != "TypeError" or "trip" not in new:
        return False
    ours, source = (_drop(new[k], "session") for k in ("trip", "src"))
    return ours == source and _drop(old.get("src"), "session") == source


def _reference_ok(old: Any, new: Any, reference: Any) -> bool:
    # The session is not compared: the reference has one of its own, or a stand-in.
    return reference is not None and _drop(reference, "session", "msg") == _drop(
        new, "session", "msg"
    )


#: The wanted differences: name, backends, statement, the check of the new answer, the reason.
#: ``reference`` is the control's answer for the same question on pandas objects.
INTENDED = [
    (
        "polars event",
        ("polars",),
        r"\.event\b",
        _event_ok,
        "session.event is a PolarsEvent: the values of the control's Event, stdlib dates (NM7)",
    ),
    (
        "pickle",
        ("pandas", "polars"),
        r"^(pickle|copy)\.",
        _trip_ok,
        "the control raises TypeError (lock); the new object equals its source (NM12)",
    ),
    (
        "polars colours",
        ("polars",),
        r"^plotting\.",
        _reference_ok,
        "the control finds no driver; the new answer is the one of a pandas session (NM12)",
    ),
    (
        "polars delta_time",
        ("polars",),
        r"^delta_time\(",
        _reference_ok,
        "the control ignores polars telemetry frames; now as after to_pandas() on them (NM6)",
    ),
]


def judge(lib: str, steps: list[dict[str, Any]], old: Any, new: Any, refs: dict[int, Any]) -> Any:
    """``(unexplained, intended, notes)`` of one sequence in both trees."""
    unexplained: list[tuple[str, list[str]]] = []
    intended: list[str] = []
    notes: list[str] = []
    fell_back = edited = tainted = False
    wanted_targets = set()
    for i, step in enumerate(steps):
        a, b = old["answers"][i], new["answers"][i]
        edited = edited or step["k"] == "edit"
        texts = [json.dumps(side) for side in (a, b)]
        notes += [f"digest error: {text[:300]}" for text in texts if "digest_error" in text]
        if fell_back:  # the control goes on with a stand-in: whose session it is means nothing
            a, b = _drop(a, "session"), _drop(b, "session")
        if lib == "pandas" and '"order"' in texts[0]:
            if [d["order"] for d in _big(a)] != [d["order"] for d in _big(b)]:
                notes.append("key order of fetch_all_laps_telemetry()")
            a, b = _drop(a, "order"), _drop(b, "order")
        lines = differences(a, b)
        if not lines:
            if isinstance(a, dict) and a.get("msg") != b.get("msg"):
                notes.append(f"message: {step['c']}: {a.get('msg')!r} -> {b.get('msg')!r}")
            continue
        rule = next(
            (
                name
                for name, libs, code, check, _ in INTENDED
                if lib in libs and re.search(code, step["c"]) and check(a, b, refs.get(i))
            ),
            None,
        )
        if rule:
            intended.append(rule)
            wanted_targets.add(step["t"])
            if rule == "pickle":
                fell_back = True
                tainted = tainted or edited
        elif tainted:
            notes.append(f"not comparable (the stand-in lacks an earlier edit): {step['c']}")
        else:
            unexplained.append((step["c"], lines))
    for name in old["end"]:
        a, b = old["end"][name], new["end"].get(name)
        if lib == "pandas":
            a, b = _drop(a, "order"), _drop(b, "order")
        if fell_back:
            a, b = _drop(a, "session"), _drop(b, "session")
        if (
            name not in wanted_targets
            and not (tainted and name != "v0")
            and (lines := differences(a, b))
        ):
            unexplained.append((f"at the end: {name}", lines))
    unexplained += [
        (f"at the end: {name}", ["held in the candidate only"])
        for name in new["end"]
        if name not in old["end"] and name not in wanted_targets
    ]
    extra = set(new["loaded"]) - set(old["loaded"])
    if extra:
        notes.append(f"imports: only the candidate loaded {sorted(extra)}")
    return unexplained, intended, notes


def shape(code: str) -> str:
    """A statement without its arguments, for counting and grouping."""
    code = re.sub(r"\"[^\"]*\"|'[^']*'", '""', code)
    code = re.sub(r"\bv\d+\b", "v", code)
    return re.sub(r"\b\d+(\.\d+)?\b", "0", code)


def signature(found: list[tuple[str, list[str]]]) -> str:
    """What differs first, without numbers: one group of differences."""
    code, lines = found[0]
    tail = "at the end" if code.startswith("at the end") else shape(code).rsplit(").", 1)[-1]
    first = re.sub(r"\d+", "0", lines[0].split(":")[0])
    return f"{tail} | {first}"


class Bench:
    """Runs sequences in both trees."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.work = Path(args.work).resolve()
        self.work.mkdir(parents=True, exist_ok=True)
        self.src = {
            "control": Path(args.control).resolve(),
            "candidate": Path(args.candidate).resolve(),
        }
        self.hits: Counter[str] = Counter()
        self.runs = 0
        for arm in self.src:
            folder = self.work / f"cache_{arm}"
            if not (folder / "cache.sqlite").exists() or args.no_frames:
                shutil.rmtree(folder, ignore_errors=True)
                folder.mkdir()
                shutil.copy(Path(args.cache) / "cache.sqlite", folder / "cache.sqlite")
        if args.no_frames:
            self.empty_frames()

    def empty_frames(self) -> None:
        """Delete the stored telemetry frames of both cache copies; the lap payloads stay."""
        for arm in self.src:
            db = sqlite3.connect(self.work / f"cache_{arm}" / "cache.sqlite")
            for table in ("telemetry_frames_drv", "telemetry_frames_pl_ipc"):
                db.execute(f"DELETE FROM {table}")
            db.commit()
            db.close()

    def start(self, arm: str, sequences: list[Any], *, hits: bool = False) -> Any:
        self.runs += 1
        stem = self.work / f"job_{os.getpid()}_{self.runs}_{arm}"
        out = stem.with_suffix(".out")
        job = {"lib": self.args.lib, "sequences": sequences, "out": str(out), "hits": hits}
        job["dump_after"] = max(1, self.args.timeout - 10)
        stem.with_suffix(".json").write_text(json.dumps(job), encoding="utf-8")
        env = {
            **os.environ,
            "PYTHONPATH": str(self.src[arm]),
            "TIF1_CACHE_DIR": str(self.work / f"cache_{arm}"),
            "TIF1_OFFLINE_MODE": "true",
            "PYTHONHASHSEED": "0",
        }
        errors = stem.with_suffix(".err").open("w", encoding="utf-8")
        command = [sys.executable, str(Path(__file__).resolve())]
        process = subprocess.Popen(
            [*command, "worker", str(stem.with_suffix(".json"))],
            env=env,
            cwd=self.work,
            stdout=errors,
            stderr=errors,
        )
        errors.close()
        return arm, process, stem, len(sequences)

    def collect(self, job: Any) -> list[Any]:
        """The answers of a worker, after a check that it ran the right tree."""
        arm, process, stem, count = job
        try:
            code = process.wait(timeout=self.args.timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            code = f"{process.wait()} (timeout)"
        lines = []
        if stem.with_suffix(".out").exists():
            text = stem.with_suffix(".out").read_text(encoding="utf-8")
            lines = [json.loads(line) for line in text.splitlines() if line.endswith("}")]
        errors = stem.with_suffix(".err").read_text(encoding="utf-8")
        for suffix in (".json", ".out", ".err"):
            stem.with_suffix(suffix).unlink(missing_ok=True)
        if not lines or not Path(lines[0]["tif1"]).is_relative_to(self.src[arm]):
            sys.exit(f"{arm}: wrong tree or no start: {lines[:1]} exit {code}\n{errors[-3000:]}")
        if "hits" in lines[-1]:
            self.hits.update(lines.pop()["hits"])
        lines = lines[1:]
        if len(lines) < count:
            print(f"!! {arm} stopped at sequence {len(lines)} of {count}, exit {code}")
            print(errors[-6000:])
        return lines

    def pair(self, sequences: list[Any], *, hits: bool = False) -> list[tuple[Any, Any]]:
        """The answers of both trees, run side by side."""
        jobs = [
            self.start("control", sequences),
            self.start("candidate", sequences, hits=hits),
        ]
        old, new = (self.collect(job) for job in jobs)
        return list(zip(old, new, strict=False))

    def judged(self, sequences: list[Any], *, hits: bool = False) -> list[Any]:
        """:func:`judge` for every sequence, with the reference answers it needs."""
        pairs = self.pair(sequences, hits=hits)
        wanted = []
        for n, (old, new) in enumerate(pairs):
            for i, step in enumerate(sequences[n]):
                if differences(old["answers"][i], new["answers"][i]):
                    if "ref" in step:
                        wanted.append((n, i, step["ref"]))
                    elif "ref_code" in step:
                        last = {"t": step["t"], "c": step["ref_code"], "k": "get"}
                        wanted.append((n, i, [*sequences[n][:i], last]))
        refs: dict[int, dict[int, Any]] = {}
        if wanted and self.args.lib == "polars":
            answers = self.collect(self.start("control", [w[2] for w in wanted]))
            for (n, i, _), answer in zip(wanted, answers, strict=False):
                refs.setdefault(n, {})[i] = answer["answers"][-1]
        return [
            judge(self.args.lib, sequences[n], old, new, refs.get(n, {}))
            for n, (old, new) in enumerate(pairs)
        ]

    def shrink(self, steps: list[Any], before: list[Any]) -> tuple[list[Any], Any, str]:
        """The shortest sequence with the same first difference, and how it was reproduced."""
        found = self.judged([steps])
        how = "alone in a fresh process"
        if not found or not found[0][0]:
            found = [r for r in self.judged([*before, steps])[-1:] if r[0]]
            if found:
                return steps, found[0][0], f"only after the {len(before)} sequences before it"
            return steps, None, "not reproduced"
        key, best = signature(found[0][0]), found[0][0]
        while len(steps) > 1:
            shorter = []
            for i in range(1, len(steps)):
                gone, kept = {steps[i]["t"]} if steps[i]["k"] != "edit" else set(), []
                for j, step in enumerate(steps):
                    names = set(re.findall(r"\bv\d+\b", step["c"])) | {step["t"]}
                    if j == i or (j > i and names & gone):
                        gone |= {step["t"]} if step["k"] != "edit" else set()
                    else:
                        kept.append(step)
                shorter.append(kept)
            shorter.sort(key=len)
            results = self.judged(shorter)
            hit: Any = next(
                (
                    (kept, r[0])
                    for kept, r in zip(shorter, results, strict=False)
                    if r[0] and signature(r[0]) == key
                ),
                None,
            )
            if hit is None:
                break
            steps, best = hit
        alone = self.judged([steps])
        if not alone or not alone[0][0]:
            how = "shortened form only after other sequences in the process"
        return steps, best, how


def text_of(steps: list[dict[str, Any]]) -> str:
    """The sequence as a script."""
    return "\n".join(
        f"    {s['c']}" if s["k"] == "edit" else f"    {s['t']} = {s['c']}" for s in steps
    )


def read_script(text: str) -> list[list[dict[str, Any]]]:
    """Sequences written as in the reports; an empty line ends one. ``#`` lines are comments."""
    sequences: list[list[dict[str, Any]]] = [[]]
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            sequences.append([])
        elif not line.startswith("#"):
            got = re.match(r"(v\d+) = (.*)$", line)
            if got is None:
                target = re.search(r"\bv\d+\b", line)
                sequences[-1].append({"t": target[0] if target else "", "c": line, "k": "edit"})
                continue
            step = {"t": got[1], "c": got[2], "k": "get"}
            source = re.match(r"(?:pickle|copy)\..*\b(v\d+)\)+$", got[2])
            if source:
                step |= {"k": "trip", "src": source[1], "fallback": [f"copy.copy({source[1]})"]}
            sequences[-1].append(step)
    return [steps for steps in sequences if steps]


def check(args: argparse.Namespace) -> int:
    """Run the sequences of ``--script``, each in a fresh process of both trees."""
    bench, left = Bench(args), 0
    for steps in read_script(Path(args.script).read_text(encoding="utf-8")):
        if args.no_frames:
            bench.empty_frames()
        pair = bench.pair([steps])
        if not pair:
            left += 1
            continue
        old, new = pair[0]
        found, wanted, notes = judge(args.lib, steps, old, new, {})
        left += bool(found)
        print(
            f"\n{text_of(steps)}\n  -> {'DIFFERS' if found else 'same'} {wanted or ''} {notes or ''}"
        )
        for side, answers in (("control", old), ("candidate", new)):
            errors = [
                f"{s['t']}: {a['exc']}: {a['msg'][:90]}"
                for s, a in zip(steps, answers["answers"], strict=True)
                if "exc" in a
            ]
            print(f"  {side} raised: {errors}")
        for code, lines in found[:6]:
            print(f"  {code}\n      " + "\n      ".join(lines[:8]))
    return int(bool(left))


def run(args: argparse.Namespace) -> int:
    """Compare the two trees on the sequences of the seeds, within the time budget."""
    started = time.monotonic()
    bench = Bench(args)
    made = [make(args.lib, args.seed + i) for i in range(args.count)]
    batches = [[m] for m in made if m["fresh"]]
    rest = [m for m in made if not m["fresh"]]
    plain = [rest[i : i + args.batch] for i in range(0, len(rest), args.batch)]
    # One long batch, then fresh processes: both kinds are in every run, however short.
    order: list[Any] = []
    per = max(1, len(batches) // max(1, len(plain)))
    while plain or batches:
        order += [plain.pop(0)] if plain else []
        order += [batches.pop(0) for _ in range(min(per, len(batches)))]
    totals: Counter[str] = Counter()
    intended: Counter[str] = Counter()
    notes: Counter[str] = Counter()
    calls: Counter[str] = Counter()
    groups: dict[str, list[Any]] = {}
    while order:
        batch = order.pop(0)
        if time.monotonic() - started > args.seconds:
            break
        sequences = [m["steps"] for m in batch]
        results = bench.judged(sequences, hits=args.hits)
        if len(results) < len(batch):  # a worker hung or died: go on after that sequence
            stopped = batch[len(results)]
            totals["a worker stopped"] += 1
            print(f"stopped in seed {stopped['seed']}:\n{text_of(stopped['steps'])}")
            if batch[len(results) + 1 :]:
                order.insert(0, batch[len(results) + 1 :])
        totals["sequences"] += len(results)
        totals["in a fresh process"] += len(batch) == 1
        for n, (unexplained, wanted, remarks) in enumerate(results):
            totals["calls"] += len(sequences[n])
            calls.update(shape(s["c"]).rsplit(").", 1)[-1][:60] for s in sequences[n])
            intended.update(wanted)
            notes.update(re.sub(r"\bv\d+\b", "v", r) for r in remarks)
            if unexplained:
                totals["sequences that differ"] += 1
                groups.setdefault(signature(unexplained), []).append(
                    (batch[n]["seed"], sequences[n], sequences[:n], unexplained)
                )
    totals["seconds"] = round(time.monotonic() - started)
    print(f"## {args.lib}, seeds from {args.seed}: {dict(totals)}")
    print(f"intended: {dict(intended)}")
    if args.hits:
        print(f"hits: {json.dumps(bench.hits, indent=1)}")
    if args.calls:
        print("calls: " + "; ".join(f"{k} {v}" for k, v in calls.most_common(args.calls)))
    for note, count in notes.most_common(25):
        print(f"note x{count}: {note[:400]}")
    for key, cases in sorted(groups.items(), key=lambda g: -len(g[1])):
        print(f"\n### {len(cases)}x {key}  (seeds {[c[0] for c in cases][:12]})")
        seed, steps, before, found = min(cases, key=lambda c: len(c[1]))
        how = "not shrunk (time)"
        if time.monotonic() - started < args.seconds + args.shrink_seconds:
            steps, best, how = bench.shrink(steps, before)
            found = best or found
        print(f"seed {seed}, {how}:\n{text_of(steps)}")
        for code, lines in found[:4]:
            print(f"  {code}\n      " + "\n      ".join(lines[:5]))
    print(f"\n{len(groups)} kinds of difference, {round(time.monotonic() - started)} s in total")
    return int(bool(groups))


def main() -> int:
    """Read the command line."""
    if sys.argv[1:2] == ["worker"]:
        worker(sys.argv[2])
        return 0
    parser = argparse.ArgumentParser(description="Random call sequences, tree against tree.")
    parser.add_argument("command", choices=["run", "show", "check"])
    parser.add_argument("--lib", choices=["pandas", "polars"], required=True)
    parser.add_argument("--control")
    parser.add_argument("--candidate")
    parser.add_argument("--cache", help="folder of a filled cache.sqlite; it is copied per tree")
    parser.add_argument("--work", help="scratch folder; the cache copies stay there")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--count", type=int, default=400)
    parser.add_argument("--batch", type=int, default=50, help="sequences per process")
    parser.add_argument("--seconds", type=float, default=110, help="start no batch after this")
    parser.add_argument("--shrink-seconds", type=float, default=40)
    parser.add_argument("--timeout", type=float, default=100, help="of one process, in seconds")
    parser.add_argument("--calls", type=int, default=0, help="print the N most frequent calls")
    parser.add_argument("--script", help="sequences for check, as printed by run")
    parser.add_argument("--hits", action="store_true")
    parser.add_argument("--no-frames", action="store_true")
    args = parser.parse_args()
    if args.command == "show":
        for i in range(args.count):
            one = make(args.lib, args.seed + i)
            print(f"seed {one['seed']}{' (fresh process)' if one['fresh'] else ''}")
            print(text_of(one["steps"]))
        return 0
    if not (args.control and args.candidate and args.cache and args.work):
        parser.error("run and check need --control, --candidate, --cache and --work")
    return check(args) if args.command == "check" else run(args)


if __name__ == "__main__":
    sys.exit(main())
