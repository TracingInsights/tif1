"""Which reads see an edit of a returned lap frame? Prints one line per case (pandas).

PYTHONPATH=<tree>/src python edit_probe.py
"""

import tif1

DRIVER = "STR"
READS = {
    "same lap .telemetry": lambda s, lap: s.laps.pick_driver(DRIVER).iloc[lap].telemetry,
    "same lap get_telemetry()": lambda s, lap: s.laps.pick_driver(DRIVER).iloc[lap].get_telemetry(),
    "car_data": lambda s, _: s.car_data[DRIVER],
    "driver laps .telemetry": lambda s, _: s.laps.pick_driver(DRIVER).telemetry,
    "fetch_all": lambda s, lap: s.fetch_all_laps_telemetry()[(DRIVER, lap + 1)],
}

for load in (True, False):
    for first in (".telemetry", ".get_telemetry()", ".get_car_data()"):
        for before in ("nothing", "another lap of the driver"):
            for edit in ("iloc", "column"):
                line = []
                for name, read in READS.items():
                    s = tif1.get_session(2025, 4, "R", lib="pandas")
                    if load:
                        s.load()
                    if before != "nothing":
                        _ = s.laps.pick_driver(DRIVER).iloc[20].telemetry
                    lap = s.laps.pick_driver(DRIVER).iloc[5]
                    frame = eval("lap" + first)
                    clock = frame["SessionTime"].iloc[2]
                    if edit == "iloc":
                        frame.iloc[:5, frame.columns.get_loc("RPM")] = None
                    else:
                        frame["RPM"] = 0
                    again = read(s, 5)
                    rows = again[again["SessionTime"] == clock]
                    seen = bool(rows["RPM"].isna().any() or (rows["RPM"] == 0).any())
                    line.append(f"{name}={'SEEN' if seen else 'no'}")
                print(f"load={load} read={first} before={before} edit={edit}: {', '.join(line)}")
