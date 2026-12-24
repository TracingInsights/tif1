# Review of NM3 (24 December 2026, tree as of 10:52 IST)

**Ready.** Nothing must be fixed. The verdict PARTIAL is honest and the numbers support it. Whether to merge it is a
decision about memory, see below.

## Must fix

Nothing.

## For the integrator to decide

- The held rows have no bound. A script that asks twice for the telemetry of all 20 drivers of a race ends at 463 MB
  instead of 221 (my run on the sandbox, frames dropped in the loop; the report has 450 against 223). The section in
  `HYPOTHESES.md` asked for a bounded memo. The memory stays until the session goes. In return the third request and
  later ones cost a third, and the second request, the case of the hypothesis, does not get faster (0 of 8 for one
  driver, 1 of 8 for six). If you want the gain without this risk, keep the rows of only the last few drivers asked
  for again (six rows are about 80 MB). Then measure the grid loop again, because a small bound gives it nothing.
- With NM4 merged, reading one fastest lap of a driver no longer holds the driver's row. So the sentence "sessions
  that read single laps of three drivers hold every row already (382 MB)" is true for this tree only, and the memory
  of NM3 is then new memory in those scripts too. Measure the two together.

## Optional

- A fault that is older than this round, not a fault of NM3: an edit of a lap frame with `iloc` reaches the driver's
  telemetry. Input, after `load()` on the 2025 Bahrain race: read `pick_drivers("VER").iloc[3].telemetry`, then
  `t = pick_drivers("VER").iloc[4].telemetry; t.iloc[:, t.columns.get_loc("Speed")] = 0.0`. Now
  `pick_drivers("VER").telemetry` has zeros in that lap. The control does the same. The lap frame is a view of the
  held row and pandas does not know that they share memory. `t["Speed"] = 0.0` and one `.loc` cell of `nGear` do not
  do it. It deserves its own ticket.

## Checked and fine

- The first version (shared shallow copies) let array writes reach later frames. In this version my probe finds 0 of
  these leaks: writes to `to_numpy()`, `values` and `array` of all 23 columns stay in their frame.
- All 20 drivers of the race and of qualifying, three requests each, `car_data[d]`, and for four drivers odd laps,
  reversed laps, one lap, repeated laps and the last laps: 160 comparisons against a session that held nothing, 0
  differ (values, dtypes, index class, class, driver, attrs).
- A lap frame read after the row is held is right.
- Four threads that ask for all drivers at the same time: every frame is right.
- A row that is missing or corrupt: the per-lap path answers, as in the control.
- The first request is unchanged, so a script that asks once pays nothing. A session without `load()` and a polars
  session do not reach the new lines.
- NM12: a pickled session does not carry the new attribute, so it starts empty in the other process.
- The files that the report names exist, and its table matches `NM3_held_row_ab.json`.
