# Review of NM11 (24 December 2026, 10:43 IST)

**Ready.** REJECT is supported by the numbers and by the list of what breaks. Nothing in `src/` to merge.

## Must fix

Nothing.

## Optional

1. `NM11.md`, notes: "`ruff check` passed on the probe. LINT_LINE" is an open mark. Fill it in or delete it.
2. "The `tif1` arm is the most that `__lazy_modules__` can give" is not exact. That arm sets the mode `all` and a Python
   filter for the whole process, so the filter runs for every module-level import of pandas and numpy too. A
   `__lazy_modules__` list has no such cost. The arm shows the most that can be deferred, but its wall includes the filter
   calls. The conclusion stays: only about 7 modules are never loaded. Say it in one sentence.
3. pandas `notebook` takes 2,543 ms here. NF1 has 380 ms for the `notebook` workload of `delphi_warm_bench` on the same
   sandbox with Python 3.13. So this run probably did not read the frame tier (no lz4 wheel on 3.15, the rows
   of the shared cache are lz4). Then "warm cache" is not true for this line, and a 20 ms effect cannot be seen in it.
   Mark the line, or leave `notebook` out of "nothing measurable".
4. If point 3 is right, it is a finding of its own: a user who moves to 3.15 with an old cache gets no error, only a slow
   first run. One line in the notes for the integrator is enough.

## Checked and fine

- All medians and pair counts of the sandbox table agree with the three `NM11_box_*.json` files.
- The `window` arm imports pandas before the timers of the steps start, so its `import` and `get_session` steps cannot be
  compared. The report uses only the wall and the later steps.
- The text about PEP 810 (new syntax, `__lazy_modules__`, mode and filter for the whole interpreter) and the thread
  points agree with what the probe does. The `leak` command shows the restore race with two overlapping windows.
- `src/` and `tests/` equal the control. The private 3.15 virtualenv is deleted.
- Not checked: the "15 of 15 calls fail" and the list of `pd.*` paths. The 3.15 virtualenv is gone, and I did not build
  another one.


## Update, 11:20 IST: ready

The author answered optional points 1-4 in the report (10:49 edit). `src/` is still unchanged and the verdict is still REJECT.
The new numbers for `import tif1` (8.0 -> 15.2 and 7.8 -> 14.8 ms) and for the per-lap loop (2.0-2.6 s in all 8 rounds of every
arm) agree with the JSON files. The module counts (668/659, 428/417) are not in these files; not checked.
