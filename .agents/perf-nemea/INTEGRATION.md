# Nemea round: how the changes were put together

The log with times is `DECISIONS.md`, the numbers are in `RESULTS.md` and `FLOOR.md`. Every change had one review of
its own (`<ID>_REVIEW.md`), then the combined tree was tested by CB1, CB2 and CB3. The integrator's own merges, the fixes of
CB1-CB3, FL1 and FL2 had a second reader at the end (`FINAL_REVIEW.md`, `FINAL_REVIEW_2.md`, `PLATFORMS_REVIEW.md`, `TEXTS_REVIEW.md`).

## Changed during the merge

- NM1: the huge-page path is removed, not made optional. It cost up to 7 times the read when memory was fragmented and gave 0.5 ms
  a row when it was not.
- NM3: limited to six drivers. Holding every driver costs more memory than it saves time.
- NM4 and NM9: the lap clock comes from the table as loaded, integer channels are copied, and picked rows are copies. An edit
  cannot reach another frame.
- NM5: laps read before `load()` do not count as a loop; a lap whose clock is unknown, or differs from the table as loaded, is
  read from the stored row.
- NM12: a forked process starts with its own connections, threads, slots, locks and cache. The first version of the fork hooks
  could deadlock two threads; the final review found it by reading.
- NF2: without its `_pickle` part.
- NF3: only the change of the memory pool of text columns.
- FL1: without the one-copy read (`FL1_blob_rejected.patch`) and without the lap-join shortcut
  (`FL1_join_rejected.patch`): measured on their own, neither gained in the real loop.
- FL2: with its last fix: a row that is held is not read a second time for a lap that has no telemetry.

## Costs that were accepted

- NM1: 6-10 ms in a loop over 20 drivers when free huge pages are plentiful.
- NM3: about 80 MB for six held drivers, and a slower second request (47 -> 56 ms for six drivers).
- NM4, NM5: 22-37 ms when a script reads the fastest lap of each driver and then their other laps.
- NM6: the first `delta_time` of a polars script imports pandas.
- NF6: PNG files are 6-7% larger on average, single ones up to 53%.
- NM10: up to eight files of about 60 KB are fetched for nothing when a cold loop stops early.
- FL2: 5% more peak memory for the whole loop, 138 MB more when it stops at ten drivers; up to 4 ms lost at exactly four
  drivers; about 8 ms more for a `fetch_all_laps_telemetry()` after the loop.

## Left for later

- A fork during a very slow cache write goes on after 0.5 s; the child's own cache writes can then wait and fail (older).
- After `load_async()` a lone polars lap reads the whole row: `laps_async()` does not fill the lap cache that its clock check needs.
- Some locks that are held for microseconds are not renewed in a forked child (`FINAL_REVIEW_2.md`, D; older).
- An `iloc` edit of a lap's telemetry can reach the driver's telemetry on pandas (older; half gone with NM4).
- `session.get_driver("VER").laps` shares its arrays with `session.laps` on pandas (older).
- NM10 on slow links: the slot limit of 3 s can start a request twice.
- Two sessions of one race with `enable_cache=False` share their lookahead slots.
- A pickled polars `session.laps` loses its session.
- NF7: the Rust row decoder (`NF7_native.patch`) needs a `tif1-native` release with Mac wheels, or `<0.3` for macOS.
- `car_data` writes `Time` twice on pandas (about 5 ms for all drivers, an estimate; `FL1.md`).
