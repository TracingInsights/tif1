# Nemea NF4 probes: polars `fetch_all_laps_telemetry()` against its floor

Set `PYTHONPATH=src`, `TIF1_CACHE_DIR` (a primed cache with the 2025 Bahrain race
and qualifying) and `TIF1_OFFLINE_MODE=true`. Run the scripts through
`tools/perf/heavy.py`.

- `phases.py`: the wall of the script in named parts that add up, for the tree,
  a control tree (`--control-src`, default `../control/src`) and floors that
  read the same rows without tif1 in N threads (`floor8`).
- `split.py`: the serial parts in one thread: read, decode, concatenate, slice,
  wrap.
- `compare.py`: digests of the frames of the cached race and qualifying. Two
  trees must print the same lines.

Pitfall: all of them read without pyarrow. When pyarrow is already imported,
tif1 reads these rows with pyarrow and takes another path.
