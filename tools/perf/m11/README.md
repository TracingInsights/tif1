# Mycenae M11 probes: the pooled polars telemetry tier read

Set `PYTHONPATH=src`, `TIF1_CACHE_DIR` (a cache primed by
`tools/perf/mycenae_prime.py`) and `TIF1_OFFLINE_MODE=true`, and run both
scripts through `tools/perf/heavy.py`.

- `probe_ipc_pool.py [rounds] [variants]`: times the tier read with several
  readers in fresh processes. It needs a control tree (`../control/src`, or set
  `M11_CONTROL_SRC`). `tree` is this checkout.
- `compare_readers.py`: checks that the new read and `pl.read_ipc` give the
  same frames for the cached race and qualifying rows.

Pitfall: both measure the read without pyarrow. When pyarrow is already
imported, tif1 reads these rows with pyarrow instead.

`compare_readers.py` holds the cache in a module global, so the interpreter can
print an ignored `Cache.__del__` traceback at exit (`os` is already gone in
`Cache._cancel_prefetches`). It does not affect the result.
