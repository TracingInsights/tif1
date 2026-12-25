# Data tools

These scripts write the files that tif1 reads first from the season repositories
(`TracingInsights/{year}`). The JSON files stay, and older tif1 versions read them.

| File | What it does |
| --- | --- |
| `encode_driver_telemetry.py` | Writes `{driver}/tel.v3.{first}.bin`: ten laps of a driver per file. |
| `encode_session_bundle.py` | Writes `session.v1.bin`: the small files of a session in one file. |
| `build_formats_index.py` | Writes `formats.v1.json`: which sessions have the new files. |
| `check_published_season.py` | Downloads a sample of every session from both CDNs and compares it with git. |
| `season_files.yml` | The GitHub workflow that runs the three scripts on a season repository. |

The formats are described in `design/TELEMETRY_COLUMNAR_FORMAT.md` and
`design/SESSION_BUNDLE_FORMAT.md`.

## Publish a season

1. Copy `season_files.yml` to `.github/workflows/` of the season repository. Add `Season files` to
   the `workflow_run` list of its `release.yml`. The release starts the Hugging Face sync.
2. Start the workflow without `publish`. It encodes every weekend in a job of its own, compares
   every file with its JSON, and commits nothing.
3. Start it with `publish`. One commit adds the files and the index.
4. When the Hugging Face sync is done, run `check_published_season.py`. Then name the season in
   `COMPLETE_SEASONS` (`src/tif1/published_formats.py`) for the next tif1 release.

## Pitfalls

- Use the `tif1-native` version from PyPI (`TIF1_NATIVE` in the workflow), not a local build.
- An encoded lap is not compared again when its JSON changes. After a correction, run
  `encode_driver_telemetry.py --force` for that session.
- `sync_hf_bucket.py` in the season repositories compares file sizes only. A rebuilt file of the same
  size is not uploaded.
- jsDelivr sometimes answers 403 for a file its edge has not cached ("Package size exceeded the
  configured limit of 50 MB"), old and new files alike: 7 of 480 random files. It lasts about a minute,
  and asking again at once does not help. tif1 then reads Hugging Face, so that copy must be complete.
- An empty `HF_TOKEN` secret makes every upload to Hugging Face fail: read the log of the sync.
- Zenodo archives each data release of 2018 to 2025. Two releases within a few minutes collide there, and
  the later one stays an unpublished draft. Push a correction and publish the files in one release.
- 2026 had 24 laps of 3 or 4 samples with nine `acc_y` and `acc_z` values (its smoothing). tif1 builds
  no polars frame for such a lap, from the JSON or from the file.
- The workflow is for seasons that are over. The current season needs new bundles after each session
  and after each race.
- Do not delete published files. tif1 remembers that a session has them.
