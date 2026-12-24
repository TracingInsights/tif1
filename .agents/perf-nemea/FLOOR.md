# Floor and starting point

`tools/perf/nemea_floor.py --rounds 7` on the sandbox (4 cores, quiet), control 702b260, 24 December 2026, 09:30 IST. Whole-process wall in ms.

```
python                       median      16  min      16
floor_pandas_import          median     256  min     238
floor_polars_import          median     119  min     111
floor_pandas_all_rows        median     305  min     288
floor_polars_all_rows        median     195  min     188
tif1_pandas_get_session      median     206  min     194
tif1_pandas_laps_results     median     213  min     202
tif1_pandas_fastest_tel      median     221  min     210
tif1_pandas_fastest_loop     median     248  min     242
tif1_pandas_car_data_all     median     385  min     350
tif1_pandas_all_tel          median     275  min     256
tif1_polars_get_session      median     103  min      91
tif1_polars_laps_results     median     111  min      96
tif1_polars_fastest_tel      median     108  min      99
tif1_polars_fastest_loop     median     135  min     130
tif1_polars_car_data_all     median     276  min     248
tif1_polars_all_tel          median     165  min     161
[box] waited 0s ran 27s load 0.21 -> 0.95 exit 0
```

tif1 is below the plain-import floor when it opens a session, because it imports the library with fewer
garbage collections. Gaps that are left, against opening a session in the same process:

| step | pandas | polars |
| --- | --- | --- |
| laps and results | 7 | 8 |
| one fastest lap with telemetry | 15 | 5 |
| fastest lap of every driver | 42 | 32 |
| all telemetry | 69 | 62 |
| `car_data` of every driver | 179 | 173 |

Reading and decompressing all 20 rows costs about 49 ms (pandas) and 76 ms (polars, with the simple reader
of the script).

## The combined tree, 24 December 2026, 11:25 IST

16 changes with fixes, before FL1 and FL2. Same scripts, both trees interleaved, 8 rounds (`--other-src` is the control). The machine was slower than at 09:30; compare within this table only. These scripts never call `load()`: the gains of NM3, NM4, NM5 and NM10 need `load()`, repeats or an empty cache.

```
python                           median      19  min      17
floor_pandas_import              median     281  min     259
floor_polars_import              median     134  min     116
floor_pandas_all_rows            median     373  min     345
floor_polars_all_rows            median     248  min     231
tif1_pandas_get_session          median     220  min     210
tif1_pandas_get_session@other    median     232  min     211  first tree faster in 4 of 8
tif1_pandas_laps_results         median     252  min     223
tif1_pandas_laps_results@other   median     248  min     221  first tree faster in 3 of 8
tif1_pandas_fastest_tel          median     238  min     206
tif1_pandas_fastest_tel@other    median     247  min     237  first tree faster in 7 of 8
tif1_pandas_fastest_loop         median     273  min     259
tif1_pandas_fastest_loop@other   median     287  min     275  first tree faster in 7 of 8
tif1_pandas_car_data_all         median     425  min     394
tif1_pandas_car_data_all@other   median     459  min     373  first tree faster in 5 of 8
tif1_pandas_all_tel              median     313  min     294
tif1_pandas_all_tel@other        median     312  min     291  first tree faster in 4 of 8
tif1_polars_get_session          median     113  min     107
tif1_polars_get_session@other    median     113  min     104  first tree faster in 4 of 8
tif1_polars_laps_results         median     121  min     108
tif1_polars_laps_results@other   median     124  min     118  first tree faster in 5 of 8
tif1_polars_fastest_tel          median     122  min     118
tif1_polars_fastest_tel@other    median     125  min     120  first tree faster in 6 of 8
tif1_polars_fastest_loop         median     148  min     139
tif1_polars_fastest_loop@other   median     154  min     148  first tree faster in 6 of 8
tif1_polars_car_data_all         median     306  min     290
tif1_polars_car_data_all@other   median     300  min     296  first tree faster in 3 of 8
tif1_polars_all_tel              median     190  min     170
tif1_polars_all_tel@other        median     207  min     187  first tree faster in 7 of 8
```

## Scripts that call load(), 24 December 2026, 11:27 IST

Control against the combined tree (before FL1 and FL2), 8 interleaved pairs, `nemea_survey.py`. Files: `combined_pandas.json`, `combined_polars.json`. On polars the first `delta_time` now pays the pandas import (29 -> 169 ms) that `import tif1.utils` paid before; the wall of that script is still 619 -> 326.

```
== driver_loop [pandas] control -> candidate (pairs won of 8)
  wall                                     367.7 ->     293.4  8
  rss_mb                                   369.0 ->     135.0  8
== quali [pandas] control -> candidate (pairs won of 8)
  wall                                     323.7 ->     287.9  7
  rss_mb                                   119.0 ->     118.0  3
== utils [pandas] control -> candidate (pairs won of 8)
  wall                                     583.2 ->     247.0  8
  rss_mb                                   271.0 ->     120.0  8
== lap_tel_loop [pandas] control -> candidate (pairs won of 8)
  wall                                     290.5 ->     288.8  5
  rss_mb                                   134.0 ->     132.0  8
== driver_loop [polars] control -> candidate (pairs won of 8)
  wall                                     236.1 ->     174.9  8
  rss_mb                                   360.0 ->      87.0  8
== quali [polars] control -> candidate (pairs won of 8)
  wall                                     142.7 ->     138.8  5
  rss_mb                                    67.0 ->      67.0  0
== utils [polars] control -> candidate (pairs won of 8)
  wall                                     619.4 ->     325.6  8
  rss_mb                                   184.0 ->     153.0  8
== lap_tel_loop [polars] control -> candidate (pairs won of 8)
  wall                                     150.8 ->     147.6  4
  rss_mb                                    85.0 ->      85.0  0
```

## All 18 changes, 24 December 2026, 12:03 IST

18 changes and all fixes, before the two edits of 12:14 IST, 8 interleaved rounds, `--other-src` is the control (`702b260`).

```
python                           median      16  min      16
floor_pandas_import              median     253  min     234
floor_polars_import              median     123  min     116
floor_pandas_all_rows            median     329  min     292
floor_polars_all_rows            median     204  min     202
tif1_pandas_get_session          median     212  min     202
tif1_pandas_get_session@other    median     214  min     207  first tree faster in 4 of 8
tif1_pandas_laps_results         median     225  min     210
tif1_pandas_laps_results@other   median     224  min     214  first tree faster in 5 of 8
tif1_pandas_fastest_tel          median     216  min     210
tif1_pandas_fastest_tel@other    median     220  min     212  first tree faster in 6 of 8
tif1_pandas_fastest_loop         median     243  min     233
tif1_pandas_fastest_loop@other   median     261  min     237  first tree faster in 7 of 8
tif1_pandas_car_data_all         median     337  min     314
tif1_pandas_car_data_all@other   median     391  min     326  first tree faster in 6 of 8
tif1_pandas_all_tel              median     271  min     255
tif1_pandas_all_tel@other        median     271  min     250  first tree faster in 4 of 8
tif1_polars_get_session          median     103  min      95
tif1_polars_get_session@other    median     103  min      97  first tree faster in 5 of 8
tif1_polars_laps_results         median     112  min     101
tif1_polars_laps_results@other   median     111  min     107  first tree faster in 4 of 8
tif1_polars_fastest_tel          median     109  min     107
tif1_polars_fastest_tel@other    median     109  min     102  first tree faster in 3 of 8
tif1_polars_fastest_loop         median     136  min     132
tif1_polars_fastest_loop@other   median     141  min     129  first tree faster in 5 of 8
tif1_polars_car_data_all         median     194  min     174
tif1_polars_car_data_all@other   median     283  min     261  first tree faster in 8 of 8
tif1_polars_all_tel              median     158  min     150
tif1_polars_all_tel@other        median     173  min     158  first tree faster in 7 of 8
```
