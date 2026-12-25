"""Paros P5: prototypes behind the byte proposals for the columnar telemetry files.

    $PY tools/perf/paros_p5_v3proto.py --files $C/out/p5 --cache $R/cache/warm --modes dtda,v2enc,v3 [--out P5_proto.json]

Modes (2025 Bahrain race and qualifying, the ten-lap files of `paros_p5_encode.py`):

- `dtda`: is `DistanceToDriverAhead` structured? On consecutive car rows of a lap with the same driver
  ahead, `S = DistanceToDriverAhead + distance` grows by the other car's speed times the time step if the
  pipeline integrated the other car on the same clock. It prints how often `dS * 3.6 / dt` is a whole
  number of km/h, and how often `DistanceToDriverAhead` repeats or changes by the own `distance` step.
- `dtdaenc`: a prototype encoding of `DistanceToDriverAhead` at the car rows from the other car's whole
  speed (see :func:`dtdaenc_file`), with its size against the v2 buffers of that part.
- `v2enc`: an encoder-only change that every v2 decoder reads: the `dec` value encoding picks plain or delta
  integers by their compressed size (zstd 3 of the byte-shuffled buffer), not by "narrower or never
  decreasing". It re-encodes every lap from the cache with that rule (the tree's encoder, the rule patched
  in this process), decodes each file with `tif1_native.tel_decode_file`, with the column-by-column decoder
  on the native kernels and with the numpy twins, compares every lap bit for bit with the decode of the
  v2 file of today, and prints the sizes.
- `v3full`: whole v3 files rebuilt (`--variants 10,20`): the deltas, the `ahead` encoding of
  `DistanceToDriverAhead` at the car rows (rows chosen by a rule a decoder can evaluate, decoded row by
  row and compared bit for bit with the input), the spline masks XOR `x` (and `x` XOR the non-car rows).
- `v3`: the buffer transforms a v3 would add, as a prototype codec on the decoded v2 buffers: zigzag delta
  (order 1 or 2, chosen per buffer by size) of integer buffers and of the order keys of raw float64 buffers.
  Each buffer must round-trip bit for bit; it prints the size of the rebuilt files and the time of the
  prototype decode (unshuffle, unzigzag, cumulative sum, key to float, in numpy) against the v2 buffer
  decode of the same buffers.

Pitfalls: `v2enc` re-encodes both sessions (about 40 s on two processes); the decode times are numpy on
one thread, a Rust decoder would be faster (not built here).
"""

import argparse
import json
import math
import pickle
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

SESSIONS = ("Race", "Qualifying")


def _parts(blob: bytes) -> tuple[dict, memoryview]:
    from tif1.core_utils import columnar_telemetry as ct

    body = ct._decompress(blob)
    (header_len,) = ct._HEADER_SIZE.unpack_from(body, 0)
    header = json.loads(bytes(body[4 : 4 + header_len]))
    start = 4 + header_len
    start += -start % 8
    return header, body[start:]


# -- dtda ---------------------------------------------------------------------------


def dtda_file(blob: bytes) -> dict:
    from tif1.core_utils.columnar_telemetry import decode_driver_file

    counts = dict.fromkeys(
        (
            "pairs",
            "whole_1e6",
            "whole_1e3",
            "near_whole_kmh",
            "repeat",
            "own_step",
            "car_rows",
            "nan",
        ),
        0,
    )
    for tel in decode_driver_file(blob).values():
        need = (
            "time",
            "rpm",
            "speed",
            "throttle",
            "distance",
            "DistanceToDriverAhead",
            "DriverAhead",
        )
        if any(k not in tel for k in need):
            continue
        t = np.asarray(tel["time"], dtype=float)
        dist = np.asarray(tel["distance"], dtype=float)
        dtda = np.asarray(tel["DistanceToDriverAhead"], dtype=float)
        codes = np.asarray(tel["DriverAhead"].codes)
        car = np.ones(t.size, dtype=bool)
        for k in ("rpm", "speed", "throttle"):
            v = np.asarray(tel[k], dtype=float)
            car &= np.isfinite(v) & (v == np.trunc(v))
        rows = np.flatnonzero(car)
        counts["car_rows"] += rows.size
        counts["nan"] += int(np.count_nonzero(~np.isfinite(dtda[rows])))
        if rows.size < 2:
            continue
        p, i = rows[:-1], rows[1:]
        ok = (codes[p] == codes[i]) & (codes[i] >= 0) & np.isfinite(dtda[p]) & np.isfinite(dtda[i])
        ok &= t[i] > t[p]
        p, i = p[ok], i[ok]
        s = dtda + dist
        v = (s[i] - s[p]) * 3.6 / (t[i] - t[p])
        frac = np.abs(v - np.rint(v))
        counts["pairs"] += i.size
        counts["whole_1e6"] += int(np.count_nonzero(frac < 1e-6))
        counts["whole_1e3"] += int(np.count_nonzero(frac < 1e-3))
        counts["near_whole_kmh"] += int(np.count_nonzero(frac < 0.05))
        counts["repeat"] += int(np.count_nonzero(dtda[i] == dtda[p]))
        counts["own_step"] += int(
            np.count_nonzero(np.abs((dtda[i] - dtda[p]) + (dist[i] - dist[p])) < 1e-9)
        )
    return counts


def _ulp_zigzag(actual: np.ndarray, predicted: np.ndarray) -> np.ndarray:
    a = actual.view(np.int64)
    b = predicted.view(np.int64)
    a = a ^ ((a >> 63) & _MAG)
    b = b ^ ((b >> 63) & _MAG)
    d = a - b
    return ((d << 1) ^ (d >> 63)).view(np.uint64)


def _narrow_u(values: np.ndarray) -> np.ndarray:
    hi = int(values.max()) if values.size else 0
    for dtype in (np.uint8, np.uint16, np.uint32, np.uint64):
        if hi <= np.iinfo(dtype).max:
            return values.astype(dtype)
    return values


def dtdaenc_file(blob: bytes) -> dict:
    """Prototype `DistanceToDriverAhead` at the car rows from the other car's whole speed.

    Per lap, on a car row `i` whose previous car row `p` has the same driver ahead and finite values:
    `v = rint((S[i] - S[p]) * 3.6 / dt)` with `S = DistanceToDriverAhead + distance` (stored as small
    integers, zigzag delta), and the prediction `A`: `((d[p] + D[p]) + v / 3.6 * dt) - D[i]` (from the
    decoded previous value) or `B`: the same from a chained `S` that starts at each run's first row.
    The other car rows keep raw float64 (ULP delta coded). Sizes are zstd 19 of the shuffled buffers.
    """
    import paros_p5_bytes as pb

    from tif1.core_utils import columnar_telemetry as ct
    from tif1.core_utils.columnar_telemetry import decode_driver_file

    header, buffers = _parts(blob)
    today = 0
    for label, descriptor, _node in pb.buffers_of(header):
        if label.startswith("DistanceToDriverAhead:") and "/anchor" in label:
            today += len(_zstd(pb.shuffle(ct._buffer(descriptor, buffers))))
    ints, res_a, res_b, rest = [], [], [], []
    zero_a = zero_b = predicted = 0
    for tel in decode_driver_file(blob).values():
        t = np.asarray(tel["time"], dtype=float)
        dist = np.asarray(tel["distance"], dtype=float)
        dtda = np.asarray(tel["DistanceToDriverAhead"], dtype=float)
        codes = np.asarray(tel["DriverAhead"].codes)
        car = np.ones(t.size, dtype=bool)
        for k in ("rpm", "speed", "throttle"):
            v = np.asarray(tel[k], dtype=float)
            car &= np.isfinite(v) & (v == np.trunc(v))
        rows = np.flatnonzero(car)
        if rows.size == 0:
            continue
        p, i = rows[:-1], rows[1:]
        ok = (codes[p] == codes[i]) & (codes[i] >= 0) & np.isfinite(dtda[p]) & np.isfinite(dtda[i])
        ok &= (t[i] > t[p]) & np.isfinite(dist[p]) & np.isfinite(dist[i])
        s_all = dtda + dist
        dt = t[i] - t[p]
        with np.errstate(invalid="ignore", divide="ignore"):
            v = np.rint((s_all[i] - s_all[p]) * 3.6 / dt)
        ok &= np.isfinite(v) & (np.abs(v) < 2**15)
        first_flags = np.ones(rows.size, dtype=bool)
        first_flags[1:] = ~ok
        rest.append(dtda[rows[first_flags]])
        pi, ii, vv, dd = p[ok], i[ok], v[ok], dt[ok]
        pred_a = ((dtda[pi] + dist[pi]) + vv / 3.6 * dd) - dist[ii]
        # B: chain S along each run of predicted rows
        chain = s_all.copy()
        for k in np.flatnonzero(ok).tolist():
            chain[i[k]] = chain[p[k]] + v[k] / 3.6 * dt[k]
        pred_b = chain[ii] - dist[ii]
        pred_a = np.where(np.isnan(pred_a), 0.0, pred_a)
        pred_b = np.where(np.isnan(pred_b), 0.0, pred_b)
        ra = _ulp_zigzag(dtda[ii], pred_a)
        rb = _ulp_zigzag(dtda[ii], pred_b)
        zero_a += int(np.count_nonzero(ra == 0))
        zero_b += int(np.count_nonzero(rb == 0))
        predicted += int(ii.size)
        ints.append(vv.astype(np.int64))
        res_a.append(ra)
        res_b.append(rb)
    cat = lambda parts, dtype: np.concatenate(parts) if parts else np.zeros(0, dtype)  # noqa: E731
    v_all = cat(ints, np.int64)
    narrow = pb.narrow(v_all) if v_all.size else v_all.astype(np.int16)
    size_v = len(_zstd(v3_encode(narrow, 1))) if v_all.size >= 2 else 0
    rest_all = cat(rest, np.float64)
    size_rest = (
        len(_zstd(v3_encode(rest_all, 1))) if rest_all.size >= 2 else len(_zstd(rest_all.tobytes()))
    )
    ra_all, rb_all = cat(res_a, np.uint64), cat(res_b, np.uint64)
    size_a = len(_zstd(_shuffle(_narrow_u(ra_all))))
    size_b = len(_zstd(_shuffle(_narrow_u(rb_all))))
    return {
        "today": today,
        "v": size_v,
        "rest": size_rest,
        "res_a": size_a,
        "res_b": size_b,
        "predicted": predicted,
        "zero_a": zero_a,
        "zero_b": zero_b,
        "rest_n": int(rest_all.size),
        "small_a": int(np.count_nonzero(ra_all < 1024)),
        "small_b": int(np.count_nonzero(rb_all < 1024)),
    }


# -- v2enc --------------------------------------------------------------------------


def _patch_dec_rule() -> None:
    """The `dec` value encoding takes plain or delta integers by compressed size."""
    from tif1.core_utils import columnar_telemetry as ct

    original = ct._encode_float

    def encode_float(values, body):
        k = ct._decimal_scale(values)
        if k is None:
            return original(values, body)
        ints = np.round(values * 10.0**k).astype(np.int64)
        deltas = np.diff(ints, prepend=np.int64(0))
        plain, delta = ct._narrow(ints), ct._narrow(deltas)
        size_plain = len(ct._zstd_compress_level(ct._shuffle(plain), 3))
        size_delta = len(ct._zstd_compress_level(ct._shuffle(delta), 3))
        use_delta = size_delta < size_plain
        return {
            "enc": "dec",
            "k": k,
            "delta": use_delta,
            "buf": body.add(delta if use_delta else plain),
        }

    ct._encode_float = encode_float


def _same(a, b) -> bool:
    from tif1.core_utils.json_utils import DictionaryChannel

    if a.keys() != b.keys() or list(a) != list(b):
        return False
    for key in a:
        x, y = a[key], b[key]
        if isinstance(x, DictionaryChannel):
            if not (
                isinstance(y, DictionaryChannel)
                and np.array_equal(np.asarray(x.codes), np.asarray(y.codes))
                and np.asarray(x.codes).dtype == np.asarray(y.codes).dtype
                and list(x.categories) == list(y.categories)
            ):
                return False
        elif isinstance(x, np.ndarray):
            if not (
                isinstance(y, np.ndarray)
                and x.dtype == y.dtype
                and x.shape == y.shape
                and np.array_equal(x.view(np.uint8), y.view(np.uint8))
            ):
                return False
        elif x != y or type(x) is not type(y):
            return False
    return True


def v2enc_driver(job: tuple[str, str, str, dict[str, bytes]]) -> dict:
    """Worker: re-encode one driver with the patched rule and check three decoders."""
    import paros_p5_encode as enc

    from tif1.core_utils import columnar_telemetry as ct
    from tif1.core_utils import json_utils

    cache, session, driver, today = job
    enc.SESSIONS = (session,)
    _patch_dec_rule()
    laps = enc._decoded(enc._driver_laps(cache, session, driver))
    groups: dict[int, dict] = {}
    for lap, tel in laps.items():
        groups.setdefault((lap - 1) // 10 * 10 + 1, {})[lap] = tel
    out = {"bytes_v2": 0, "bytes_new": 0, "laps": 0, "bad": [], "files": 0, "changed_columns": 0}
    native_file = json_utils.NATIVE_TEL_DECODE_FILE
    kernels = {
        name: getattr(json_utils, name)
        for name in dir(json_utils)
        if name.startswith("NATIVE_TEL_") and name != "NATIVE_TEL_DECODE_FILE"
    }
    for first, group in sorted(groups.items()):
        new = ct.encode_driver_file(group, level=19)
        old = today[f"{driver}/{first}"]
        out["files"] += 1
        out["bytes_v2"] += len(old)
        out["bytes_new"] += len(new)
        header_old, _ = _parts(old)
        header_new, _ = _parts(new)
        out["changed_columns"] += sum(
            a.get("delta") != b.get("delta")
            for a, b in zip(header_old["columns"], header_new["columns"], strict=True)
        )
        reference = ct.decode_driver_file(old)
        results = {"tel_decode_file": ct.decode_driver_file(new)}
        json_utils.NATIVE_TEL_DECODE_FILE = None
        results["columns_native"] = ct.decode_driver_file(new)
        for name in kernels:
            setattr(json_utils, name, None)
        results["columns_numpy"] = ct.decode_driver_file(new)
        json_utils.NATIVE_TEL_DECODE_FILE = native_file
        for name, kernel in kernels.items():
            setattr(json_utils, name, kernel)
        if native_file is None:
            out["bad"].append("no tel_decode_file")
        for name, decoded in results.items():
            if decoded.keys() != reference.keys():
                out["bad"].append(f"{driver}/{first} {name}: laps differ")
                continue
            for lap in reference:
                if not _same(reference[lap], decoded[lap]):
                    out["bad"].append(f"{driver}/{first} lap {lap} {name}")
        out["laps"] += len(reference)
    return out


# -- v3 -----------------------------------------------------------------------------


def _unshuffle(data: bytes, dtype: np.dtype, count: int) -> np.ndarray:
    width = dtype.itemsize
    planes = np.frombuffer(data, dtype=np.uint8, count=count * width)
    if width == 1:
        return planes.view(dtype).copy()
    return planes.reshape(width, count).T.copy().view(dtype).reshape(count)


def _shuffle(arr: np.ndarray) -> bytes:
    width = arr.dtype.itemsize
    raw = np.ascontiguousarray(arr).view(np.uint8)
    if width == 1 or arr.size == 0:
        return raw.tobytes()
    return raw.reshape(-1, width).T.tobytes()


_MAG = np.int64(0x7FFF_FFFF_FFFF_FFFF)


def v3_encode(arr: np.ndarray, order: int) -> bytes:
    """Zigzag delta of `order` of an integer array, or of the order keys of a float64 array."""
    if arr.dtype.kind == "f":
        bits = arr.view(np.int64)
        arr = bits ^ ((bits >> 63) & _MAG)
    width = arr.dtype.itemsize
    unsigned, signed = np.dtype(f"u{width}"), np.dtype(f"i{width}")
    out = np.ascontiguousarray(arr).view(unsigned)
    for _ in range(order):
        out = np.diff(out, prepend=unsigned.type(0))
    s = out.view(signed)
    return _shuffle(((s << 1) ^ (s >> (8 * width - 1))).view(unsigned))


def v3_decode(data: bytes, dtype: np.dtype, count: int, order: int) -> np.ndarray:
    """Inverse of :func:`v3_encode` (the prototype decoder)."""
    width = dtype.itemsize
    unsigned, signed = np.dtype(f"u{width}"), np.dtype(f"i{width}")
    coded = _unshuffle(data, unsigned, count)
    values = (
        (coded >> unsigned.type(1)).view(signed) ^ -(coded & unsigned.type(1)).view(signed)
    ).view(unsigned)
    for _ in range(order):
        values = np.cumsum(values, dtype=unsigned)
    if dtype.kind == "f":
        keys = values.view(np.int64)
        return (keys ^ ((keys >> 63) & _MAG)).view(np.float64)
    return values.view(dtype)


def _zstd(data: bytes, level: int = 19) -> bytes:
    import zstandard

    return zstandard.ZstdCompressor(level=level).compress(data)


def v3_file(item: tuple[str, bytes]) -> dict:
    """Worker: rebuild one file with the v3 transforms; round trip and decode time."""
    import paros_p5_bytes as pb

    from tif1.core_utils import columnar_telemetry as ct

    name, blob = item
    header, buffers = _parts(blob)
    raw = bytes(ct._decompress(blob))
    start = len(raw) - len(buffers)
    v2_parts, v3_parts, plan = [], [], []
    for label, descriptor, node in pb.buffers_of(header):
        arr = ct._buffer(descriptor, buffers)
        stored = pb.shuffle(arr)
        best = (len(_zstd(stored, 3)), 0, stored)
        values = arr
        transformable = label != "anchors" and not label.endswith("/mask") and label != "dates"
        transformable &= arr.size >= 4 and not label.endswith(("/res", "/spl", "/div"))
        transformable &= arr.dtype.kind in "iuf"
        if transformable:
            values = arr
            if node is not None and node.get("enc") == "dec" and node.get("delta"):
                # the v2 buffer holds deltas already: v3 codes the plain integers
                values = pb.narrow(np.cumsum(arr.astype(np.int64)))
            for order in (1, 2):
                data = v3_encode(values, order)
                back = v3_decode(data, values.dtype, values.size, order)
                assert np.array_equal(
                    back.view(np.uint8), np.ascontiguousarray(values).view(np.uint8)
                ), label
                size = len(_zstd(data, 3))
                if size < best[0]:
                    best = (size, order, data)
        v2_parts.append(stored)
        v3_parts.append(best[2])
        dtype = values.dtype if best[1] else arr.dtype
        plan.append((best[1], dtype, arr.size, stored, best[2], label, arr.dtype))
    head = raw[:start]
    rebuilt_v2 = head + b"".join(p + b"\0" * (-len(p) % 8) for p in v2_parts)
    rebuilt_v3 = head + b"".join(p + b"\0" * (-len(p) % 8) for p in v3_parts)
    loops = 20
    t0 = time.perf_counter()
    for _ in range(loops):
        for _order, _dtype, count, stored, _data, _label, stored_dtype in plan:
            _unshuffle(stored, stored_dtype, count)
    t1 = time.perf_counter()
    for _ in range(loops):
        for order, dtype, count, stored, data, _label, stored_dtype in plan:
            if order:
                v3_decode(data, dtype, count, order)
            else:
                _unshuffle(stored, stored_dtype, count)
    t2 = time.perf_counter()
    return {
        "name": name,
        "file": len(blob),
        "v2": len(_zstd(rebuilt_v2)),
        "v3": len(_zstd(rebuilt_v3)),
        "v2_buffers_s": (t1 - t0) / loops,
        "v3_buffers_s": (t2 - t1) / loops,
        "transformed": [(p[5], p[0]) for p in plan if p[0]],
    }


def _ahead_rows(t, dist, codes, anchors_mask, sizes):
    """Car-row pairs `(p, i)` the `ahead` encoding predicts, by a rule a decoder can evaluate.

    Consecutive car rows of one lap, the same driver ahead (code >= 0), `t[i] > t[p]`, finite distances.
    Whether the decoded `d[p]` is finite is checked in the decode loop itself (the encoder does the same).
    """
    ends = np.cumsum(sizes)
    lap_of = np.repeat(np.arange(sizes.size), sizes)
    rows = np.flatnonzero(anchors_mask)
    p, i = rows[:-1], rows[1:]
    ok = lap_of[p] == lap_of[i]
    ok &= (codes[p] == codes[i]) & (codes[i] >= 0) & (t[i] > t[p])
    ok &= np.isfinite(dist[p]) & np.isfinite(dist[i])
    del ends
    return p[ok], i[ok]


def _ahead_codes(channel) -> np.ndarray:
    """`DriverAhead` codes with the upstream `"None"` category as -1 (no car ahead).

    Tried at 10:04 and not used: it made the qualifying files larger (3.342 -> 3.385 MB) and the race the
    same (8.024 -> 8.023 MB): the rows of the `"None"` category are predictable too.
    """
    codes = np.asarray(channel.codes).astype(np.int64)
    categories = list(channel.categories)
    if "None" in categories:
        codes = np.where(codes == categories.index("None"), -1, codes)
    return codes


def ahead_encode(d, t, dist, pairs):
    """`v` (int64) and the zigzag ULP residuals of `d` at the predicted rows, in row order."""
    p, i = pairs
    usable = np.isfinite(d[p])
    dt = t[i] - t[p]
    with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
        v = np.rint(((d[i] + dist[i]) - (d[p] + dist[p])) * 3.6 / dt)
    v = np.where(usable & np.isfinite(v) & (np.abs(v) < 2**31), v, 0.0)
    with np.errstate(invalid="ignore", over="ignore"):
        pred = ((d[p] + dist[p]) + v / 3.6 * dt) - dist[i]
    pred = np.where(np.isnan(pred), 0.0, pred)
    return v.astype(np.int64), _ulp_zigzag(d[i], pred)


def ahead_decode(out, t, dist, pairs, v, zigzag):
    """Fill `out[i]` row by row (each row reads the decoded `out[p]`); Python floats are doubles."""
    import struct

    pack_d, unpack_q = struct.Struct("<d").pack, struct.Struct("<q").unpack
    pack_q, unpack_d = struct.Struct("<q").pack, struct.Struct("<d").unpack
    mag = 0x7FFF_FFFF_FFFF_FFFF
    p_list, i_list = pairs[0].tolist(), pairs[1].tolist()
    t_l, dist_l, v_l, z_l = t.tolist(), dist.tolist(), v.tolist(), zigzag.tolist()
    for k, (pp, ii) in enumerate(zip(p_list, i_list, strict=True)):
        dp = float(out[pp])
        vk = 0.0 if math.isnan(dp) else float(v_l[k])  # a NaN previous value: v was stored as 0
        pred = ((dp + dist_l[pp]) + vk / 3.6 * (t_l[ii] - t_l[pp])) - dist_l[ii]
        if math.isnan(pred):
            pred = 0.0
        zz = z_l[k]
        if zz:
            diff = (zz >> 1) ^ -(zz & 1)
            (bits,) = unpack_q(pack_d(pred))
            key = bits ^ mag if bits < 0 else bits
            key = (key + diff + 2**63) % 2**64 - 2**63
            bits = key ^ mag if key < 0 else key
            pred = unpack_d(pack_q(bits))[0]
        out[ii] = pred


def v3full_file(item: tuple[str, bytes]) -> dict:
    """Worker: a whole v3 file rebuilt (deltas, `ahead`, mask XOR); `ahead` decoded and compared."""
    import paros_p5_bytes as pb

    from tif1.core_utils import columnar_telemetry as ct
    from tif1.core_utils.columnar_telemetry import decode_driver_file

    name, blob = item
    header, buffers = _parts(blob)
    raw = bytes(ct._decompress(blob))
    start = len(raw) - len(buffers)
    laps = decode_driver_file(blob)
    order = sorted(laps)
    sizes = np.array([laps[n]["time"].size for n in order], dtype=np.int64)
    cat = lambda key: np.concatenate([np.asarray(laps[n][key], dtype=float) for n in order])  # noqa: E731
    t, dist, d = cat("time"), cat("distance"), cat("DistanceToDriverAhead")
    codes = np.concatenate([np.asarray(laps[n]["DriverAhead"].codes) for n in order])
    anchors = np.unpackbits(ct._buffer(header["anchors"], buffers), count=int(sizes.sum())).view(
        bool
    )
    pairs = _ahead_rows(t, dist, codes, anchors, sizes)
    v, zigzag = ahead_encode(d, t, dist, pairs)
    predicted = np.zeros(d.size, dtype=bool)
    predicted[pairs[1]] = True
    rest_rows = anchors & ~predicted
    # decode check: start from the unpredicted car rows, fill the predicted ones in row order
    out = np.full(d.size, np.nan)
    out[rest_rows] = d[rest_rows]
    t0 = time.perf_counter()
    ahead_decode(out, t, dist, pairs, v, zigzag)
    decode_s = time.perf_counter() - t0
    exact = bool(np.array_equal(out[anchors].view(np.int64), d[anchors].view(np.int64)))
    masks: dict[str, np.ndarray] = {}
    parts_v2, parts_v3 = [], []
    for label, descriptor, node in pb.buffers_of(header):
        arr = ct._buffer(descriptor, buffers)
        stored = pb.shuffle(arr)
        parts_v2.append(stored)
        if label == "anchors" or label.endswith("/mask"):
            masks[label] = arr
        if label.startswith("DistanceToDriverAhead:") and "/anchor" in label:
            continue  # replaced by the ahead buffers below
        best = stored
        if label.endswith("spline/mask"):
            other = np.packbits(~anchors) if label.startswith("x:") else masks.get("x:spline/mask")
            if other is not None and other.size == arr.size:
                xored = (arr ^ other).tobytes()
                if len(_zstd(xored, 3)) < len(_zstd(stored, 3)):
                    best = xored
        elif (
            label not in ("anchors", "dates")
            and not label.endswith(("/res", "/spl", "/div"))
            and arr.size >= 4
            and arr.dtype.kind in "iuf"
        ):
            values = arr
            if node is not None and node.get("enc") == "dec" and node.get("delta"):
                values = pb.narrow(np.cumsum(arr.astype(np.int64)))
            size = len(_zstd(stored, 3))
            for k in (1, 2):
                data = v3_encode(values, k)
                if len(_zstd(data, 3)) < size:
                    best, size = data, len(_zstd(data, 3))
        parts_v3.append(best)
    if v.size >= 2:
        parts_v3.append(v3_encode(pb.narrow(v), 1))
    rest_values = d[rest_rows]
    parts_v3.append(v3_encode(rest_values, 1) if rest_values.size >= 2 else rest_values.tobytes())
    parts_v3.append(_shuffle(_narrow_u(zigzag)))
    head = raw[:start]
    join = lambda parts: head + b"".join(x + b"\0" * (-len(x) % 8) for x in parts)  # noqa: E731
    return {
        "name": name,
        "file": len(blob),
        "v2": len(_zstd(join(parts_v2))),
        "v3": len(_zstd(join(parts_v3))),
        "exact": exact,
        "predicted": int(pairs[1].size),
        "car_rows": int(anchors.sum()),
        "decode_s": decode_s,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", required=True)
    parser.add_argument("--cache")
    parser.add_argument("--modes", default="dtda,v2enc,v3")
    parser.add_argument("--procs", type=int, default=2)
    parser.add_argument("--out")
    parser.add_argument("--variants", default="10", help="v3full: laps-per-file variants")
    args = parser.parse_args()
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parent))
    summary: dict = {}
    for session in SESSIONS:
        files = pickle.loads((Path(args.files) / f"files_{session}.pkl").read_bytes())["10"]
        items = sorted(files.items())
        mine: dict = {}
        with ProcessPoolExecutor(args.procs) as pool:
            if "dtda" in args.modes:
                total: dict[str, int] = {}
                for counts in pool.map(dtda_file, [blob for _n, blob in items]):
                    for k, v in counts.items():
                        total[k] = total.get(k, 0) + v
                mine["dtda"] = total
                pairs = max(total["pairs"], 1)
                print(
                    f"{session} DistanceToDriverAhead: {total['car_rows']} car rows ({total['nan']} NaN), "
                    f"{total['pairs']} pairs of car rows with the same driver ahead; dS*3.6/dt whole within 1e-6: "
                    f"{100 * total['whole_1e6'] / pairs:.1f}%, within 1e-3: {100 * total['whole_1e3'] / pairs:.1f}%, "
                    f"within 0.05 km/h: {100 * total['near_whole_kmh'] / pairs:.1f}%; repeats: "
                    f"{100 * total['repeat'] / pairs:.1f}%; changes by minus the own step: "
                    f"{100 * total['own_step'] / pairs:.1f}%",
                    flush=True,
                )
            if "dtdaenc" in args.modes:
                total = {}
                for counts in pool.map(dtdaenc_file, [blob for _n, blob in items]):
                    for k, v in counts.items():
                        total[k] = total.get(k, 0) + v
                mine["dtdaenc"] = total
                n = max(total["predicted"], 1)
                for arm in ("a", "b"):
                    new = total["v"] + total["rest"] + total[f"res_{arm}"]
                    print(
                        f"{session} DistanceToDriverAhead at the car rows, prediction {arm.upper()}: today "
                        f"{total['today'] / 1e3:.1f} KB -> {new / 1e3:.1f} KB ({100 * (new / total['today'] - 1):+.1f}%; "
                        f"speeds {total['v'] / 1e3:.1f}, unpredicted rows {total['rest'] / 1e3:.1f} "
                        f"({total['rest_n']}), residuals {total[f'res_{arm}'] / 1e3:.1f}); predicted rows {n}, "
                        f"exact {100 * total[f'zero_{arm}'] / n:.1f}%, under 512 ULP {100 * total[f'small_{arm}'] / n:.1f}%",
                        flush=True,
                    )
            if "v2enc" in args.modes:
                import paros_p5_encode as enc

                drivers = sorted({name.split("/")[0] for name, _b in items})
                jobs = [
                    (args.cache, session, d, {n: b for n, b in items if n.split("/")[0] == d})
                    for d in drivers
                ]
                results = list(pool.map(v2enc_driver, jobs))
                old = sum(r["bytes_v2"] for r in results)
                new = sum(r["bytes_new"] for r in results)
                bad = [b for r in results for b in r["bad"]]
                mine["v2enc"] = {
                    "bytes_v2": old,
                    "bytes_new": new,
                    "laps": sum(r["laps"] for r in results),
                    "files": sum(r["files"] for r in results),
                    "changed_columns": sum(r["changed_columns"] for r in results),
                    "bad": bad[:20],
                    "bad_count": len(bad),
                }
                print(
                    f"{session} v2 encoder with the dec rule by size: {old / 1e6:.3f} -> {new / 1e6:.3f} MB "
                    f"({100 * (new / old - 1):+.2f}%), {mine['v2enc']['changed_columns']} columns changed, "
                    f"{mine['v2enc']['laps']} laps x 3 decoders, differences: {len(bad)} {bad[:3]}",
                    flush=True,
                )
                del enc
            if "v3" in args.modes:
                results = list(pool.map(v3_file, items))
                v2 = sum(r["v2"] for r in results)
                v3 = sum(r["v3"] for r in results)
                t2 = sum(r["v2_buffers_s"] for r in results)
                t3 = sum(r["v3_buffers_s"] for r in results)
                labels: dict[str, int] = {}
                for r in results:
                    for label, order in r["transformed"]:
                        key = f"{label} d{order}"
                        labels[key] = labels.get(key, 0) + 1
                mine["v3"] = {
                    "v2": v2,
                    "v3": v3,
                    "v2_buffers_s": t2,
                    "v3_buffers_s": t3,
                    "labels": labels,
                }
                print(
                    f"{session} v3 buffer transforms: rebuilt {v2 / 1e6:.3f} -> {v3 / 1e6:.3f} MB "
                    f"({100 * (v3 / v2 - 1):+.2f}%); buffer decode of all files, numpy one thread: v2 "
                    f"{1000 * t2:.1f} ms, v3 {1000 * t3:.1f} ms (+{1000 * (t3 - t2):.1f} ms, "
                    f"{1000 * (t3 - t2) / len(results):.3f} ms per file)",
                    flush=True,
                )
                top = sorted(labels.items(), key=lambda kv: -kv[1])[:14]
                print("  transformed: " + ", ".join(f"{k} {v}" for k, v in top))
            if "v3full" in args.modes:
                every = pickle.loads((Path(args.files) / f"files_{session}.pkl").read_bytes())
                for variant in args.variants.split(","):
                    results = list(pool.map(v3full_file, sorted(every[variant].items())))
                    old = sum(r["file"] for r in results)
                    v2 = sum(r["v2"] for r in results)
                    v3 = sum(r["v3"] for r in results)
                    bad = [r["name"] for r in results if not r["exact"]]
                    mine[f"v3full_{variant}"] = {
                        "files": old,
                        "v2_rebuilt": v2,
                        "v3": v3,
                        "inexact": bad,
                        "predicted": sum(r["predicted"] for r in results),
                        "car_rows": sum(r["car_rows"] for r in results),
                        "ahead_decode_python_s": sum(r["decode_s"] for r in results),
                    }
                    print(
                        f"{session} v3 whole files, {variant} laps per file: today {old / 1e6:.3f} MB, rebuilt v2 "
                        f"{v2 / 1e6:.3f}, v3 {v3 / 1e6:.3f} MB ({100 * (v3 / v2 - 1):+.2f}% against rebuilt v2); "
                        f"ahead rows {mine[f'v3full_{variant}']['predicted']} of "
                        f"{mine[f'v3full_{variant}']['car_rows']} car rows, decoded bit for bit: "
                        f"{len(results) - len(bad)}/{len(results)} files",
                        flush=True,
                    )
        summary[session] = mine
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
