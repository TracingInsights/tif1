"""Paros P5: which buffers hold the bytes of a `tel.v2` file, and what cheap changes would shrink them.

    $PY tools/perf/paros_p5_bytes.py --files $C/out/p5 [--variant 10] [--procs 2] [--out P5_bytes.json]

Reads the files that `paros_p5_encode.py` wrote (2025 Bahrain race and qualifying) and prints, per session:

1. the share of every buffer of the format (`channel:encoding/part`), compressed alone with zstd 19;
2. for every buffer the smallest of a few transforms that a decoder undoes with one cumulative sum, one
   scatter or one bit unpack: a wrapping delta or delta of deltas (zigzag) of integer buffers, the plain or
   delta choice that `dec` already has in v2, sparse and 4-bit residuals, run lengths of the bit masks,
   XOR and ULP deltas of raw float64;
3. the size of whole files rebuilt with the best transforms, in one zstd frame as the format has it:
   `v2` (as stored), `v2enc` (only choices a v2 decoder reads), `v3int` (plus integer deltas), `v3` (plus
   ULP deltas of raw float64: the proposal), `v3all` (plus everything else that was tried);
4. zstd levels and xz on the unchanged body, with the time to decompress;
5. the cost of the JSON header;
6. where the spline residuals of `x`, `y`, `z` and `distance` sit in a lap: the first and last `EDGE`
   predicted rows of each lap against the rows between.

Nothing here is a format: every transform is checked to round-trip, and sizes come from real zstd frames,
but no decoder reads the rebuilt bodies. Pitfall: about 40,000 small zstd 19 frames, one to two minutes.
"""

import argparse
import json
import lzma
import pickle
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

LEVELS = (3, 9, 15, 19, 22)
EDGE = 20
_ZSTD: dict = {}


def zstd(data: bytes, level: int = 19) -> bytes:
    import zstandard

    if level not in _ZSTD:
        _ZSTD[level] = zstandard.ZstdCompressor(level=level)
    return _ZSTD[level].compress(data)


def shuffle(arr: np.ndarray) -> bytes:
    width = arr.dtype.itemsize
    raw = np.ascontiguousarray(arr).view(np.uint8)
    if width == 1 or arr.size == 0:
        return raw.tobytes()
    return raw.reshape(-1, width).T.tobytes()


def narrow(values: np.ndarray) -> np.ndarray:
    lo, hi = int(values.min()), int(values.max())
    for dtype in (np.int8, np.int16, np.int32):
        info = np.iinfo(dtype)
        if info.min <= lo and hi <= info.max:
            return values.astype(dtype)
    return values.astype(np.int64)


def zigzag_delta(values: np.ndarray, order: int) -> np.ndarray:
    """Wrapping delta (`order` times) in the width of `values`, zigzag coded; checked to invert."""
    width = values.dtype.itemsize
    unsigned, signed = np.dtype(f"u{width}"), np.dtype(f"i{width}")
    out = np.ascontiguousarray(values).view(unsigned)
    for _ in range(order):
        out = np.diff(out, prepend=unsigned.type(0))
    s = out.view(signed)
    coded = ((s << 1) ^ (s >> (8 * width - 1))).view(unsigned)
    back = ((coded >> 1).view(signed) ^ -(coded & 1).view(signed)).view(unsigned)
    for _ in range(order):
        back = np.cumsum(back, dtype=unsigned)
    assert np.array_equal(back, np.ascontiguousarray(values).view(unsigned))
    return coded


def buffers_of(header: dict) -> list[tuple[str, list, dict | None]]:
    """(label, `[dtype, offset, count]`, the descriptor that owns it) of every buffer of a file."""
    found: list[tuple[str, list, dict | None]] = [
        (name, header[name], None) for name in ("anchors", "dates") if header.get(name) is not None
    ]

    def walk(label: str, node: dict) -> None:
        for part, value in node.items():
            if isinstance(value, dict) and "enc" in value:
                walk(f"{label}/{part}:{value['enc']}", value)
            elif (
                isinstance(value, list)
                and len(value) == 3
                and isinstance(value[0], str)
                and isinstance(value[1], int)
                and isinstance(value[2], int)
            ):
                found.append((f"{label}/{part}", value, node))

    for column in header["columns"]:
        walk(f"{column['key']}:{column['enc']}", column)
    return found


def candidates(
    label: str, arr: np.ndarray, node: dict | None, masks: dict[str, np.ndarray]
) -> dict[str, bytes]:
    """Transform name -> the bytes that would be stored. `stored` is what v2 has."""
    out = {"stored": shuffle(arr)}
    if arr.size < 4:
        return out
    kind, width = arr.dtype.kind, arr.dtype.itemsize
    part = label.rsplit("/", 1)[-1]
    if label == "dates":
        return out
    if part in ("mask",) or label == "anchors":
        bits = np.unpackbits(arr)
        edges = np.flatnonzero(np.diff(bits)) + 1
        runs = np.diff(np.concatenate([[0], edges, [bits.size]]))
        runs = runs.astype(np.uint8 if runs.max() < 256 else np.uint16)
        assert np.array_equal(
            np.repeat((np.arange(runs.size) + int(bits[0])) % 2, runs.astype(np.int64)), bits
        )
        out["v3x:runs"] = bytes([int(bits[0])]) + shuffle(runs)
        other = masks.get("x:spline/mask" if label != "x:spline/mask" else "anchors")
        if label != "anchors" and other is not None and other.size == arr.size:
            # y and z against x, x against the complement of the car rows
            out["v3x:xor"] = (arr ^ (other if label != "x:spline/mask" else ~other)).tobytes()
        return out
    if part in ("res", "spl"):
        nonzero = arr != 0
        out["v3x:sparse"] = np.packbits(nonzero).tobytes() + shuffle(arr[nonzero])
        if width == 1 and int(arr.max()) < 16:
            padded = np.concatenate([arr, np.zeros(arr.size % 2, dtype=arr.dtype)])
            out["v3x:nibble"] = (padded[0::2] | (padded[1::2] << 4)).tobytes()
        return out
    if kind == "f":
        bits = arr.view(np.uint64)
        out["v3x:plain"] = arr.tobytes()
        out["v3x:xor"] = shuffle(bits ^ np.concatenate([[np.uint64(0)], bits[:-1]]))
        signed = arr.view(np.int64)
        ordered = signed ^ ((signed >> 63) & np.int64(0x7FFF_FFFF_FFFF_FFFF))
        out["v3f:ulpdelta"] = shuffle(zigzag_delta(ordered, 1))
        out["v3x:ulpdelta2"] = shuffle(zigzag_delta(ordered, 2))
        return out
    if kind not in "iu":
        return out
    values = arr
    if node is not None and node.get("enc") == "dec":
        ints = arr.astype(np.int64)
        if node.get("delta"):
            ints = np.cumsum(ints)
        values = narrow(ints)
        out["v2:plain"] = shuffle(values)
        out["v2:delta"] = shuffle(narrow(np.diff(ints, prepend=np.int64(0))))
    out["v3i:delta"] = shuffle(zigzag_delta(values, 1))
    out["v3i:delta2"] = shuffle(zigzag_delta(values, 2))
    if width > 1:
        out["v3x:plain"] = np.ascontiguousarray(values).tobytes()
    return out


SETS = {
    "v2": ("stored",),
    "v2enc": ("stored", "v2:"),
    "v3int": ("stored", "v2:", "v3i:"),
    "v3": ("stored", "v2:", "v3i:", "v3f:"),
    "v3all": ("stored", "v2:", "v3i:", "v3f:", "v3x:"),
}


def analyse(item: tuple[str, bytes]) -> dict:
    """Worker: one file."""
    from tif1.core_utils import columnar_telemetry as ct

    name, blob = item
    body = ct._decompress(blob)
    (header_len,) = ct._HEADER_SIZE.unpack_from(body, 0)
    header_bytes = bytes(body[4 : 4 + header_len])
    header = json.loads(header_bytes)
    start = 4 + header_len
    start += -start % 8
    buffers = body[start:]
    raw = bytes(body)
    rows = sum(lap["arrays"]["time"][1] for lap in header["laps"])
    result: dict = {
        "name": name,
        "file": len(blob),
        "raw": len(raw),
        "laps": len(header["laps"]),
        "rows": rows,
        "header_raw": header_len,
        "header_alone": len(zstd(header_bytes)),
        "without_header": len(zstd(raw[start:])),
        "labels": {},
        "rebuilt": {},
        "levels": {},
    }
    chosen: dict[str, list[bytes]] = {name: [] for name in SETS}
    cumsum_values = 0
    masks: dict[str, np.ndarray] = {}
    sizes = np.array([lap["arrays"]["time"][1] for lap in header["laps"]], dtype=np.int64)
    lap_of_row = np.repeat(np.arange(sizes.size), sizes)
    result["edges"] = {}
    for label, descriptor, node in buffers_of(header):
        arr = ct._buffer(descriptor, buffers)
        if label == "anchors" or label.endswith("/mask"):
            masks[label] = arr
        if label in ("x:spline/res", "y:spline/res", "z:spline/res", "distance:integs/spl"):
            # the rows this buffer predicts: not whole (spline), not a car row (integs)
            packed = masks.get(label.replace("/res", "/mask") if "spline" in label else "anchors")
            if packed is not None:
                hit = np.unpackbits(packed, count=rows).view(bool)
                laps_of = lap_of_row[~hit]
                if laps_of.size == arr.size:
                    count = np.bincount(laps_of, minlength=sizes.size)
                    first = np.cumsum(count) - count
                    rank = np.arange(arr.size) - first[laps_of]
                    edge = (rank < EDGE) | (rank >= count[laps_of] - EDGE)
                    middle_zero = np.bincount(
                        laps_of[~edge], weights=arr[~edge] != 0, minlength=sizes.size
                    )
                    result["edges"][label] = {
                        "edge_n": int(edge.sum()),
                        "edge_bytes": len(zstd(shuffle(arr[edge]))),
                        "middle_n": int((~edge).sum()),
                        "middle_bytes": len(zstd(shuffle(arr[~edge]))),
                        "laps": int(sizes.size),
                        "laps_exact_between": int(np.count_nonzero(middle_zero == 0)),
                        "middle_bits": [
                            int(np.count_nonzero(arr[~edge] == 0)),
                            int(np.count_nonzero((arr[~edge] > 0) & (arr[~edge] < 16))),
                            int(np.count_nonzero((arr[~edge] >= 16) & (arr[~edge] < 65536))),
                            int(np.count_nonzero(arr[~edge] >= 65536)),
                        ],
                    }
        options = {
            key: (data, len(zstd(data)))
            for key, data in candidates(label, arr, node, masks).items()
        }
        entry = {"n": int(arr.size), "raw": int(arr.nbytes), "stored": options["stored"][1]}
        for set_name, prefixes in SETS.items():
            allowed = {k: v for k, v in options.items() if k.startswith(prefixes)}
            best = min(allowed, key=lambda k: allowed[k][1])
            chosen[set_name].append(allowed[best][0])
            entry[set_name] = [best, allowed[best][1]]
        if "delta" in entry["v3"][0]:
            cumsum_values += int(arr.size)
        result["labels"][label] = entry
    head = raw[:start]
    for set_name, parts in chosen.items():
        rebuilt = head + b"".join(part + b"\0" * (-len(part) % 8) for part in parts)
        result["rebuilt"][set_name] = len(zstd(rebuilt))
        if set_name == "v3all":
            result["rebuilt"]["v3all@22"] = len(zstd(rebuilt, 22))
    result["cumsum_values"] = cumsum_values
    import zstandard

    decompressor = zstandard.ZstdDecompressor()
    for level in LEVELS:
        t0 = time.perf_counter()
        frame = zstd(raw, level)
        t1 = time.perf_counter()
        best = min(_timed(decompressor.decompress, frame) for _ in range(5))
        result["levels"][f"zstd{level}"] = [len(frame), t1 - t0, best]
    t0 = time.perf_counter()
    frame = lzma.compress(raw, preset=9 | lzma.PRESET_EXTREME)
    t1 = time.perf_counter()
    result["levels"]["xz9e"] = [
        len(frame),
        t1 - t0,
        min(_timed(lzma.decompress, frame) for _ in range(3)),
    ]
    values = np.arange(max(cumsum_values, 1), dtype=np.int16)
    result["cumsum_s"] = min(_timed(np.cumsum, values) for _ in range(5))
    return result


def _timed(call, arg) -> float:
    t0 = time.perf_counter()
    call(arg)
    return time.perf_counter() - t0


def report(session: str, results: list[dict]) -> dict:
    total = sum(r["file"] for r in results)
    laps = sum(r["laps"] for r in results)
    rows = sum(r["rows"] for r in results)
    print(
        f"\n== {session}: {len(results)} files, {total / 1e6:.3f} MB, {laps} laps, {rows} rows, "
        f"{8 * total / rows:.1f} bits per row, raw body {sum(r['raw'] for r in results) / 1e6:.1f} MB"
    )
    labels: dict[str, dict] = defaultdict(lambda: defaultdict(float))
    winners: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for r in results:
        for label, entry in r["labels"].items():
            agg = labels[label]
            agg["n"] += entry["n"]
            agg["raw"] += entry["raw"]
            agg["stored"] += entry["stored"]
            for set_name in SETS:
                agg[set_name] += entry[set_name][1]
            winners[label][entry["v3all"][0]] += 1
    alone = sum(agg["stored"] for agg in labels.values())
    print(f"buffers compressed alone: {alone / 1e6:.3f} MB (the files: {total / 1e6:.3f})")
    print(
        f"{'buffer':44s} {'values':>9s} {'KB alone':>9s} {'share':>6s} {'bits/v':>6s}"
        f" {'v2enc':>7s} {'v3int':>7s} {'v3':>7s} {'v3all':>7s}  winners"
    )
    for label, agg in sorted(labels.items(), key=lambda kv: -kv[1]["stored"]):
        if agg["stored"] < 0.002 * alone:
            continue
        wins = ", ".join(
            f"{k} {v}" for k, v in sorted(winners[label].items(), key=lambda kv: -kv[1])
        )
        print(
            f"{label:44s} {int(agg['n']):9d} {agg['stored'] / 1e3:9.1f} "
            f"{100 * agg['stored'] / alone:5.1f}% {8 * agg['stored'] / max(agg['n'], 1):6.2f}"
            + "".join(
                f" {100 * (agg[s] / agg['stored'] - 1):+6.1f}%"
                for s in ("v2enc", "v3int", "v3", "v3all")
            )
            + f"  {wins}"
        )
    by_channel: dict[str, float] = defaultdict(float)
    for label, agg in labels.items():
        by_channel[label.split(":", 1)[0].split("/", 1)[0]] += agg["stored"]
    print(
        "by channel: "
        + ", ".join(
            f"{k} {100 * v / alone:.1f}%"
            for k, v in sorted(by_channel.items(), key=lambda kv: -kv[1])
        )
    )
    rebuilt = {name: sum(r["rebuilt"][name] for r in results) for name in results[0]["rebuilt"]}
    print("whole files rebuilt (one zstd 19 frame each, 16 bytes of file head not counted):")
    for name, size in rebuilt.items():
        print(f"  {name:9s} {size / 1e6:8.3f} MB  {100 * (size / rebuilt['v2'] - 1):+6.2f}%")
    levels = {
        name: [sum(r["levels"][name][i] for r in results) for i in range(3)]
        for name in results[0]["levels"]
    }
    base = levels["zstd19"][0]
    print("unchanged body, other compression (size, compress s, decompress ms, all files):")
    for name, (size, pack, unpack) in levels.items():
        print(
            f"  {name:7s} {size / 1e6:8.3f} MB {100 * (size / base - 1):+6.2f}%"
            f"  compress {pack:6.1f} s  decompress {1000 * unpack:7.1f} ms"
        )
    header_raw = sum(r["header_raw"] for r in results)
    header_alone = sum(r["header_alone"] for r in results)
    marginal = sum(r["file"] - 16 - r["without_header"] for r in results)
    print(
        f"header: {header_raw / len(results) / 1e3:.1f} KB of JSON per file ({header_raw / laps:.0f} B per lap), "
        f"compressed alone {header_alone / 1e3:.1f} KB = {100 * header_alone / total:.2f}% of the files, "
        f"marginal cost in the frame {marginal / 1e3:.1f} KB = {100 * marginal / total:.2f}%"
    )
    print(
        f"cumulative sums a v3 decoder adds: {sum(r['cumsum_values'] for r in results)} values, "
        f"{1000 * sum(r['cumsum_s'] for r in results):.2f} ms for all files (numpy, int16)"
    )
    edges: dict[str, dict] = defaultdict(lambda: defaultdict(float))
    for r in results:
        for label, entry in r["edges"].items():
            for key, value in entry.items():
                if key == "middle_bits":
                    for i, n in enumerate(value):
                        edges[label][f"bits{i}"] += n
                else:
                    edges[label][key] += value
    print(
        f"spline residuals: the first and last {EDGE} predicted rows of each lap against the rows between"
    )
    for label, agg in edges.items():
        between = max(agg["middle_n"], 1)
        print(
            f"  {label:22s} edge rows {int(agg['edge_n']):7d} {agg['edge_bytes'] / 1e3:7.1f} KB "
            f"({8 * agg['edge_bytes'] / max(agg['edge_n'], 1):5.1f} bits), between {int(agg['middle_n']):7d} "
            f"{agg['middle_bytes'] / 1e3:7.1f} KB ({8 * agg['middle_bytes'] / between:5.1f} bits); laps exact "
            f"between {int(agg['laps_exact_between'])}/{int(agg['laps'])}; between: zero "
            f"{100 * agg['bits0'] / between:.1f}%, under 16 ULP {100 * agg['bits1'] / between:.1f}%, "
            f"under 65536 {100 * agg['bits2'] / between:.1f}%, larger {100 * agg['bits3'] / between:.1f}%"
        )
    return {
        "edges": {k: dict(v) for k, v in edges.items()},
        "files": len(results),
        "bytes": total,
        "laps": laps,
        "rows": rows,
        "labels": {k: dict(v) for k, v in labels.items()},
        "winners": {k: dict(v) for k, v in winners.items()},
        "rebuilt": rebuilt,
        "levels": levels,
        "header": {"raw": header_raw, "alone": header_alone, "marginal": marginal},
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", required=True, help="folder that paros_p5_encode.py wrote")
    parser.add_argument("--variant", default="10")
    parser.add_argument("--sessions", default="Race,Qualifying")
    parser.add_argument("--procs", type=int, default=2)
    parser.add_argument(
        "--limit", type=int, default=0, help="only the first N files (a quick look)"
    )
    parser.add_argument("--out")
    args = parser.parse_args()
    summary = {}
    for session in args.sessions.split(","):
        files = pickle.loads((Path(args.files) / f"files_{session}.pkl").read_bytes())[args.variant]
        items = sorted(files.items())
        if args.limit:
            items = items[: args.limit]
        with ProcessPoolExecutor(args.procs) as pool:
            results = list(pool.map(analyse, items))
        summary[session] = report(session, results)
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
