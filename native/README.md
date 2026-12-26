# tif1-native

Optional native accelerators for [tif1](https://github.com/TracingInsights/tif1).
`tif1` works without this package; when it is importable, `tif1` decodes
telemetry payloads with `tif1_native.decode_telemetry`, which parses a
`{driver}/{lap}_tel.json` payload straight into typed numpy arrays while
releasing the GIL, so the fetch and cache threads parse in parallel on
multi-core hosts. From 0.2 the `DriverAhead` channel is returned
dictionary-encoded (int32 codes into a short category list, built by the
`dict_factory` tif1 passes) instead of one Python `str` per sample; tif1
builds the string column from the codes. Frames are identical either way
(`tests/unit/test_native_decoder.py`).

From 0.2.1, `tif1_native.lz4_frame_decompress_into(src, dst) -> int` decodes
an lz4 frame into a caller-owned writable buffer with the GIL released.
`tif1` itself does not call it: it did so for huge-page buffers, which
stalled on fragmented memory and were removed before a release. Only the
tests use it.
The blocks are decoded by liblz4 (`LZ4_decompress_safe_usingDict`, the
decoder pyarrow's lz4 codec runs), vendored by the `lz4-sys` crate and
compiled into the extension; the frame header is parsed in Rust
(`src/lz4.rs`), which rejects checksummed frames and dictionary ids.

0.3.0 adds the prediction kernels of the `tel.v2` columnar
telemetry files (`src/telcols.rs`, `design/TELEMETRY_COLUMNAR_FORMAT.md`):
`tel_integ` (the `distance` integration, in place), `tel_accx` and
`tel_lateral` (the pipeline's accelerations), `tel_spline` (the quadratic
interpolating spline of fastf1's position channels), `tel_interp`
(`numpy.interp`'s formula over the row dates, residuals applied, in place)
and `tel_apply` (residuals applied in place), all with the GIL released. They compute the same bits as the numpy twins in
`tif1.core_utils.columnar_telemetry` (IEEE `+ - * /` and `fmod` only: no
libm transcendental, no fused multiply-add); tif1 uses the twins with an
older build. `tel_decode_file(body, dict_factory)` (`src/telfile.rs`) decodes
a whole file body (the zstd frame's content) into `{lap: tel}` in one call:
the header, the byte-shuffled buffers, the value encodings and every
prediction run with the GIL released, so tif1's fetch threads decode files
in parallel. It mirrors the codec's `decode_driver_file` and raises
`ValueError` for anything it does not take (tif1 then decodes column by
column). `TIF1_C8_BODIES=dir cargo test --release -- --ignored --nocapture`
prints its time per decoding phase over a directory of file bodies.

0.4.0 reads `tel.v3` instead (`tel.v2` was never published): `tel_decode_file`
takes the version 3 layout (buffer deltas, the `ahead` encoding of
`DistanceToDriverAhead`, spline masks stored XOR another mask, and the pad
rows of Paros P13: the header's `pads`, the position and car rows just
outside each lap that the `x`/`y`/`z` and `distance` splines also run
through), and `tel_ahead` is the `ahead` chain for the column-by-column
decoder. tif1 counts a build without `tel_ahead` as no columnar decoder. A
0.4.0 build made before the pad rows ignores `pads` and decodes such files
to wrong values without an error: build it again from this tree (the
column-by-column decoder needs no new kernel: it runs `tel_spline` on laps
grown by their pad rows).

0.4.1 returns the same values and is faster. `decode_telemetry` reads the
numbers of a lap JSON in one pass (`src/number.rs`, integer arithmetic only, so
it is the same code on every CPU) and leaves unusual tokens to `fast-float2`.
The spline of `tel_spline` and `tel_decode_file` solves its equations in one
vector instead of three; the arrays of the caller are not changed. Two faults are fixed: `decode_telemetry` raises `ValueError` for objects nested
more than 64 deep (it ran out of stack and ended the process), and
`lz4_frame_decompress_into` no longer changes a byte behind the content of a
frame without a content size. `tools/perf/native_ab.py` compares two builds:
equal answers on real and broken input, and their times.

`TIF1_DISABLE_NATIVE=1` makes tif1 ignore an installed extension.

## Build locally

Needs a Rust toolchain and a C compiler (gcc or clang, MSVC on Windows) for
the vendored liblz4:

    uvx maturin develop --release -m native/Cargo.toml

or build a wheel with `uvx maturin build --release -m native/Cargo.toml`.

## Wheels

`.github/workflows/native.yml` builds and tests the distribution on every
change under `native/`, and uploads it to TestPyPI or PyPI from a manual
dispatch only:

- one `cp311-abi3` wheel per platform, used by every GIL CPython from 3.11
  on (3.15 included) without a rebuild;
- no free-threaded wheels for now: pyo3 0.29 builds only 3.14t and tif1 does
  not run on free-threaded CPython yet (orjson and polars ship no such
  wheels); the module declares `gil_used = false`, so a local build on a
  free-threaded interpreter keeps the GIL disabled;
- Linux manylinux2014 and musllinux_1_2 (x86_64, aarch64), macOS universal2,
  Windows x64 and arm64, plus an sdist for other platforms (needs Rust and a
  C compiler).

Every wheel then runs `tests/smoke.py`, which also decodes three real laps from
a columnar file body (`tests/tel_v3.body.xz`) and compares each channel bit for
bit with checksums of the lap JSON (`tests/tel_v3.json`).
`PYTHONPATH=src python native/tests/make_tel_fixture.py` writes both files; run
it again when the format version changes.

GitHub's macOS runners are short of capacity: a job that gets no machine in
15 minutes is cancelled. Run it again with `gh run rerun <run-id> --failed`.
The upload starts only after every platform passed.

A universal2 wheel can also be built on Linux, with zig as the C compiler and
linker and without Apple's SDK (tried on 24 December 2026 with Rust 1.101,
maturin 1.17, zig 0.17.1 and cargo-zigbuild 0.25.1; about a minute, 1.5 GB of
tools):

    rustup target add x86_64-apple-darwin aarch64-apple-darwin
    uv venv macbuild && uv pip install --python macbuild maturin ziglang cargo-zigbuild lief
    PATH=$PWD/macbuild/bin:$PATH maturin build --release --zig \
        --target universal2-apple-darwin --out dist -m native/Cargo.toml
    macbuild/bin/python tools/check_mac_wheel.py dist/<new>.whl <published>.whl

`tools/check_mac_wheel.py` compares it with a published wheel: architectures,
minimum macOS version, linked libraries, imported symbols and the page hashes
of the arm64 signature. The wheel has not run on a Mac, so the workflow still
builds the one that is published. Two differences are known: it also exports
the `LZ4_*` symbols, and it links `libcharset`, which macOS has.

Pyodide is not built; tif1 uses orjson there.
