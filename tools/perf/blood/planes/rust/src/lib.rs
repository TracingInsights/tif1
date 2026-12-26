//! The Rust arm: the shipped functions of `native/src/telfile.rs`, called through plain C functions.
//!
//! A plan is rows of eight i64: `op, dtype, offset, count, order, n, at, on`. See `planes.blood` and
//! `bench.py`, which use the same rows. Every call returns a positive number, or a negative refusal.
#![allow(dead_code)]

#[path = "../../../../../../native/src/telcols.rs"]
mod telcols;

mod telfile {
    include!(concat!(env!("OUT_DIR"), "/telfile.rs"));

    pub const DTYPES: [&str; 9] = ["|i1", "|u1", "<i2", "<u2", "<i4", "<u4", "<i8", "<u8", "<f8"];

    /// `buffer` after its JSON: the shipped checks and calls, with the descriptor as numbers.
    fn plain_buffer<const ONCE: bool>(row: &[i64], body: &[u8]) -> Res<Buffer> {
        let order = match row[4] {
            order @ 0..=2 => order,
            _ => return Err("unknown delta order".into()),
        };
        let name = usize::try_from(row[1]).ok().and_then(|i| DTYPES.get(i)).ok_or("dtype")?;
        let dtype = Dtype::parse(name)?;
        let (offset, count) = (row[2], row[3]);
        if offset < 0 || count < 0 {
            return Err("buffer outside the body".into());
        }
        let (offset, count) = (offset as usize, count as usize);
        let nbytes = count.checked_mul(dtype.width()).ok_or("buffer outside the body")?;
        let end = offset.checked_add(nbytes).ok_or("buffer outside the body")?;
        if end > body.len() {
            return Err("buffer outside the body".into());
        }
        let planes = &body[offset..end];
        let mut bits: Vec<u64> = match dtype.width() {
            1 => planes.iter().map(|&b| b as u64).collect(),
            2 if ONCE => gather_vec::<2>(planes, count),
            4 if ONCE => gather_vec::<4>(planes, count),
            _ if ONCE => gather_vec::<8>(planes, count),
            2 => gather::<2>(planes, count),
            4 => gather::<4>(planes, count),
            _ => gather::<8>(planes, count),
        };
        if order > 0 {
            undelta(&mut bits, dtype.width(), order);
            if dtype == Dtype::F8 {
                for v in bits.iter_mut() {
                    let key = *v as i64;
                    *v = (key ^ ((key >> 63) & MAGNITUDE)) as u64;
                }
            }
        }
        Ok(Buffer { dtype, bits })
    }

    /// The shipped `buffer`, its descriptor built as JSON.
    fn real_buffer(row: &[i64], body: &[u8]) -> Res<Buffer> {
        let name = usize::try_from(row[1]).ok().and_then(|i| DTYPES.get(i)).ok_or("dtype")?;
        let mut parts = vec![Json::Str((*name).to_owned()), Json::Int(row[2]), Json::Int(row[3])];
        if row[4] != 0 {
            parts.push(Json::Int(row[4]));
        }
        buffer(&Json::Arr(parts), body)
    }

    /// What a row leaves behind: copied to `out` when there is one, else three values of it.
    trait Word: Copy {
        fn word(self) -> u64;
    }
    impl Word for u64 {
        fn word(self) -> u64 {
            self
        }
    }
    impl Word for i64 {
        fn word(self) -> u64 {
            self as u64
        }
    }
    impl Word for f64 {
        fn word(self) -> u64 {
            self.to_bits()
        }
    }
    impl Word for bool {
        fn word(self) -> u64 {
            self as u64
        }
    }

    fn leave<T: Word>(values: &[T], out: &mut [u64], at: usize) -> u64 {
        let values = std::hint::black_box(values);
        if !out.is_empty() {
            for (slot, v) in out[at..at + values.len()].iter_mut().zip(values) {
                *slot = v.word();
            }
        }
        match values.len() {
            0 => 0,
            n => values[0].word() ^ values[n / 2].word() ^ values[n - 1].word(),
        }
    }

    pub struct Aux<'a> {
        pub masks: &'a [u8],
        pub vals: &'a [f64],
    }

    /// Runs the rows as `decode` does: every step has a `Vec` of its own.
    pub fn run(body: &[u8], plan: &[i64], aux: &Aux, how: u8, out: &mut [u64]) -> Res<u64> {
        let take = [plain_buffer::<false>, real_buffer, plain_buffer::<true>][how as usize];
        let mut left = 0u64;
        for row in plan.chunks_exact(8) {
            let at = row[6] as usize;
            left ^= match row[0] {
                1 => leave(&take(row, body)?.to_i64()?, out, at),
                2 => leave(&take(row, body)?.ints_to_f64()?, out, at),
                3 => leave(&take(row, body)?.floats()?, out, at),
                4 => leave(&take(row, body)?.residuals(row[3] as usize)?, out, at),
                5 => leave(&take(row, body)?.unpack(row[5] as usize)?, out, at),
                6 => {
                    let n = row[5] as usize;
                    let from = row[2] as usize;
                    let mask = &aux.masks[from..from + n];
                    let vals = &aux.vals[from..from + n];
                    let (on, off) = if how == 2 { split_vecs(mask) } else { split_rows(as_bools(mask)) };
                    let (ints, rest) = vals.split_at(on.len());
                    let mut column = vec![0.0f64; n];
                    if how == 2 {
                        scatter_indexed(&mut column, &on, ints);
                        scatter_indexed(&mut column, &off, rest);
                    } else {
                        scatter(&mut column, &on, ints);
                        scatter(&mut column, &off, rest);
                    }
                    leave(&column, out, at)
                }
                7 => {
                    let (n, from) = (row[5] as usize, row[2] as usize);
                    let mask = &aux.masks[from..from + n];
                    let (on, off) = if how == 2 { split_vecs(mask) } else { split_rows(as_bools(mask)) };
                    leave(&on, out, at) ^ leave(&off, out, if out.is_empty() { 0 } else { at + on.len() })
                }
                _ => return Err("op".into()),
            };
        }
        Ok(left)
    }

    /// The masks are 0 or 1: `race.py` makes them from bool arrays.
    fn as_bools(mask: &[u8]) -> &[bool] {
        unsafe { std::slice::from_raw_parts(mask.as_ptr().cast(), mask.len()) }
    }

    fn as_floats(words: &mut [u64]) -> &mut [f64] {
        // SAFETY: the same size and alignment, and every bit pattern is a value of both types
        unsafe { std::slice::from_raw_parts_mut(words.as_mut_ptr().cast(), words.len()) }
    }

    // -- one kernel at a time, into the caller's memory: the same loops, no allocation ------------

    fn gather_into<const W: usize>(planes: &[u8], count: usize, out: &mut [u64]) {
        out.fill(0);
        for b in 0..W {
            let plane = &planes[b * count..(b + 1) * count];
            let shift = 8 * b as u32;
            for (slot, &byte) in out.iter_mut().zip(plane) {
                *slot |= (byte as u64) << shift;
            }
        }
    }

    /// `gather` in one pass over the values, all planes at once, written out as in `planes.blood`
    /// (not the shipped loop).
    fn gather_once<const W: usize>(planes: &[u8], count: usize, out: &mut [u64]) {
        let out = &mut out[..count];
        let plane = |b: usize| &planes[b * count..(b + 1) * count];
        match W {
            2 => {
                let (p0, p1) = (plane(0), plane(1));
                for i in 0..count {
                    out[i] = p0[i] as u64 | (p1[i] as u64) << 8;
                }
            }
            4 => {
                let (p0, p1, p2, p3) = (plane(0), plane(1), plane(2), plane(3));
                for i in 0..count {
                    out[i] = p0[i] as u64 | (p1[i] as u64) << 8 | (p2[i] as u64) << 16 | (p3[i] as u64) << 24;
                }
            }
            _ => {
                let (p0, p1, p2, p3) = (plane(0), plane(1), plane(2), plane(3));
                let (p4, p5, p6, p7) = (plane(4), plane(5), plane(6), plane(7));
                for i in 0..count {
                    out[i] = p0[i] as u64 | (p1[i] as u64) << 8 | (p2[i] as u64) << 16 | (p3[i] as u64) << 24
                        | (p4[i] as u64) << 32 | (p5[i] as u64) << 40 | (p6[i] as u64) << 48 | (p7[i] as u64) << 56;
                }
            }
        }
    }

    /// `split_rows` over bytes, with the count of the other rows as `1 - m`, as in `planes.blood`.
    fn split_bytes(mask: &[u8], on: &mut [i64], off: &mut [i64]) -> usize {
        let (mut a, mut b) = (0usize, 0usize);
        for (i, &m) in mask.iter().enumerate() {
            on[a] = i as i64;
            off[b] = i as i64;
            a = a.wrapping_add(m as usize);
            b = b.wrapping_add(1usize.wrapping_sub(m as usize));
        }
        a
    }

    /// `scatter` by index over slices of one length, as in `planes.blood`.
    fn scatter_indexed(out: &mut [f64], rows: &[i64], values: &[f64]) {
        let n = rows.len().min(values.len());
        let (rows, values) = (&rows[..n], &values[..n]);
        for k in 0..n {
            out[rows[k] as usize] = values[k];
        }
    }

    fn split_vecs(mask: &[u8]) -> (Vec<i64>, Vec<i64>) {
        let (mut on, mut off) = (vec![0i64; mask.len()], vec![0i64; mask.len()]);
        let a = split_bytes(mask, &mut on, &mut off);
        on.truncate(a);
        off.truncate(mask.len() - a);
        (on, off)
    }

    fn gather_vec<const W: usize>(planes: &[u8], count: usize) -> Vec<u64> {
        let mut out = vec![0u64; count];
        gather_once::<W>(planes, count, &mut out);
        out
    }

    fn width_of(code: i64) -> usize {
        [1, 1, 2, 2, 4, 4, 8, 8, 8][code as usize]
    }

    /// Ops 20 to 29, `row[6]` = where in `out`.
    pub fn kernels(body: &[u8], plan: &[i64], bits: &[u64], aux: &Aux, spare: &mut [i64], out: &mut [u64]) -> Res<u64> {
        for row in plan.chunks_exact(8) {
            let (at, count, from) = (row[6] as usize, row[3] as usize, row[2] as usize);
            let width = width_of(row[1]);
            match row[0] {
                20 | 21 | 27 => {
                    let planes = &body[from..from + count * width];
                    let slots = &mut out[at..at + count];
                    match (row[0] == 27, width) {
                        (_, 1) => slots.iter_mut().zip(planes).for_each(|(slot, &b)| *slot = b as u64),
                        (false, 2) => gather_into::<2>(planes, count, slots),
                        (false, 4) => gather_into::<4>(planes, count, slots),
                        (false, _) => gather_into::<8>(planes, count, slots),
                        (true, 2) => gather_once::<2>(planes, count, slots),
                        (true, 4) => gather_once::<4>(planes, count, slots),
                        (true, _) => gather_once::<8>(planes, count, slots),
                    }
                    if row[0] == 21 {
                        undelta(slots, width, row[4]);
                    }
                }
                22 => {
                    let shift = 64 - 8 * width as u32;
                    for (slot, &v) in out[at..at + count].iter_mut().zip(&bits[from..from + count]) {
                        *slot = (((v << shift) as i64) >> shift) as u64;
                    }
                }
                23 => {
                    let shift = 64 - 8 * width as u32;
                    for (slot, &v) in out[at..at + count].iter_mut().zip(&bits[from..from + count]) {
                        *slot = ((((v << shift) as i64) >> shift) as f64).to_bits();
                    }
                }
                24 => {
                    let packed = &bits[from..from + count];
                    for (i, slot) in out[at..at + row[5] as usize].iter_mut().enumerate() {
                        *slot = packed.get(i / 8).is_some_and(|&byte| (byte >> (7 - i % 8)) & 1 == 1) as u64;
                    }
                }
                25 => {
                    let n = row[5] as usize;
                    let (on, off) = spare[..2 * n].split_at_mut(n);
                    let (mut a, mut b) = (0usize, 0usize);
                    for (i, &m) in as_bools(&aux.masks[from..from + n]).iter().enumerate() {
                        on[a] = i as i64;
                        off[b] = i as i64;
                        a += m as usize;
                        b += !m as usize;
                    }
                    out[at] = a as u64;
                }
                28 => {
                    let n = row[5] as usize;
                    let (on, off) = spare[..2 * n].split_at_mut(n);
                    out[at] = split_bytes(&aux.masks[from..from + n], on, off) as u64;
                }
                26 | 29 => {
                    // rows from `spare` (set by the caller), values from `aux.vals`
                    let (rows, values) = (&spare[from..from + count], &aux.vals[from..from + count]);
                    let column = as_floats(&mut out[at..at + row[5] as usize]);
                    if row[0] == 26 { scatter(column, rows, values) } else { scatter_indexed(column, rows, values) }
                }
                _ => return Err("op".into()),
            }
        }
        Ok(0)
    }
}

use std::panic::{catch_unwind, AssertUnwindSafe};

/// # Safety
/// `pointer` holds `n` values, or `n` is 0.
unsafe fn slice<'a, T>(pointer: *const T, n: usize) -> &'a [T] {
    if n == 0 { &[] } else { std::slice::from_raw_parts(pointer, n) }
}
unsafe fn slice_mut<'a, T>(pointer: *mut T, n: usize) -> &'a mut [T] {
    if n == 0 { &mut [] } else { std::slice::from_raw_parts_mut(pointer, n) }
}

fn guarded(work: impl FnOnce() -> Result<u64, String>) -> i64 {
    match catch_unwind(AssertUnwindSafe(work)) {
        Ok(Ok(left)) => 1 + (left >> 2) as i64,
        Ok(Err(_)) => -1,
        Err(_) => -2,
    }
}

macro_rules! run_export {
    ($name:ident, $how:expr) => {
        /// # Safety
        /// The pointers hold the lengths given with them.
        #[no_mangle]
        pub unsafe extern "C" fn $name(
            body: *const u8, body_n: usize, plan: *const i64, plan_n: usize, masks: *const u8, masks_n: usize,
            vals: *const f64, vals_n: usize, out: *mut u64, out_n: usize,
        ) -> i64 {
            let aux = telfile::Aux { masks: slice(masks, masks_n), vals: slice(vals, vals_n) };
            guarded(|| telfile::run(slice(body, body_n), slice(plan, plan_n), &aux, $how, slice_mut(out, out_n)))
        }
    };
}
run_export!(planes_run, 0);
run_export!(planes_run_real, 1);
run_export!(planes_run_once, 2);

/// # Safety
/// The pointers hold the lengths given with them.
#[no_mangle]
pub unsafe extern "C" fn planes_kernels(
    body: *const u8, body_n: usize, plan: *const i64, plan_n: usize, bits: *const u64, bits_n: usize,
    masks: *const u8, masks_n: usize, vals: *const f64, vals_n: usize, spare: *mut i64, spare_n: usize,
    out: *mut u64, out_n: usize,
) -> i64 {
    let aux = telfile::Aux { masks: slice(masks, masks_n), vals: slice(vals, vals_n) };
    guarded(|| {
        telfile::kernels(
            slice(body, body_n), slice(plan, plan_n), slice(bits, bits_n), &aux, slice_mut(spare, spare_n),
            slice_mut(out, out_n),
        )
    })
}

// -- zstd: three decoders in Rust -----------------------------------------------------------------

/// One decoder for all frames of a call.
trait Zstd {
    fn new() -> Self;
    fn decode(&mut self, frame: &[u8], room: &mut [u8]) -> Option<usize>;
}

macro_rules! frame_decoder {
    ($name:ident, $krate:ident) => {
        struct $name($krate::decoding::FrameDecoder);
        impl Zstd for $name {
            fn new() -> Self {
                Self($krate::decoding::FrameDecoder::new())
            }
            fn decode(&mut self, frame: &[u8], room: &mut [u8]) -> Option<usize> {
                let n = self.0.decode_all(frame, room).ok()?;
                // the crate leaves the checksum of the content to its caller
                match self.0.get_checksum_from_data() {
                    Some(sum) if self.0.get_calculated_checksum() != Some(sum) => None,
                    _ => Some(n),
                }
            }
        }
    };
}
frame_decoder!(Ruzstd, ruzstd);
frame_decoder!(Structured, structured_zstd);

struct Port(*mut libzstd_rs_sys::lib::decompress::ZSTD_DCtx);
impl Zstd for Port {
    fn new() -> Self {
        Self(unsafe { libzstd_rs_sys::lib::decompress::zstd_decompress::ZSTD_createDCtx() })
    }
    fn decode(&mut self, frame: &[u8], room: &mut [u8]) -> Option<usize> {
        use libzstd_rs_sys::lib::{common::zstd_common::ZSTD_isError, decompress::zstd_decompress::ZSTD_decompressDCtx};
        // SAFETY: both slices are given with their length
        let n = unsafe {
            ZSTD_decompressDCtx(self.0, room.as_mut_ptr().cast(), room.len() as _, frame.as_ptr().cast(), frame.len() as _)
        };
        (ZSTD_isError(n) == 0).then_some(n as usize)
    }
}
impl Drop for Port {
    fn drop(&mut self) {
        unsafe { libzstd_rs_sys::lib::decompress::zstd_decompress::ZSTD_freeDCtx(self.0) };
    }
}

fn frames<D: Zstd>(input: &[u8], ends: &[i64], starts: &[i64], out: &mut [u8], sizes: &mut [i64]) -> i64 {
    let mut decoder = D::new();
    let mut from = 0usize;
    for (i, &end) in ends.iter().enumerate() {
        let frame = &input[from..end as usize];
        from = end as usize;
        let room = &mut out[starts[i] as usize..starts[i + 1] as usize];
        sizes[i] = match catch_unwind(AssertUnwindSafe(|| decoder.decode(frame, room))) {
            Ok(Some(n)) => n as i64,
            Ok(None) => -1,
            Err(_) => {
                decoder = D::new();
                -2
            }
        };
    }
    1
}

/// Decodes the frames one after the other with one decoder. Frame `i` ends at `ends[i]` in `input`; its
/// output starts at `starts[i]` in `out` and has room up to `starts[i + 1]`. `sizes[i]` gets the bytes
/// written, or -1 (refused), -2 (panic).
macro_rules! zstd_export {
    ($name:ident, $decoder:ty) => {
        /// # Safety
        /// The pointers hold the lengths given with them.
        #[no_mangle]
        pub unsafe extern "C" fn $name(
            input: *const u8, input_n: usize, ends: *const i64, ends_n: usize, starts: *const i64, starts_n: usize,
            out: *mut u8, out_n: usize, sizes: *mut i64, sizes_n: usize,
        ) -> i64 {
            frames::<$decoder>(
                slice(input, input_n), slice(ends, ends_n), slice(starts, starts_n), slice_mut(out, out_n),
                slice_mut(sizes, sizes_n),
            )
        }
    };
}
zstd_export!(planes_zstd, Ruzstd);
zstd_export!(planes_zstd_fork, Structured);
zstd_export!(planes_zstd_port, Port);
