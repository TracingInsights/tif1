//! Rust arms of the lap JSON comparison, called with ctypes.
//!
//! `lap_shipped` runs the shipped `Parser` as it is and copies its channels into the caller's flat
//! buffers (one memcpy per channel). `lap_flat` is the same grammar in the shape of the Blood port:
//! it writes into the caller's buffers while it scans. `lap_simd` is `lap_flat` with the float
//! parser of `simd.rs`, `lap_direct` reads plain numbers in one pass.
//!
//! Output, the same for every arm (`table` holds rows of 8 `i64`, one per value, in document order):
//! `[kind, key offset, key length, a, b, c, d, parent row]`; the root has key length -1, parent -1.
//! kind 0 object, 1 ints (`a` start in `ints`, `b` count), 2 floats (same in `floats`), 3 dictionary
//! (`a`, `b` codes in `codes`; `c`, `d` categories in `strs`), 4 strings (`c`, `d` in `strs`), 5 empty
//! array, 6 string (`a`, `b` in `text`), 7 int (`a`), 8 float (`a` = bits), 9 bool (`a`), 10 null.
//! `strs` holds pairs (offset in `text`, length); offset -1 is a JSON null.
//! Returns the number of rows, or a negative number for a refusal.

mod flat;
mod pow5;
mod simd;

include!("shipped.rs");

use std::slice::{from_raw_parts, from_raw_parts_mut};

pub struct Out<'a> {
    pub ints: &'a mut [i64],
    pub floats: &'a mut [f64],
    pub codes: &'a mut [i32],
    pub strs: &'a mut [i64],
    pub text: &'a mut [u8],
    pub table: &'a mut [i64],
    pub ni: usize,
    pub nf: usize,
    pub nc: usize,
    pub ns: usize,
    pub nt: usize,
    pub rows: usize,
}

impl Out<'_> {
    fn push_str(&mut self, at: i64, len: i64) {
        self.strs[2 * self.ns] = at;
        self.strs[2 * self.ns + 1] = len;
        self.ns += 1;
    }

    #[inline]
    fn str_at(&self, i: usize) -> &[u8] {
        let at = self.strs[2 * i] as usize;
        &self.text[at..at + self.strs[2 * i + 1] as usize]
    }

    /// The `count` ints from `i0` as floats from `f0`.
    fn widen(&mut self, i0: usize, f0: usize, count: usize) {
        let from = &self.ints[i0..i0 + count];
        self.floats[f0..f0 + count].iter_mut().zip(from).for_each(|(to, &v)| *to = v as f64);
    }

    fn row(&mut self, row: usize, key_at: i64, key_len: i64, cells: [i64; 5], parent: i64) {
        let [kind, a, b, c, d] = cells;
        self.table[8 * row..8 * row + 8].copy_from_slice(&[kind, key_at, key_len, a, b, c, d, parent]);
    }

    fn text(&mut self, bytes: &[u8]) -> (i64, i64) {
        let at = self.nt;
        self.text[at..at + bytes.len()].copy_from_slice(bytes);
        self.nt += bytes.len();
        (at as i64, bytes.len() as i64)
    }

    fn string(&mut self, value: Option<&str>) {
        let (at, len) = match value {
            Some(text) => self.text(text.as_bytes()),
            None => (-1, 0),
        };
        self.push_str(at, len);
    }

    fn value(&mut self, key: Option<&str>, parent: i64, value: &Value) {
        let row = self.rows;
        self.rows += 1;
        let (key_at, key_len) = key.map_or((-1, -1), |k| self.text(k.as_bytes()));
        let mut cells = [0i64; 5];
        match value {
            Value::Object(items) => {
                for (name, item) in items {
                    self.value(Some(name), row as i64, item);
                }
            }
            Value::Channel(Channel::Ints(v)) => {
                self.ints[self.ni..self.ni + v.len()].copy_from_slice(v);
                cells = [1, self.ni as i64, v.len() as i64, 0, 0];
                self.ni += v.len();
            }
            Value::Channel(Channel::Floats(v)) => {
                self.floats[self.nf..self.nf + v.len()].copy_from_slice(v);
                cells = [2, self.nf as i64, v.len() as i64, 0, 0];
                self.nf += v.len();
            }
            Value::Channel(Channel::Dict { codes, categories }) => {
                self.codes[self.nc..self.nc + codes.len()].copy_from_slice(codes);
                cells = [3, self.nc as i64, codes.len() as i64, self.ns as i64, categories.len() as i64];
                self.nc += codes.len();
                categories.iter().for_each(|c| self.string(Some(c)));
            }
            Value::Channel(Channel::Strings(v)) => {
                cells = [4, 0, 0, self.ns as i64, v.len() as i64];
                v.iter().for_each(|s| self.string(s.as_deref()));
            }
            Value::Channel(Channel::Empty) => cells[0] = 5,
            Value::Str(s) => {
                let (at, len) = self.text(s.as_bytes());
                cells = [6, at, len, 0, 0];
            }
            Value::Int(v) => cells = [7, *v, 0, 0, 0],
            Value::Float(v) => cells = [8, v.to_bits() as i64, 0, 0, 0],
            Value::Bool(v) => cells = [9, *v as i64, 0, 0, 0],
            Value::Null => cells[0] = 10,
        }
        self.row(row, key_at, key_len, cells, parent);
    }
}

fn names(blob: &[u8]) -> HashSet<String> {
    String::from_utf8_lossy(blob).split('\n').filter(|s| !s.is_empty()).map(str::to_owned).collect()
}

/// # Safety
/// Every pointer must hold its length in elements; the outputs must not overlap.
macro_rules! arm {
    ($name:ident, $run:expr) => {
        #[no_mangle]
        #[allow(clippy::too_many_arguments, clippy::missing_safety_doc)]
        pub unsafe extern "C" fn $name(
            src: *const u8, src_len: usize, numeric: *const u8, numeric_len: usize, dict: *const u8,
            dict_len: usize, ints: *mut i64, ints_len: usize, floats: *mut f64, floats_len: usize,
            codes: *mut i32, codes_len: usize, strs: *mut i64, strs_len: usize, text: *mut u8,
            text_len: usize, table: *mut i64, table_len: usize,
        ) -> i64 {
            let mut out = Out {
                ints: from_raw_parts_mut(ints, ints_len),
                floats: from_raw_parts_mut(floats, floats_len),
                codes: from_raw_parts_mut(codes, codes_len),
                strs: from_raw_parts_mut(strs, strs_len),
                text: from_raw_parts_mut(text, text_len),
                table: from_raw_parts_mut(table, table_len),
                ni: 0, nf: 0, nc: 0, ns: 0, nt: 0, rows: 0,
            };
            $run(
                from_raw_parts(src, src_len),
                from_raw_parts(numeric, numeric_len),
                from_raw_parts(dict, dict_len),
                &mut out,
            )
        }
    };
}

fn shipped_run(src: &[u8], numeric: &[u8], dict: &[u8], out: &mut Out) -> i64 {
    let keys = ChannelKeys { numeric: names(numeric), dict: names(dict) };
    match Parser::new(src).parse_document(&keys) {
        Ok(value @ Value::Object(_)) => {
            out.value(None, -1, &value);
            out.rows as i64
        }
        Ok(_) => -2,
        Err(_) => -1,
    }
}

arm!(lap_shipped, shipped_run);
arm!(lap_flat, flat::run::<0>);
arm!(lap_simd, flat::run::<1>);
arm!(lap_direct, flat::run::<2>);
