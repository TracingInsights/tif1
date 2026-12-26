//! The Rust arm: the functions of `native/src/telcols.rs` behind a plain C interface.
//!
//! Every export returns 1 when the kernel accepted its input, a negative code for each refusal and
//! -99 for a panic. `accx`, `lateral` and `spline` return a new vector, which is copied to `out`:
//! the Blood arm does the same.
//! Prefixes: `k_*` is the shipped source, `m_*` and `t_*` come from `mirror.rs`.
#[allow(dead_code)]
#[path = "../../../../../native/src/telcols.rs"]
mod telcols;
mod mirror;
#[cfg(feature = "pool")]
mod pool;
#[cfg(feature = "pool")]
#[global_allocator]
static POOL: pool::Pool = pool::Pool;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::slice::{from_raw_parts, from_raw_parts_mut};

fn code(message: &str) -> i32 {
    match message {
        m if m.contains("in length") || m.contains("do not match") => -1,
        m if m.contains("outside the column") => -2,
        "negative lap size" => -3,
        "lap sizes exceed the column" => -4,
        "lap sizes do not cover the column" => -5,
        "spline targets are not ascending" => -6,
        "spline targets outside the laps" => -7,
        _ => -98,
    }
}

fn guard(work: impl FnOnce() -> Result<(), &'static str>) -> i32 {
    match catch_unwind(AssertUnwindSafe(work)) {
        Ok(Ok(())) => 1,
        Ok(Err(message)) => code(message),
        Err(_) => -99,
    }
}

unsafe fn s<'a, T>(p: *const T, n: usize) -> &'a [T] {
    if n == 0 { &[] } else { from_raw_parts(p, n) }
}

unsafe fn m<'a, T>(p: *mut T, n: usize) -> &'a mut [T] {
    if n == 0 { &mut [] } else { from_raw_parts_mut(p, n) }
}

fn give(result: Vec<f64>, out: &mut [f64]) -> Result<(), &'static str> {
    if out.len() != result.len() {
        return Err("out differs in length");
    }
    out.copy_from_slice(&result);
    Ok(())
}

type F = *const f64;
type I = *const i64;
type U = *const u64;

#[no_mangle]
pub unsafe extern "C" fn k_nop(_a: F, _an: usize) -> i32 {
    1
}

#[no_mangle]
pub unsafe extern "C" fn k_apply(p: *mut f64, pn: usize, z: U, zn: usize) -> i32 {
    guard(|| telcols::apply(m(p, pn), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn k_interp(
    v: *mut f64, vn: usize, d: F, dn: usize, r: I, rn: usize, a: I, an: usize, b: I, bn: usize, z: U, zn: usize,
) -> i32 {
    guard(|| telcols::interp(m(v, vn), s(d, dn), s(r, rn), s(a, an), s(b, bn), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn k_integ(
    v: *mut f64, vn: usize, r: I, rn: usize, p: I, pn: usize, i: F, i_n: usize, z: U, zn: usize,
) -> i32 {
    guard(|| telcols::integ(m(v, vn), s(r, rn), s(p, pn), s(i, i_n), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn k_ahead(
    v: *mut f64, vn: usize, r: I, rn: usize, p: I, pn: usize, i: F, i_n: usize, d: F, dn: usize, z: U, zn: usize,
) -> i32 {
    guard(|| telcols::ahead(m(v, vn), s(r, rn), s(p, pn), s(i, i_n), s(d, dn), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn k_accx(
    v: F, vn: usize, t: F, tn: usize, l: I, ln: usize, out: *mut f64, on: usize,
) -> i32 {
    guard(|| give(telcols::accx(s(v, vn), s(t, tn), s(l, ln))?, m(out, on)))
}

#[no_mangle]
pub unsafe extern "C" fn k_lateral(
    v: F, vn: usize, x: F, xn: usize, y: F, yn: usize, d: F, dn: usize, l: I, ln: usize, out: *mut f64, on: usize,
) -> i32 {
    guard(|| give(telcols::lateral(s(v, vn), s(x, xn), s(y, yn), s(d, dn), s(l, ln))?, m(out, on)))
}

/// `points` holds 0 and 1 only.
#[no_mangle]
pub unsafe extern "C" fn k_spline(
    d: F, dn: usize, v: F, vn: usize, p: *const bool, pn: usize, t: I, tn: usize, l: I, ln: usize, out: *mut f64, on: usize,
) -> i32 {
    guard(|| give(telcols::spline(s(d, dn), s(v, vn), s(p, pn), s(t, tn), s(l, ln))?, m(out, on)))
}

// The same calls into `mirror.rs`: `m_*` is kernels.blood written back in Rust, `t_*` are its tuned versions.

#[no_mangle]
pub unsafe extern "C" fn m_interp(
    v: *mut f64, vn: usize, d: F, dn: usize, r: I, rn: usize, a: I, an: usize, b: I, bn: usize, z: U, zn: usize,
) -> i32 {
    guard(|| mirror::interp(m(v, vn), s(d, dn), s(r, rn), s(a, an), s(b, bn), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn m_spline(
    d: F, dn: usize, v: F, vn: usize, p: *const bool, pn: usize, t: I, tn: usize, l: I, ln: usize, out: *mut f64, on: usize,
) -> i32 {
    guard(|| give(mirror::spline(s(d, dn), s(v, vn), s(p, pn), s(t, tn), s(l, ln))?, m(out, on)))
}

#[no_mangle]
pub unsafe extern "C" fn t_spline(
    d: F, dn: usize, v: F, vn: usize, p: *const bool, pn: usize, t: I, tn: usize, l: I, ln: usize, out: *mut f64, on: usize,
) -> i32 {
    guard(|| give(mirror::spline_tuned(s(d, dn), s(v, vn), s(p, pn), s(t, tn), s(l, ln))?, m(out, on)))
}

#[no_mangle]
pub unsafe extern "C" fn t_integ(
    v: *mut f64, vn: usize, r: I, rn: usize, p: I, pn: usize, i: F, i_n: usize, z: U, zn: usize,
) -> i32 {
    guard(|| mirror::integ_tuned(m(v, vn), s(r, rn), s(p, pn), s(i, i_n), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn t_ahead(
    v: *mut f64, vn: usize, r: I, rn: usize, p: I, pn: usize, i: F, i_n: usize, d: F, dn: usize, z: U, zn: usize,
) -> i32 {
    guard(|| mirror::ahead_tuned(m(v, vn), s(r, rn), s(p, pn), s(i, i_n), s(d, dn), s(z, zn)))
}

#[no_mangle]
pub unsafe extern "C" fn t_interp(
    v: *mut f64, vn: usize, d: F, dn: usize, r: I, rn: usize, a: I, an: usize, b: I, bn: usize, z: U, zn: usize,
) -> i32 {
    guard(|| mirror::interp_tuned(m(v, vn), s(d, dn), s(r, rn), s(a, an), s(b, bn), s(z, zn)))
}
