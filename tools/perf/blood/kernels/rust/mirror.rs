//! `interp` and `spline` of `kernels.blood` written back in Rust, statement by statement: is a difference
//! to `telcols.rs` due to the language or to the way the port is written?
//!
//! The `*_tuned` functions hold the changes of the `t_*` functions in `kernels.blood`. In `spline_tuned` the vectors are kept from lap to lap,
//! the loops are functions of their own over slices, and the sweeps carry the last value in a variable.
use crate::telcols::apply_residual;

fn canonical(v: f64) -> f64 {
    if v != v { 0.0 } else { v }
}

pub fn interp(values: &mut [f64], dates: &[f64], rows: &[i64], j0: &[i64], j1: &[i64], zigzag: &[u64]) -> Result<(), &'static str> {
    let n = values.len();
    let count = rows.len();
    if dates.len() != n || j0.len() != count || j1.len() != count || zigzag.len() != count {
        return Err("interp inputs differ in length");
    }
    for k in 0..count {
        let (r, a, b) = (rows[k] as usize, j0[k] as usize, j1[k] as usize);
        if r >= n || a >= n || b >= n {
            return Err("interp row outside the column");
        }
        let (x, x0, x1) = (dates[r], dates[a], dates[b]);
        let (y0, y1) = (values[a], values[b]);
        let slope = (y1 - y0) / (x1 - x0);
        let mut out = slope * (x - x0) + y0;
        if out != out {
            out = slope * (x - x1) + y1;
            if out != out && y0 == y1 {
                out = y0;
            }
        }
        if x0 == x {
            out = y0;
        }
        values[r] = apply_residual(canonical(out), zigzag[k]);
    }
    Ok(())
}

/// Writes the predicted value moved by its residual. Most rows have no residual and no NaN: they store the value
/// straight from its floating point register. The volatile write keeps the compiler from joining the two stores,
/// which would send every value through an integer register and back (3 to 4 cycles per row of a chain).
#[inline(always)]
fn store(slot: &mut f64, v: f64, zigzag: u64) {
    if zigzag == 0 && v == v {
        unsafe { std::ptr::write_volatile(slot, v) };
        return;
    }
    *slot = apply_residual(canonical(v), zigzag);
}

pub fn interp_tuned(values: &mut [f64], dates: &[f64], rows: &[i64], j0: &[i64], j1: &[i64], zigzag: &[u64]) -> Result<(), &'static str> {
    let n = values.len();
    let count = rows.len();
    if dates.len() != n || j0.len() != count || j1.len() != count || zigzag.len() != count {
        return Err("interp inputs differ in length");
    }
    for k in 0..count {
        let (r, a, b) = (rows[k] as usize, j0[k] as usize, j1[k] as usize);
        if r >= n || a >= n || b >= n {
            return Err("interp row outside the column");
        }
        let (x, x0, x1) = (dates[r], dates[a], dates[b]);
        let (y0, y1) = (values[a], values[b]);
        let slope = (y1 - y0) / (x1 - x0);
        let mut out = slope * (x - x0) + y0;
        if out != out {
            out = slope * (x - x1) + y1;
            if out != out && y0 == y1 {
                out = y0;
            }
        }
        if x0 == x {
            out = y0;
        }
        store(&mut values[r], out, zigzag[k]);
    }
    Ok(())
}

pub fn integ_tuned(values: &mut [f64], rows: &[i64], prev: &[i64], increments: &[f64], zigzag: &[u64]) -> Result<(), &'static str> {
    let n = values.len();
    let count = rows.len();
    if prev.len() != count || increments.len() != count || zigzag.len() != count {
        return Err("integ inputs differ in length");
    }
    for k in 0..count {
        let (row, before) = (rows[k] as usize, prev[k] as usize);
        if row >= n || before >= n {
            return Err("integ row outside the column");
        }
        let predicted = values[before] + increments[k];
        store(&mut values[row], predicted, zigzag[k]);
    }
    Ok(())
}

pub fn ahead_tuned(
    values: &mut [f64],
    rows: &[i64],
    prev: &[i64],
    increments: &[f64],
    distance: &[f64],
    zigzag: &[u64],
) -> Result<(), &'static str> {
    let n = values.len();
    let count = rows.len();
    if distance.len() != n || prev.len() != count || increments.len() != count || zigzag.len() != count {
        return Err("ahead inputs differ in length");
    }
    for k in 0..count {
        let (row, before) = (rows[k] as usize, prev[k] as usize);
        if row >= n || before >= n {
            return Err("ahead row outside the column");
        }
        let predicted = ((values[before] + distance[before]) + increments[k]) - distance[row];
        store(&mut values[row], predicted, zigzag[k]);
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Target {
    at: usize,
    h: [f64; 3],
}

#[inline]
fn de_boor2(t: &[f64], x: f64, l: usize) -> [f64; 3] {
    let mut h = [1.0f64, 0.0, 0.0];
    for j in 1..=2usize {
        let hh = h;
        h[0] = 0.0;
        for n in 1..=j {
            let xb = t[l + n];
            let xa = t[l + n - j];
            if xb == xa {
                h[n] = 0.0;
            } else {
                let w = hh[n - 1] / (xb - xa);
                h[n - 1] = h[n - 1] + w * (xb - x);
                h[n] = w * (x - xa);
            }
        }
    }
    h
}

#[inline]
fn interval(t: &[f64], x: f64, n: usize, hint: usize) -> usize {
    let size = t.len();
    let mut upper = 0;
    if hint < size && t[hint] <= x {
        upper = hint + 1;
        while upper < size && t[upper] <= x {
            upper += 1;
        }
    } else {
        let mut high = size;
        while upper < high {
            let middle = upper + (high - upper) / 2;
            if t[middle] <= x { upper = middle + 1 } else { high = middle }
        }
    }
    if upper < 3 { 2 } else if upper > n { n - 1 } else { upper - 1 }
}

fn spline_lap(xd: &[f64], yd: &[f64], xe: &[f64], out: &mut [f64]) {
    let n = xd.len();
    if n < 3 {
        return;
    }
    for i in 0..n {
        if xd[i] != xd[i] {
            return;
        }
    }
    for i in 1..n {
        if !(xd[i] > xd[i - 1]) {
            return;
        }
    }
    let mut t = Vec::with_capacity(n + 3);
    for _ in 0..3 {
        t.push(xd[0]);
    }
    for i in 1..n - 2 {
        t.push((xd[i + 1] + xd[i]) / 2.0);
    }
    for _ in 0..3 {
        t.push(xd[n - 1]);
    }
    let mut sub = vec![0.0f64; n];
    let mut diag = vec![0.0f64; n];
    let mut sup = vec![0.0f64; n];
    let mut hint = usize::MAX;
    for i in 0..n {
        let l = interval(&t, xd[i], n, hint);
        hint = l;
        let h = de_boor2(&t, xd[i], l);
        for c in 0..3usize {
            let at = l + c;
            if at + 1 == i + 2 {
                sub[i] = h[c];
            } else if at == i + 2 {
                diag[i] = h[c];
            } else if at == i + 3 {
                sup[i] = h[c];
            } else if h[c] != 0.0 {
                return;
            }
        }
    }
    let mut factor = vec![0.0f64; n];
    for i in 1..n {
        factor[i] = sub[i] / diag[i - 1];
        diag[i] = diag[i] - factor[i] * sup[i - 1];
    }
    let mut targets: Vec<Target> = Vec::with_capacity(xe.len());
    hint = usize::MAX;
    for k in 0..xe.len() {
        let x = xe[k];
        if x != x {
            targets.push(Target { at: usize::MAX, h: [0.0; 3] });
        } else {
            let l = interval(&t, x, n, hint);
            hint = l;
            targets.push(Target { at: l, h: de_boor2(&t, x, l) });
        }
    }
    let mut r = yd.to_vec();
    for i in 1..n {
        r[i] = r[i] - factor[i] * r[i - 1];
    }
    let mut coef = vec![0.0f64; n];
    coef[n - 1] = r[n - 1] / diag[n - 1];
    let mut i = n - 1;
    while i > 0 {
        i -= 1;
        coef[i] = (r[i] - sup[i] * coef[i + 1]) / diag[i];
    }
    for k in 0..out.len() {
        let one = targets[k];
        out[k] = if one.at == usize::MAX {
            f64::NAN
        } else {
            ((0.0 + coef[one.at - 2] * one.h[0]) + coef[one.at - 1] * one.h[1]) + coef[one.at] * one.h[2]
        };
    }
}

pub fn spline(dates: &[f64], values: &[f64], points: &[bool], targets: &[i64], sizes: &[i64]) -> Result<Vec<f64>, &'static str> {
    let total = dates.len();
    if values.len() != total || points.len() != total {
        return Err("spline inputs differ in length");
    }
    let count = targets.len();
    let mut out = vec![0.0f64; count];
    let mut bounds = Vec::with_capacity(sizes.len());
    let mut from = 0usize;
    for &size in sizes {
        if size < 0 {
            return Err("negative lap size");
        }
        let stop = from.wrapping_add(size as usize);
        if stop > total {
            return Err("lap sizes exceed the column");
        }
        bounds.push((from, stop));
        from = stop;
    }
    if from != total {
        return Err("lap sizes do not cover the column");
    }
    let mut next = 0usize;
    for (start, stop) in bounds {
        let first = next;
        while next < count && targets[next] >= 0 && (targets[next] as usize) < stop {
            if (targets[next] as usize) < start {
                return Err("spline targets are not ascending");
            }
            next += 1;
        }
        if first != next {
            let mut rows: Vec<usize> = Vec::new();
            for r in start..stop {
                if points[r] {
                    rows.push(r);
                }
            }
            let mut xd = Vec::with_capacity(rows.len());
            for &r in &rows {
                xd.push(dates[r]);
            }
            let mut yd = Vec::with_capacity(rows.len());
            for &r in &rows {
                yd.push(values[r]);
            }
            let mut xe = Vec::with_capacity(next - first);
            for k in first..next {
                xe.push(dates[targets[k] as usize]);
            }
            spline_lap(&xd, &yd, &xe, &mut out[first..next]);
        }
    }
    if next != count {
        return Err("spline targets outside the laps");
    }
    for v in out.iter_mut() {
        *v = canonical(*v);
    }
    Ok(out)
}

/// The vectors of one lap, kept for the next one.
#[derive(Default)]
struct Scratch {
    xd: Vec<f64>,
    yd: Vec<f64>,
    xe: Vec<f64>,
    t: Vec<f64>,
    sub: Vec<f64>,
    diag: Vec<f64>,
    sup: Vec<f64>,
    factor: Vec<f64>,
    coef: Vec<f64>,
    targets: Vec<Target>,
}

/// The rows of the collocation matrix (a function of its own: the slices cannot overlap).
#[inline(never)]
fn collocate(t: &[f64], xd: &[f64], sub: &mut [f64], diag: &mut [f64], sup: &mut [f64]) -> bool {
    let n = xd.len();
    let mut hint = usize::MAX;
    for i in 0..n {
        let l = interval(t, xd[i], n, hint);
        hint = l;
        let h = de_boor2(t, xd[i], l);
        for c in 0..3usize {
            let at = l + c;
            if at + 1 == i + 2 {
                sub[i] = h[c];
            } else if at == i + 2 {
                diag[i] = h[c];
            } else if at == i + 3 {
                sup[i] = h[c];
            } else if h[c] != 0.0 {
                return false;
            }
        }
    }
    true
}

/// The knot interval and the B-spline values of every target that is not NaN.
#[inline(never)]
fn place(t: &[f64], xe: &[f64], n: usize, targets: &mut [Target]) {
    let mut hint = usize::MAX;
    for k in 0..xe.len() {
        let x = xe[k];
        if x == x {
            let l = interval(t, x, n, hint);
            hint = l;
            targets[k] = Target { at: l, h: de_boor2(t, x, l) };
        }
    }
}

/// Both sweeps over the matrix; `yd` becomes the right side after elimination.
#[inline(never)]
fn solve(sub: &[f64], diag: &mut [f64], sup: &[f64], factor: &mut [f64], yd: &mut [f64], coef: &mut [f64]) {
    let n = yd.len();
    let mut last = diag[0];
    for i in 1..n {
        let f = sub[i] / last;
        factor[i] = f;
        last = diag[i] - f * sup[i - 1];
        diag[i] = last;
    }
    last = yd[0];
    for i in 1..n {
        last = yd[i] - factor[i] * last;
        yd[i] = last;
    }
    last /= diag[n - 1];
    coef[n - 1] = last;
    let mut i = n - 1;
    while i > 0 {
        i -= 1;
        last = (yd[i] - sup[i] * last) / diag[i];
        coef[i] = last;
    }
}

fn zeroed(v: &mut Vec<f64>, n: usize) {
    v.clear();
    v.resize(n, 0.0);
}

fn lap_tuned(s: &mut Scratch, out: &mut [f64]) {
    let n = s.xd.len();
    if n < 3 {
        return;
    }
    for i in 0..n {
        if s.xd[i] != s.xd[i] {
            return;
        }
    }
    for i in 1..n {
        if !(s.xd[i] > s.xd[i - 1]) {
            return;
        }
    }
    s.t.clear();
    for _ in 0..3 {
        s.t.push(s.xd[0]);
    }
    for i in 1..n - 2 {
        s.t.push((s.xd[i + 1] + s.xd[i]) / 2.0);
    }
    for _ in 0..3 {
        s.t.push(s.xd[n - 1]);
    }
    zeroed(&mut s.sub, n);
    zeroed(&mut s.diag, n);
    zeroed(&mut s.sup, n);
    if !collocate(&s.t, &s.xd, &mut s.sub, &mut s.diag, &mut s.sup) {
        return;
    }
    zeroed(&mut s.factor, n);
    zeroed(&mut s.coef, n);
    solve(&s.sub, &mut s.diag, &s.sup, &mut s.factor, &mut s.yd, &mut s.coef);
    s.targets.clear();
    s.targets.resize(s.xe.len(), Target { at: usize::MAX, h: [0.0; 3] });
    place(&s.t, &s.xe, n, &mut s.targets);
    let coef = &s.coef;
    for k in 0..out.len() {
        let one = s.targets[k];
        out[k] = if one.at == usize::MAX {
            f64::NAN
        } else {
            ((0.0 + coef[one.at - 2] * one.h[0]) + coef[one.at - 1] * one.h[1]) + coef[one.at] * one.h[2]
        };
    }
}

pub fn spline_tuned(dates: &[f64], values: &[f64], points: &[bool], targets: &[i64], sizes: &[i64]) -> Result<Vec<f64>, &'static str> {
    let total = dates.len();
    if values.len() != total || points.len() != total {
        return Err("spline inputs differ in length");
    }
    let count = targets.len();
    let mut out = vec![0.0f64; count];
    let mut bounds = Vec::with_capacity(sizes.len());
    let mut from = 0usize;
    for &size in sizes {
        if size < 0 {
            return Err("negative lap size");
        }
        let stop = from.wrapping_add(size as usize);
        if stop > total {
            return Err("lap sizes exceed the column");
        }
        bounds.push((from, stop));
        from = stop;
    }
    if from != total {
        return Err("lap sizes do not cover the column");
    }
    let mut next = 0usize;
    let mut s = Scratch::default();
    for (start, stop) in bounds {
        let first = next;
        while next < count && targets[next] >= 0 && (targets[next] as usize) < stop {
            if (targets[next] as usize) < start {
                return Err("spline targets are not ascending");
            }
            next += 1;
        }
        if first != next {
            s.xd.clear();
            s.yd.clear();
            for r in start..stop {
                if points[r] {
                    s.xd.push(dates[r]);
                    s.yd.push(values[r]);
                }
            }
            s.xe.clear();
            for k in first..next {
                s.xe.push(dates[targets[k] as usize]);
            }
            lap_tuned(&mut s, &mut out[first..next]);
        }
    }
    if next != count {
        return Err("spline targets outside the laps");
    }
    for v in out.iter_mut() {
        *v = canonical(*v);
    }
    Ok(out)
}
