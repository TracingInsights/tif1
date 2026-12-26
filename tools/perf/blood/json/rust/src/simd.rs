//! Float parser with the method of Blood's `std.num.parse_f64_bytes` (0.0.23), so that the language is
//! compared and not the algorithm: up to 16 digits at once with 128-bit SIMD, 8 or 4 with integer
//! tricks, exact division for short decimals, then Eisel-Lemire. SSE2 is in every x86-64. What the
//! fast paths leave (more than 19 digits, ties, subnormals, wrong tokens) goes to `fast-float2`.
use crate::pow5::POW5;
use std::arch::x86_64::*;

const TEN: [u64; 16] = {
    let mut t = [1u64; 16];
    let mut i = 1;
    while i < 16 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};
const TEN_F: [f64; 16] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15];
/// `0xff` in the last `k` of the 16 bytes at `k`.
static MASK: [u8; 32] = {
    let mut m = [0u8; 32];
    let mut i = 16;
    while i < 32 {
        m[i] = 255;
        i += 1;
    }
    m
};

#[cold]
#[inline(never)]
fn general(token: &[u8]) -> Option<f64> {
    fast_float2::parse(token).ok()
}

#[inline(always)]
fn load4(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) ^ 0x3030_3030
}

#[inline(always)]
fn load8(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap()) ^ 0x3030_3030_3030_3030
}

#[inline(always)]
fn bad4(d: u32) -> u32 {
    (d | d.wrapping_add(0x0606_0606)) & 0xF0F0_F0F0
}

#[inline(always)]
fn bad8(d: u64) -> u64 {
    (d | d.wrapping_add(0x0606_0606_0606_0606)) & 0xF0F0_F0F0_F0F0_F0F0
}

#[inline(always)]
fn dec4(d: u32) -> u64 {
    let a = (d.wrapping_mul(2561) >> 8) & 0x00FF_00FF;
    (a.wrapping_mul(6_553_601) >> 16) as u64
}

#[inline(always)]
fn dec8(d: u64) -> u64 {
    let a = (d.wrapping_mul(2561) >> 8) & 0x00FF_00FF_00FF_00FF;
    let b = a.wrapping_mul(6_553_601) >> 16;
    (b & 0xFFFF).wrapping_mul(10_000).wrapping_add(b >> 32)
}

/// 16 bytes at `at` as digits, and the mask of those that are none.
#[inline(always)]
fn load16(b: &[u8], at: usize) -> __m128i {
    let part: &[u8; 16] = b[at..at + 16].try_into().unwrap();
    // SAFETY: `part` is 16 readable bytes; SSE2 is part of x86-64.
    unsafe { _mm_xor_si128(_mm_loadu_si128(part.as_ptr().cast()), _mm_set1_epi8(48)) }
}

#[inline(always)]
fn bad16(d: __m128i) -> u32 {
    // SAFETY: SSE2 is part of x86-64.
    unsafe { !_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_min_epu8(d, _mm_set1_epi8(9)), d)) as u32 & 0xFFFF }
}

#[inline(always)]
fn dec16(d: __m128i) -> u64 {
    // SAFETY: SSE2 is part of x86-64.
    unsafe {
        let even = _mm_and_si128(d, _mm_set1_epi16(255));
        let pairs = _mm_add_epi16(_mm_mullo_epi16(even, _mm_set1_epi16(10)), _mm_srli_epi16::<8>(d));
        let fours = _mm_madd_epi16(pairs, _mm_set1_epi32(100 | 1 << 16));
        let eights = _mm_madd_epi16(_mm_packs_epi32(fours, fours), _mm_set1_epi32(10_000 | 1 << 16));
        let both = _mm_cvtsi128_si64(eights) as u64;
        (both & 0xFFFF_FFFF) * 100_000_000 + (both >> 32)
    }
}

#[inline(always)]
fn from_parts(token: &[u8], w: u64, exp: i64, sign: u64) -> Option<f64> {
    match scaled(w, exp, sign) {
        None => general(token),
        value => value,
    }
}

/// `w * 10^exp` with the sign bit; `None` when Eisel-Lemire cannot decide it.
#[inline(always)]
fn scaled(w: u64, exp: i64, sign: u64) -> Option<f64> {
    if w == 0 {
        return Some(f64::from_bits(sign));
    }
    let index = exp.wrapping_add(342) as u64;
    let &(high, low) = POW5.get(index as usize)?;
    let zeros = w.leading_zeros();
    let wide = (w << zeros) as u128 * high as u128;
    let (mut upper, mut lower) = ((wide >> 64) as u64, wide as u64);
    if upper & 0x1ff == 0x1ff {
        let more = (((w << zeros) as u128 * low as u128) >> 64) as u64;
        let (sum, carry) = lower.overflowing_add(more);
        lower = sum;
        upper += carry as u64;
        if lower == u64::MAX && upper & 0x1ff == 0x1ff {
            return None;
        }
    }
    let top = upper >> 63;
    let shift = 9 + top;
    let power = (((217_706 * exp + 71_106_560) >> 16) as u64).wrapping_add(top).wrapping_sub(zeros as u64);
    if power >= 2046 {
        return None;
    }
    let m54 = upper >> shift;
    if lower <= 1 && m54 & 3 == 1 && upper & ((1 << shift) - 1) == 0 {
        return None;
    }
    Some(f64::from_bits(sign | ((power << 52) + ((m54 + 1) >> 1))))
}

/// The exponent part at `from` added to `exp`.
#[inline(always)]
fn exponent(token: &[u8], from: usize, exp: i64) -> Option<i64> {
    if token[from] | 32 != b'e' {
        return None;
    }
    let negative = *token.get(from + 1)? == b'-';
    let digits = &token[from + 1 + (negative || token[from + 1] == b'+') as usize..];
    if digits.is_empty() || digits.len() > 4 {
        return None;
    }
    let mut value = 0i64;
    for &b in digits {
        let d = b.wrapping_sub(48);
        if d > 9 {
            return None;
        }
        value = 10 * value + d as i64;
    }
    Some(if negative { exp - value } else { exp + value })
}

#[inline(always)]
fn finish(token: &[u8], w: u64, at: usize, exp: i64, sign: u64) -> Option<f64> {
    if at == token.len() {
        return from_parts(token, w, exp, sign);
    }
    match exponent(token, at, exp) {
        Some(exp) => from_parts(token, w, exp, sign),
        None => general(token),
    }
}

/// Digits from `at`, 8 at a time; `None` when more than 19 may come together.
#[inline(always)]
fn digits(token: &[u8], mut at: usize, mut w: u64) -> Option<(u64, usize)> {
    while at + 8 <= token.len() && w < 100_000_000_000 {
        let d = load8(token, at);
        let bad = bad8(d);
        if bad != 0 {
            let k = (bad.trailing_zeros() >> 3) as usize;
            if k != 0 {
                w = w * TEN[k] + dec8(d << (64 - 8 * k));
            }
            return Some((w, at + k));
        }
        w = w * 100_000_000 + dec8(d);
        at += 8;
    }
    while let Some(&b) = token.get(at) {
        let d = b.wrapping_sub(48);
        if d > 9 {
            break;
        }
        if w >= 1_000_000_000_000_000_000 {
            return None;
        }
        w = w * 10 + d as u64;
        at += 1;
    }
    Some((w, at))
}

/// Four and more digits before the point (or no point).
#[inline(never)]
fn long(token: &[u8], start: usize, sign: u64) -> Option<f64> {
    let Some((mut w, mut at)) = digits(token, start, 0) else { return general(token) };
    if at == start {
        return general(token);
    }
    let mut exp = 0;
    if token.get(at) == Some(&b'.') {
        let from = at + 1;
        let Some(next) = digits(token, from, w) else { return general(token) };
        (w, at) = next;
        exp = from as i64 - at as i64;
    }
    finish(token, w, at, exp, sign)
}

#[inline]
pub fn parse(token: &[u8]) -> Option<f64> {
    let len = token.len();
    let start = (token.first() == Some(&b'-')) as usize;
    let sign = (start as u64) << 63;
    let rem = len - start;
    if rem >= 16 {
        let d4 = load4(token, start);
        let at = bad4(d4).trailing_zeros() & 24;
        // One to three digits, then the point (`.` ^ `0` is 0x1e).
        if bad4(d4) == 0 || at == 0 || (d4 >> at) & 255 != 0x1e {
            return long(token, start, sign);
        }
        let mut w = dec4(d4 << (32 - at));
        let from = start + (at >> 3) as usize + 1;
        let count = len - from;
        if count < 16 {
            // SAFETY: `MASK` has 32 bytes and `count` is below 16.
            let mask = unsafe { _mm_loadu_si128(MASK.as_ptr().add(count).cast()) };
            // SAFETY: SSE2 is part of x86-64.
            let d = unsafe { _mm_and_si128(load16(token, len - 16), mask) };
            if bad16(d) != 0 {
                return long(token, start, sign);
            }
            w = w * TEN[count] + dec16(d);
            return from_parts(token, w, -(count as i64), sign);
        }
        let d = load16(token, from);
        if bad16(d) != 0 {
            return long(token, start, sign);
        }
        w = w * TEN[15] * 10 + dec16(d);
        let mut at = from + 16;
        while at < len && w < 1_000_000_000_000_000_000 {
            let d = token[at].wrapping_sub(48);
            if d > 9 {
                break;
            }
            w = w * 10 + d as u64;
            at += 1;
        }
        if at < len && token[at].is_ascii_digit() {
            return general(token);
        }
        return finish(token, w, at, from as i64 - at as i64, sign);
    }
    // At most 15 characters: a decimal with a point is exact in `f64` before one division.
    let (mut w, mut at, mut point) = (0u64, start, usize::MAX);
    if rem >= 8 {
        let d = load8(token, start);
        let bad = bad8(d);
        let tail = load8(token, len - 8);
        let keep = 8 * (16 - rem) as u32;
        if bad != 0 {
            let dot = bad.trailing_zeros() & 56;
            let high = (!255u64) << dot;
            let tail = (tail >> (keep & 63)) << (keep & 63);
            if (d >> dot) & 255 == 0x1e && dot != 0 && bad & high == 0 && (rem == 8 || bad8(tail) == 0) {
                w = dec8(((d & ((1 << dot) - 1)) << 8) | (d & high));
                if rem > 8 {
                    w = w * TEN[rem - 8] + dec8(tail);
                }
                let after = rem - (dot >> 3) as usize - 1;
                return Some(f64::from_bits((w as i64 as f64 / TEN_F[after]).to_bits() | sign));
            }
        }
    } else if rem >= 4 {
        let keep = 8 * (8 - rem) as u32;
        let low = (load4(token, start) as u64) << keep;
        let d = (low & 0xFFFF_FFFF) | (load4(token, len - 4) as u64) << 32;
        let bad = bad8(d);
        if bad != 0 {
            let dot = bad.trailing_zeros() & 56;
            let high = (!255u64) << dot;
            if (d >> dot) & 255 == 0x1e && bad & high == 0 && dot > keep {
                w = dec8(((d & ((1 << dot) - 1)) << 8) | (d & high));
                return Some(f64::from_bits((w as i64 as f64 / TEN_F[7 - (dot >> 3) as usize]).to_bits() | sign));
            }
        }
    }
    while at < len {
        let d = token[at].wrapping_sub(48);
        if d > 9 {
            if token[at] != b'.' || point != usize::MAX {
                break;
            }
            point = at;
        } else {
            w = w * 10 + d as u64;
        }
        at += 1;
    }
    let after = if point == usize::MAX { 0 } else { at - point - 1 };
    if at == start || (point == start && after == 0) {
        return None;
    }
    if at == len {
        return Some(f64::from_bits((w as i64 as f64 / TEN_F[after]).to_bits() | sign));
    }
    finish(token, w, at, -(after as i64), sign)
}

/// Does the number token go on with this byte?
#[inline(always)]
fn goes_on(b: u8) -> bool {
    b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-')
}

/// The float at `pos` in one pass, without looking for its end first, and the position after it.
/// `None` leaves it to the token path: no plain `12.345`, more than 19 digits, the ends of the source.
#[inline(always)]
pub fn direct(src: &[u8], pos: usize) -> Option<(f64, usize)> {
    if src.len() < pos + 40 {
        return None;
    }
    let start = pos + (src[pos] == b'-') as usize;
    let sign = ((start - pos) as u64) << 63;
    let d = load8(src, start);
    let bad = bad8(d);
    let dot = bad.trailing_zeros() & 56;
    if bad == 0 || dot == 0 || (d >> dot) & 255 != 0x1e {
        return None;
    }
    let mut w = dec8(d << (64 - dot));
    let whole = (dot >> 3) as usize;
    let from = start + whole + 1;
    let digits = load16(src, from);
    let mask = bad16(digits);
    let mut at;
    if mask != 0 {
        let count = mask.trailing_zeros() as usize;
        at = from + count;
        if count == 0 || whole + count > 19 || at < 16 {
            return None;
        }
        // SAFETY: `MASK` has 32 bytes and `count` is below 16; SSE2 is part of x86-64.
        let last = unsafe { _mm_and_si128(load16(src, at - 16), _mm_loadu_si128(MASK.as_ptr().add(count).cast())) };
        w = w * TEN[count] + dec16(last);
    } else {
        if whole > 3 {
            return None;
        }
        w = w * TEN[15] * 10 + dec16(digits);
        at = from + 16;
        while w < 1_000_000_000_000_000_000 {
            let d = src.get(at)?.wrapping_sub(48);
            if d > 9 {
                break;
            }
            w = w * 10 + d as u64;
            at += 1;
        }
    }
    if goes_on(*src.get(at)?) {
        return None;
    }
    Some((scaled(w, from as i64 - at as i64, sign)?, at))
}

/// The same for an integer of at most 18 digits.
#[inline(always)]
pub fn direct_int(src: &[u8], pos: usize) -> Option<(i64, usize)> {
    let negative = src[pos] == b'-';
    let start = pos + negative as usize;
    let mut at = start;
    let mut value = 0i64;
    let next = loop {
        let b = *src.get(at)?;
        let d = b.wrapping_sub(48);
        if d > 9 {
            break b;
        }
        value = value.wrapping_mul(10).wrapping_add(d as i64);
        at += 1;
    };
    if at == start || at - start > 18 || goes_on(next) {
        return None;
    }
    Some((if negative { -value } else { value }, at))
}
