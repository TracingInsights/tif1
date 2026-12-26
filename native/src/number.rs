//! Numbers of a lap JSON read in one pass, without looking for the end of the token first.
//!
//! `float` and `int` take the plain tokens that fill a telemetry channel (`12.345`, `-0.5`,
//! `310`) and return the value with the position behind it. Everything else is `None`, and the
//! caller goes through the token and `fast-float2` as before: exponents, more than 19
//! significant digits, `1.`, `.5`, a token near the end of the payload. A value returned here has
//! the bits of the correctly rounded one: up to eight digits at a time with integer arithmetic
//! (no CPU-specific code), then the Eisel-Lemire product that `fast-float2` computes too.

/// `10^k`.
const TEN: [u64; 20] = {
    let mut t = [1u64; 20];
    let mut i = 1;
    while i < 20 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};

/// Most digits behind the point: within `10^-27` the 128-bit powers always decide the rounding.
const MAX_FRACTION: usize = 27;

/// `5^-k` for k in 0..=27 as its top 128 bits (high word, low word), rounded up: the rows of
/// every Eisel-Lemire table.
#[rustfmt::skip]
const POW5: [(u64, u64); MAX_FRACTION + 1] = [
    (0x8000000000000000, 0x0000000000000000), (0xcccccccccccccccc, 0xcccccccccccccccd),
    (0xa3d70a3d70a3d70a, 0x3d70a3d70a3d70a4), (0x83126e978d4fdf3b, 0x645a1cac083126ea),
    (0xd1b71758e219652b, 0xd3c36113404ea4a9), (0xa7c5ac471b478423, 0x0fcf80dc33721d54),
    (0x8637bd05af6c69b5, 0xa63f9a49c2c1b110), (0xd6bf94d5e57a42bc, 0x3d32907604691b4d),
    (0xabcc77118461cefc, 0xfdc20d2b36ba7c3e), (0x89705f4136b4a597, 0x31680a88f8953031),
    (0xdbe6fecebdedd5be, 0xb573440e5a884d1c), (0xafebff0bcb24aafe, 0xf78f69a51539d749),
    (0x8cbccc096f5088cb, 0xf93f87b7442e45d4), (0xe12e13424bb40e13, 0x2865a5f206b06fba),
    (0xb424dc35095cd80f, 0x538484c19ef38c95), (0x901d7cf73ab0acd9, 0x0f9d37014bf60a11),
    (0xe69594bec44de15b, 0x4c2ebe687989a9b4), (0xb877aa3236a4b449, 0x09befeb9fad487c3),
    (0x9392ee8e921d5d07, 0x3aff322e62439fd0), (0xec1e4a7db69561a5, 0x2b31e9e3d06c32e6),
    (0xbce5086492111aea, 0x88f4bb1ca6bcf585), (0x971da05074da7bee, 0xd3f6fc16ebca5e04),
    (0xf1c90080baf72cb1, 0x5324c68b12dd6339), (0xc16d9a0095928a27, 0x75b7053c0f178294),
    (0x9abe14cd44753b52, 0xc4926a9672793543), (0xf79687aed3eec551, 0x3a83ddbd83f52205),
    (0xc612062576589dda, 0x95364afe032a819e), (0x9e74d1b791e07e48, 0x775ea264cf55347e),
];

/// The eight bytes at `at`, each XOR `'0'`: a digit byte becomes its value.
#[inline(always)]
fn load8(src: &[u8], at: usize) -> Option<u64> {
    let part: [u8; 8] = src.get(at..at + 8)?.try_into().ok()?;
    Some(u64::from_le_bytes(part) ^ 0x3030_3030_3030_3030)
}

/// Nonzero bits where a byte is no digit; right up to and including the first such byte.
#[inline(always)]
fn not_digits(d: u64) -> u64 {
    (d | d.wrapping_add(0x0606_0606_0606_0606)) & 0xF0F0_F0F0_F0F0_F0F0
}

/// The number in eight digit bytes (the first digit in the lowest byte).
#[inline(always)]
fn dec8(d: u64) -> u64 {
    let pairs = (d.wrapping_mul(2561) >> 8) & 0x00FF_00FF_00FF_00FF;
    let fours = pairs.wrapping_mul(6_553_601) >> 16;
    (fours & 0xFFFF).wrapping_mul(10_000).wrapping_add((fours >> 32) & 0xFFFF)
}

/// Does a number token go on with this byte (as `Parser::number_token` reads it)?
#[inline(always)]
fn goes_on(b: u8) -> bool {
    b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-')
}

/// `w * 10^-fraction`, correctly rounded, with the sign bit; `None` for a tie.
#[inline(always)]
fn scaled(w: u64, fraction: usize, sign: u64) -> Option<f64> {
    if w == 0 {
        return Some(f64::from_bits(sign));
    }
    let &(high, low) = POW5.get(fraction)?;
    let zeros = w.leading_zeros();
    let normal = w << zeros;
    let wide = normal as u128 * high as u128;
    let (mut upper, mut lower) = ((wide >> 64) as u64, wide as u64);
    if upper & 0x1FF == 0x1FF {
        let more = ((normal as u128 * low as u128) >> 64) as u64;
        let (sum, carry) = lower.overflowing_add(more);
        lower = sum;
        upper += carry as u64;
    }
    let top = upper >> 63;
    let shift = 9 + top;
    let m54 = upper >> shift;
    if lower <= 1 && m54 & 3 == 1 && upper & ((1 << shift) - 1) == 0 {
        return None;
    }
    // floor(log2(10^-fraction)) + 63, biased; the value is a normal number (1e-27 to 1.8e19)
    let power = ((217_706 * -(fraction as i64) + 71_106_560) >> 16) as u64 + top - zeros as u64;
    Some(f64::from_bits(sign | ((power << 52) + ((m54 + 1) >> 1))))
}

/// The number at `pos` as a float64 and the position behind it, or `None` (see the module).
#[inline(always)]
pub fn float(src: &[u8], pos: usize) -> Option<(f64, usize)> {
    let negative = src[pos] == b'-';
    let sign = (negative as u64) << 63;
    let start = pos + negative as usize;
    let d = load8(src, start)?;
    let bad = not_digits(d);
    let stop = bad.trailing_zeros() & 56;
    if bad == 0 || stop == 0 {
        return None;
    }
    // one to seven digits before the point
    let mut w = dec8(d << (64 - stop));
    let mut at = start + (stop >> 3) as usize;
    if src[at] != b'.' {
        let value = f64::from_bits((w as f64).to_bits() | sign);
        return if goes_on(src[at]) { None } else { Some((value, at)) };
    }
    at += 1;
    let from = at;
    loop {
        let d = load8(src, at)?;
        let bad = not_digits(d);
        if bad == 0 {
            if w >= TEN[11] {
                return None;
            }
            w = w * TEN[8] + dec8(d);
            at += 8;
            continue;
        }
        let count = (bad.trailing_zeros() >> 3) as usize;
        if count > 0 {
            if w >= TEN[19 - count] {
                return None;
            }
            w = w * TEN[count] + dec8(d << (64 - 8 * count));
            at += count;
        }
        break;
    }
    if at == from || goes_on(src[at]) {
        return None;
    }
    Some((scaled(w, at - from, sign)?, at))
}

/// The integer of at most 18 digits at `pos` and the position behind it, or `None`.
#[inline(always)]
pub fn int(src: &[u8], pos: usize) -> Option<(i64, usize)> {
    let negative = src[pos] == b'-';
    let start = pos + negative as usize;
    let mut at = start;
    let mut value = 0i64;
    let next = loop {
        let byte = *src.get(at)?;
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            break byte;
        }
        value = value.wrapping_mul(10).wrapping_add(digit as i64);
        at += 1;
    };
    if at == start || at - start > 18 || goes_on(next) {
        return None;
    }
    Some((if negative { -value } else { value }, at))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// xorshift64*: the same numbers in every run.
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
    }

    /// `token` in an array: refused, or the bits of the standard library's parser.
    fn check(token: &str) -> bool {
        let source = format!("{token},0.0000000000");
        match float(source.as_bytes(), 0) {
            None => false,
            Some((value, end)) => {
                assert_eq!(end, token.len(), "{token}");
                assert_eq!(value.to_bits(), token.parse::<f64>().unwrap().to_bits(), "{token}");
                true
            }
        }
    }

    #[test]
    fn floats_equal_the_standard_parser() {
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        let mut taken = 0u32;
        for i in 0..2_000_000u32 {
            let bits = random.next();
            let token = match i % 4 {
                // digits of any length around a point
                0 => {
                    let whole = bits % TEN[1 + (bits >> 60) as usize % 7];
                    let count = 1 + (random.next() % 19) as usize;
                    format!("{whole}.{:0count$}", random.next() % TEN[count])
                }
                // what a pipeline writes: the shortest text of a double
                1 => format!("{}", (bits >> 11) as f64 / 9007199254740992.0 * 400.0),
                2 => format!("-{}", (bits >> 40) as f64 / 1000.0),
                // half way between two doubles, and one digit beside it
                _ => {
                    let half = ((bits >> 11) | 1) as f64 / 2.0;
                    format!("{:.1}", half % 9_999_999.0)
                }
            };
            taken += check(&token) as u32;
        }
        assert!(taken > 1_400_000, "{taken} of 2000000 took the fast path");
    }

    #[test]
    fn odd_tokens() {
        for token in ["0.0", "-0.0", "0", "-0", "007", "1.5", "0.1", "123456.7", "9999999", "0.000000000000000000000000001"] {
            assert!(check(token), "{token}");
        }
        for token in [
            "1.", "-.5", ".5", "1e5", "1.5e3", "1.5E-3", "1.2.3", "1-2", "12345678.5", "-", "",
            "0.0000000000000000000000000001", "1.99999999999999999999",
        ] {
            assert!(float(format!("{token},0.0000000000").as_bytes().get(0..).unwrap(), 0).is_none() , "{token}");
        }
        // no room to read eight bytes at once
        assert!(float(b"1.5]", 0).is_none());
    }

    #[test]
    fn integers() {
        for (source, value) in [("0]", 0), ("-0]", 0), ("310,", 310), ("-7 ", -7), ("999999999999999999]", 999_999_999_999_999_999)] {
            assert_eq!(int(source.as_bytes(), 0), Some((value, source.len() - 1)));
        }
        for source in ["1", "-]", "1.5]", "1e3]", "1234567890123456789]", "1-2]"] {
            assert_eq!(int(source.as_bytes(), 0), None, "{source}");
        }
    }
}
