//! The block decoder of the arm `blood` (`blood/block.blood`), step for step in Rust.
//!
//! The same margins as there; raw pointers stand in for the accesses that Blood's compiler proves.

const SLACK: usize = 96;

/// For a period of `n` bytes: the factor that repeats it over 8 bytes, and the bytes of its whole
/// repetitions.
static REPEAT: [u64; 8] = [
    1,
    0x0101_0101_0101_0101,
    0x0001_0001_0001_0001,
    0x0001_0000_0100_0001,
    0x0000_0001_0000_0001,
    0x0000_0100_0000_0001,
    0x0001_0000_0000_0001,
    0x0100_0000_0000_0001,
];
static WHOLE: [usize; 8] = [8, 8, 8, 6, 8, 5, 6, 7];

enum One {
    More,
    Last,
}

/// Decode `src` into `dst[base..]` with `dst[..base]` as history; `None` for a refused block.
/// `low` is 0, or `base` where the shipped code hands the history over as an external dictionary.
pub fn decode_block(src: &[u8], dst: &mut [u8], base: usize, low: usize) -> Option<usize> {
    if dst.len() == base {
        return (src == [0]).then_some(0);
    }
    let (mut at, mut out) = (0usize, base);
    loop {
        if !decode_fast(src, dst, &mut at, &mut out) {
            return None;
        }
        if let One::Last = decode_one(src, dst, &mut at, &mut out, low)? {
            return Some(out - base);
        }
    }
}

#[inline(always)]
unsafe fn copy<const N: usize>(from: *const u8, to: *mut u8) {
    let block: [u8; N] = std::ptr::read_unaligned(from.cast());
    std::ptr::write_unaligned(to.cast(), block);
}

#[inline(never)]
fn decode_fast(src: &[u8], dst: &mut [u8], at: &mut usize, out: &mut usize) -> bool {
    if src.len() < SLACK || dst.len() < SLACK {
        return true;
    }
    let (in_limit, out_limit) = (src.len() - SLACK, dst.len() - SLACK);
    let copy_limit = dst.len() - 32;
    let (s, d) = (src.as_ptr(), dst.as_mut_ptr());
    let (mut in_pos, mut out_pos) = (*at, *out);
    // SAFETY: a sequence starts with 96 bytes left on both sides; every longer run is compared with
    // the limits before it is copied, and no step passes its end by more than 31 bytes.
    unsafe {
        while in_pos <= in_limit && out_pos <= out_limit {
            let token = *s.add(in_pos) as usize;
            let match_nibble = token & 15;
            let mut in_next = in_pos + 1;
            let mut literals = token >> 4;
            if literals < 15 {
                copy::<16>(s.add(in_next), d.add(out_pos));
            } else {
                let mut byte = *s.add(in_next) as usize;
                in_next += 1;
                literals += byte;
                while byte == 255 && in_next <= in_limit {
                    byte = *s.add(in_next) as usize;
                    in_next += 1;
                    literals += byte;
                }
                if byte == 255
                    || in_next > in_limit
                    || literals > in_limit - in_next
                    || literals > out_limit - out_pos
                {
                    break;
                }
                let mut done = 0;
                while done < literals {
                    copy::<32>(s.add(in_next + done), d.add(out_pos + done));
                    done += 32;
                }
            }
            let offset_pos = in_next + literals;
            let match_out = out_pos + literals;
            let offset = u16::from_le_bytes([*s.add(offset_pos), *s.add(offset_pos + 1)]) as usize;
            if offset > match_out {
                return false;
            }
            let mut match_in = offset_pos + 2;
            let (from, to) = (d.add(match_out - offset).cast_const(), d.add(match_out));
            if match_nibble < 15 && offset >= 8 {
                copy::<8>(from, to);
                copy::<8>(from.add(8), to.add(8));
                copy::<8>(from.add(16), to.add(16));
                in_pos = match_in;
                out_pos = match_out + match_nibble + 4;
                continue;
            }
            let mut length = match_nibble + 4;
            if match_nibble == 15 {
                let mut byte = 255;
                while byte == 255 && match_in <= in_limit {
                    byte = *s.add(match_in) as usize;
                    match_in += 1;
                    length += byte;
                }
                if byte == 255 || length > copy_limit - match_out || (offset < 32 && length > 64) {
                    break;
                }
            }
            let mut done = 0;
            if offset >= 32 {
                while done < length {
                    copy::<32>(from.add(done), to.add(done));
                    done += 32;
                }
            } else {
                let mut step = offset;
                if offset < 8 {
                    let mask = (1u64 << (offset * 8)) - 1;
                    let period = u64::from_le(std::ptr::read_unaligned(from.cast())) & mask;
                    let pattern = period.wrapping_mul(REPEAT[offset]).to_le_bytes();
                    while done < length {
                        copy::<8>(pattern.as_ptr(), to.add(done));
                        done += WHOLE[offset];
                    }
                } else if offset < 16 {
                    copy::<16>(from, to);
                    copy::<16>(from, to.add(offset));
                    step = 2 * offset;
                    done = step;
                }
                while done < length {
                    copy::<16>(to.add(done).sub(step), to.add(done));
                    done += 16;
                }
            }
            in_pos = match_in;
            out_pos = match_out + length;
        }
    }
    (*at, *out) = (in_pos, out_pos);
    true
}

/// The rest of a long length; `None` once fewer than `keep` bytes are left.
fn checked_len(src: &[u8], at: &mut usize, keep: usize, check_first: bool) -> Option<usize> {
    if check_first && *at + keep >= src.len() {
        return None;
    }
    let mut total = 0;
    loop {
        let byte = *src.get(*at)?;
        *at += 1;
        total += byte as usize;
        if *at + keep > src.len() {
            return None;
        }
        if byte != 255 {
            return Some(total);
        }
    }
}

/// One sequence, with every rule of liblz4's safe loop.
#[inline(never)]
fn decode_one(
    src: &[u8],
    dst: &mut [u8],
    in_pos: &mut usize,
    out_pos: &mut usize,
    low: usize,
) -> Option<One> {
    let (mut at, mut out) = (*in_pos, *out_pos);
    let token = *src.get(at)? as usize;
    at += 1;
    let mut literals = token >> 4;
    let far = literals != 15 && at + 17 <= src.len() && out + 32 <= dst.len();
    if literals == 15 {
        literals += checked_len(src, &mut at, 15, true)?;
    }
    if !far && (out + literals + 12 > dst.len() || at + literals + 8 > src.len()) {
        if at + literals != src.len() || out + literals > dst.len() {
            return None;
        }
        dst[out..out + literals].copy_from_slice(&src[at..]);
        (*in_pos, *out_pos) = (src.len(), out + literals);
        return Some(One::Last);
    }
    dst[out..out + literals].copy_from_slice(&src[at..at + literals]);
    at += literals;
    out += literals;
    let offset = u16::from_le_bytes([src[at], src[at + 1]]) as usize;
    at += 2;
    if offset > out {
        return None;
    }
    let mut length = token & 15;
    let free = far && length != 15 && offset >= 8 && out - offset >= low;
    if length == 15 {
        length += checked_len(src, &mut at, 4, false)?;
    }
    length += 4;
    if !free && out + length + 5 > dst.len() {
        return None;
    }
    if offset == 0 {
        dst[out..out + length].fill(0);
    } else {
        // The copied part doubles until it reaches the length: no step reads what it writes.
        let from = out - offset;
        let mut done = 0;
        while done < length {
            let step = (offset + done).min(length - done);
            dst.copy_within(from..from + step, out + done);
            done += step;
        }
    }
    (*in_pos, *out_pos) = (at, out + length);
    Some(One::More)
}
