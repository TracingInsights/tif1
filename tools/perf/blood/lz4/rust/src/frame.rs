//! The frame code of `native/src/lz4.rs` (a copy) over another block decoder.
#![allow(dead_code)]

const MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];
const WINDOW: usize = 64 * 1024;

pub enum FrameError {
    /// A frame feature this decoder does not implement.
    Unsupported(&'static str),
    /// `dst` cannot hold the frame's content.
    TooSmall { needed: Option<u64>, capacity: usize },
    /// Malformed or truncated input.
    Corrupt(String),
}

impl FrameError {
    pub fn message(&self) -> String {
        match self {
            FrameError::Unsupported(what) => format!("unsupported lz4 frame: {what}"),
            FrameError::TooSmall { needed: Some(n), capacity } => {
                format!("destination too small: frame content is {n} bytes, buffer {capacity}")
            }
            FrameError::TooSmall { needed: None, capacity } => {
                format!("destination too small: frame content exceeds {capacity} bytes")
            }
            FrameError::Corrupt(why) => format!("corrupt lz4 frame: {why}"),
        }
    }
}

fn corrupt(why: &str) -> FrameError {
    FrameError::Corrupt(why.to_string())
}

/// Decode one compressed block into `dst`; `dict` is the output before it (empty: independent).
#[cfg(any(feature = "flex_safe", feature = "flex_unsafe"))]
fn decode_block(block: &[u8], dst: &mut [u8], dict: &[u8]) -> Option<usize> {
    #[cfg(feature = "flex_safe")]
    use flex_safe::block::{decompress_into, decompress_into_with_dict};
    #[cfg(feature = "flex_unsafe")]
    use flex_unsafe::block::{decompress_into, decompress_into_with_dict};
    if dict.is_empty() {
        decompress_into(block, dst).ok()
    } else {
        decompress_into_with_dict(block, dst, dict).ok()
    }
}

/// Decode the lz4 frame `src` into the front of `dst`; returns the content length.
pub fn decode_frame_into(src: &[u8], dst: &mut [u8]) -> Result<usize, FrameError> {
    if src.len() < 7 || src[..4] != MAGIC {
        return Err(FrameError::Unsupported("not an lz4 frame"));
    }
    let flg = src[4];
    let bd = src[5];
    if flg >> 6 != 1 {
        return Err(FrameError::Unsupported("frame version"));
    }
    if flg & 0x10 != 0 || flg & 0x04 != 0 {
        return Err(FrameError::Unsupported("checksums"));
    }
    if flg & 0x01 != 0 {
        return Err(FrameError::Unsupported("dictionary id"));
    }
    let linked = flg & 0x20 == 0;
    let block_max = match (bd >> 4) & 0x07 {
        4 => 64 * 1024,
        5 => 256 * 1024,
        6 => 1024 * 1024,
        7 => 4 * 1024 * 1024,
        _ => return Err(corrupt("block size code")),
    };
    let mut pos = 6;
    let content_size = if flg & 0x08 != 0 {
        let raw: [u8; 8] = src
            .get(pos..pos + 8)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| corrupt("truncated header"))?;
        pos += 8;
        Some(u64::from_le_bytes(raw))
    } else {
        None
    };
    pos += 1; // header checksum byte
    let capacity = dst.len();
    // Nothing is written past the content (a narrowed row's slack follows it).
    let limit = match content_size {
        Some(n) if n > capacity as u64 => {
            return Err(FrameError::TooSmall { needed: Some(n), capacity });
        }
        Some(n) => n as usize,
        None => capacity,
    };
    let dst = &mut dst[..limit];
    let mut out = 0usize;
    loop {
        let word: [u8; 4] = src
            .get(pos..pos + 4)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| corrupt("truncated block header"))?;
        pos += 4;
        let word = u32::from_le_bytes(word);
        if word == 0 {
            break;
        }
        let size = (word & 0x7fff_ffff) as usize;
        if size > block_max {
            return Err(corrupt("block larger than the frame's block size"));
        }
        let block = src.get(pos..pos + size).ok_or_else(|| corrupt("truncated block"))?;
        pos += size;
        if word & 0x8000_0000 != 0 {
            let target = dst
                .get_mut(out..out + size)
                .ok_or(FrameError::TooSmall { needed: content_size, capacity })?;
            target.copy_from_slice(block);
            out += size;
            continue;
        }
        // The last block of a frame without a content size goes through a scratch buffer, so the
        // bytes past the content stay untouched.
        let room = block_max.min(dst.len() - out);
        let last_of_unsized = content_size.is_none() && src.get(pos..pos + 4) == Some(&[0; 4]);
        #[cfg(not(feature = "port"))]
        let written = {
            let (head, tail) = dst.split_at_mut(out);
            let dict = if linked { &head[out.saturating_sub(WINDOW)..] } else { &head[..0] };
            if last_of_unsized {
                let mut scratch = vec![0u8; room];
                decode_block(block, &mut scratch, dict).inspect(|&n| {
                    tail[..n].copy_from_slice(&scratch[..n]);
                })
            } else {
                decode_block(block, &mut tail[..room], dict)
            }
        };
        #[cfg(feature = "port")]
        let written = if last_of_unsized {
            let kept = if linked { out.min(WINDOW) } else { 0 };
            let mut scratch = vec![0u8; kept + room];
            scratch[..kept].copy_from_slice(&dst[out - kept..out]);
            crate::port::decode_block(block, &mut scratch, kept, kept).inspect(|&n| {
                dst[out..out + n].copy_from_slice(&scratch[kept..kept + n]);
            })
        } else if linked {
            crate::port::decode_block(block, &mut dst[..out + room], out, 0)
        } else {
            crate::port::decode_block(block, &mut dst[out..out + room], 0, 0)
        };
        out += written.ok_or_else(|| {
            if content_size.is_none() && room < block_max {
                FrameError::TooSmall { needed: None, capacity }
            } else {
                FrameError::Corrupt("malformed block".to_string())
            }
        })?;
    }
    if let Some(n) = content_size {
        if out as u64 != n {
            return Err(corrupt("content size mismatch"));
        }
    }
    Ok(out)
}
