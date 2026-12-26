//! Rust arms for `bench.py`: `lz4r_frame_into(src, dst)` with the block decoder of the feature.
//!
//! `liblz4` is the shipped source file itself; the others are `frame.rs`, a copy of its frame code.

#[cfg(feature = "liblz4")]
#[path = "../../../../../../native/src/lz4.rs"]
mod frame;
#[cfg(not(feature = "liblz4"))]
mod frame;
#[cfg(feature = "port")]
mod port;

use frame::FrameError;

/// The length of the content, or -1 (unsupported), -2 (`dst` too small), -3 (corrupt).
///
/// # Safety
/// Both pointers must be valid for their lengths and must not overlap.
#[no_mangle]
pub unsafe extern "C" fn lz4r_frame_into(
    src: *const u8,
    src_len: usize,
    dst: *mut u8,
    dst_len: usize,
) -> i64 {
    let src = std::slice::from_raw_parts(src, src_len);
    let dst = std::slice::from_raw_parts_mut(dst, dst_len);
    match frame::decode_frame_into(src, dst) {
        Ok(n) => n as i64,
        Err(FrameError::Unsupported(_)) => -1,
        Err(FrameError::TooSmall { .. }) => -2,
        Err(FrameError::Corrupt(_)) => -3,
    }
}
