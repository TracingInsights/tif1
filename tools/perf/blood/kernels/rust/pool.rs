//! Feature `pool`: a per-thread allocator with free lists by power of two, in place of glibc's malloc.
//! Blood brings an allocator of its own; this one shows how much of a difference comes from there. For the
//! comparison only: it never gives memory back, and a block freed by another thread changes its owner.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ptr::null_mut;

pub struct Pool;

const LISTS: usize = 24; // 16 bytes to 128 MB

thread_local! {
    static FREE: [Cell<*mut u8>; LISTS] = const { [const { Cell::new(null_mut()) }; LISTS] };
}

fn class(layout: &Layout) -> usize {
    (layout.size().max(16).next_power_of_two().trailing_zeros() - 4) as usize
}

unsafe impl GlobalAlloc for Pool {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let c = class(&layout);
        if c >= LISTS || layout.align() > 16 {
            return System.alloc(layout);
        }
        FREE.with(|free| {
            let head = free[c].get();
            if head.is_null() {
                return System.alloc(Layout::from_size_align_unchecked(16 << c, 16));
            }
            free[c].set(*(head as *mut *mut u8));
            head
        })
    }

    #[inline]
    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        let c = class(&layout);
        if c >= LISTS || layout.align() > 16 {
            return System.dealloc(block, layout);
        }
        FREE.with(|free| {
            *(block as *mut *mut u8) = free[c].get();
            free[c].set(block);
        })
    }
}
