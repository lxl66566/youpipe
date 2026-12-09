//! Verifies the scoped generated-index entry's zero-materialization contract
//! with a counting global allocator (own test binary — the allocator is
//! process-global, same discipline as `pipe_range_alloc.rs`).
//!
//! `scope(|s| s.pipe_range(0..n).map(f).collect())` may allocate the OUTPUT
//! buffer only; the materialized `s.pipe(0..n)` twin allocates the input
//! `Vec<usize>` as well (the serial iota fill this entry removes). The
//! counters are plain atomics touched directly in `alloc` — no allocation,
//! lock or TLS there, so the hook cannot recurse.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicU64, Ordering},
};

use youpipe::scope;

/// 100 K `u64` = 800 KB — a size neither the chunk-job box (tens of bytes)
/// nor anything else in the run produces.
const N: usize = 100_000;
const BUF_SIZE: usize = N * 8;

struct CountingAlloc;

static BUF_SIZED: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() >= BUF_SIZE {
            BUF_SIZED.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if layout.size() >= BUF_SIZE {
            BUF_SIZED.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static A: CountingAlloc = CountingAlloc;

fn buf_sized_allocs() -> u64 {
    BUF_SIZED.load(Ordering::Relaxed)
}

#[test]
fn scope_pipe_range_allocates_no_input_buffer() {
    // Generation core: the output `Slots` is the only N-sized allocation.
    BUF_SIZED.store(0, Ordering::Relaxed);
    let r: Vec<u64> = scope(|s| s.pipe_range(0..N).map(|i: usize| i as u64 + 1).collect());
    assert_eq!(r.len(), N);
    assert_eq!(r[0], 1);
    assert_eq!(r[N - 1], N as u64);
    assert_eq!(
        buf_sized_allocs(),
        1,
        "exactly one N-sized allocation (the output buffer)"
    );

    // The materialized twin allocates the input `Vec<usize>` too, which is
    // what `pipe_range` removes.
    BUF_SIZED.store(0, Ordering::Relaxed);
    let r: Vec<u64> = scope(|s| s.pipe(0..N).map(|i: usize| i as u64 + 1).collect());
    assert_eq!(r.len(), N);
    assert_eq!(buf_sized_allocs(), 2, "input Vec + output buffer");

    // Filter-chain generation core: a keep-all filter forces the survivor
    // output to N slots, so only the output side reaches the threshold.
    BUF_SIZED.store(0, Ordering::Relaxed);
    let r: Vec<u64> = scope(|s| {
        s.pipe_range(0..N)
            .map(|i: usize| i as u64 + 1)
            .filter(|_: &u64| true)
            .collect()
    });
    assert_eq!(r.len(), N);
    assert_eq!(
        buf_sized_allocs(),
        1,
        "filter generation core: the output side is the only N-sized allocation"
    );

    // Sink terminal: no output buffer, so the generated form allocates no
    // N-sized buffer at all while the materialized form pays the input fill.
    BUF_SIZED.store(0, Ordering::Relaxed);
    scope(|s| s.pipe_range(0..N).for_each(|_: usize| {}));
    assert_eq!(buf_sized_allocs(), 0, "no input, no output buffer");

    BUF_SIZED.store(0, Ordering::Relaxed);
    scope(|s| s.pipe(0..N).for_each(|_: usize| {}));
    assert_eq!(buf_sized_allocs(), 1, "the materialized input Vec");
}
